use std::marker::PhantomData;

use bevy::prelude::*;
use bevy_trait_query::RegisterExt;
use rustc_hash::FxHashMap;

use crate::{
	DataType, DirtyState, Request,
	cancel_range::in_cancel_range,
	dyn_system_params::{DynParam, DynSystemParams, RegisterDynParam},
	streaming::api as streaming_api,
};
use super::super::query_source::{QuerySource, drain_dirtied_map, mark_query_source_registered, release_hold};

/// Queries a `bile_data::streaming` [`DataType`] by collecting its streamed parts until completion.
pub struct Stream<DT: DataType>(PhantomData<fn() -> DT>);

struct StreamGathering<DT: DataType> {
	params: DT::Params,
	allowed_tick: DirtyState,
	min_dirty: DirtyState,
	parts: Vec<DT::Data>,
	finished: bool,
}

#[derive(Component)]
pub struct StreamQuerySlot<DT: DataType> {
	active: FxHashMap<DT::Params, FxHashMap<DirtyState, usize>>,
	in_flight: FxHashMap<streaming_api::StreamId, StreamGathering<DT>>,
	streams_by_params: FxHashMap<DT::Params, FxHashMap<DirtyState, streaming_api::StreamId>>,
	finished: Vec<streaming_api::StreamId>,
	dirtied: Vec<(DT::Params, u64)>,
}

impl<DT: DataType> Default for StreamQuerySlot<DT> {
	fn default() -> Self {
		Self {
			active: FxHashMap::default(),
			in_flight: FxHashMap::default(),
			streams_by_params: FxHashMap::default(),
			finished: Vec::new(),
			dirtied: Vec::new(),
		}
	}
}

impl<DT: DataType> streaming_api::SimpleRequesterAPI<DT> for StreamQuerySlot<DT> {
	fn push(&mut self, stream_id: streaming_api::StreamId, _params: &DT::Params, dirty_state: DirtyState, data: DT::Data) {
		let Some(gathering) = self.in_flight.get_mut(&stream_id).filter(|g| !g.finished) else { return };
		gathering.min_dirty = gathering.min_dirty.min(dirty_state);
		gathering.parts.push(data);
	}

	fn finish(&mut self, stream_id: streaming_api::StreamId, _params: &DT::Params) {
		let Some(gathering) = self.in_flight.get_mut(&stream_id).filter(|g| !g.finished) else { return };
		gathering.finished = true;
		self.finished.push(stream_id);
	}

	fn dirty_data(&mut self, params: &DT::Params, last_clean_tick: u64, _diff: Option<&DT::Diff>) {
		if let Some(streams) = self.streams_by_params.get(params) {
			for &stream_id in streams.values() {
				if let Some(gathering) = self.in_flight.get_mut(&stream_id) {
					gathering.min_dirty = gathering.min_dirty.min(DirtyState::Dirty { tick: last_clean_tick });
				}
			}
		}
		self.dirtied.push((params.clone(), last_clean_tick));
	}
}

struct StreamSlotDynParam<DT: DataType>(PhantomData<fn() -> DT>);

impl<K: ?Sized + 'static, DT: DataType> DynParam<K> for StreamSlotDynParam<DT> {
	type Param = (
		Query<'static, 'static, &'static mut StreamQuerySlot<DT>>,
		streaming_api::Requester<'static, 'static, DT>,
	);
}

impl<DT: DataType> QuerySource for Stream<DT> {
	type Params = DT::Params;
	type Output = Vec<DT::Data>;

	fn register_and_spawn_slot<K: ?Sized + 'static>(app: &mut App) -> Entity {
		if mark_query_source_registered::<StreamQuerySlot<DT>>(app) {
			app.register_component_as::<dyn streaming_api::RequesterAPI<DT>, StreamQuerySlot<DT>>();
		}
		app.register_dyn_param::<K, StreamSlotDynParam<DT>>();
		app.world_mut().spawn((Name::new("StreamQuerySlot"), StreamQuerySlot::<DT>::default())).id()
	}

	fn acquire<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		params: &Self::Params,
		allowed_tick: DirtyState,
	) -> Option<(Self::Output, DirtyState)> {
		let (mut slots, mut requester) = dyn_params.get::<StreamSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("StreamQuerySlot entity missing");
		let slot_data = &mut *slot_data;
		*slot_data.active.entry(params.clone()).or_default().entry(allowed_tick).or_default() += 1;
		let param_streams = slot_data.streams_by_params.entry(params.clone()).or_default();
		if !param_streams.contains_key(&allowed_tick) {
			let stream_id = requester.request(Request::new(params.clone(), allowed_tick), slot);
			param_streams.insert(allowed_tick, stream_id);
			slot_data.in_flight.insert(stream_id, StreamGathering {
				params: params.clone(),
				allowed_tick,
				min_dirty: DirtyState::UpToDate,
				parts: Vec::new(),
				finished: false,
			});
		}
		None
	}

	fn release<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		params: &Self::Params,
		allowed_tick: DirtyState,
	) {
		let (mut slots, mut requester) = dyn_params.get::<StreamSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("StreamQuerySlot entity missing");
		let slot_data = &mut *slot_data;
		let mut cancelled_ranges = Vec::new();
		release_hold(&mut slot_data.active, params, allowed_tick, |latest, oldest| {
			cancelled_ranges.push((latest, oldest));
			requester.cancel(params, latest, oldest, slot);
		});
		if !cancelled_ranges.is_empty() && let Some(param_streams) = slot_data.streams_by_params.get_mut(params) {
			for (latest, oldest) in cancelled_ranges {
				param_streams.retain(|&tick, &mut stream_id| {
					if in_cancel_range(tick, latest, oldest) {
						slot_data.in_flight.remove(&stream_id);
						false
					} else {
						true
					}
				});
			}
			if param_streams.is_empty() {
				slot_data.streams_by_params.remove(params);
			}
		}
	}

	fn drain_dirtied<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
	) -> FxHashMap<Self::Params, u64> {
		let (mut slots, _) = dyn_params.get::<StreamSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("StreamQuerySlot entity missing");
		drain_dirtied_map(&mut slot_data.dirtied)
	}

	fn drain_completed<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
	) -> FxHashMap<Self::Params, Vec<(DirtyState, Self::Output)>> {
		let (mut slots, mut requester) = dyn_params.get::<StreamSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("StreamQuerySlot entity missing");
		let slot_data = &mut *slot_data;
		if slot_data.finished.is_empty() { return FxHashMap::default(); }
		let finished = std::mem::take(&mut slot_data.finished);
		let mut completed: FxHashMap<Self::Params, Vec<(DirtyState, Self::Output)>> =
			FxHashMap::with_capacity_and_hasher(finished.len(), Default::default());
		for stream_id in finished {
			let Some(gathering) = slot_data.in_flight.remove(&stream_id) else { continue };
			if let Some(param_streams) = slot_data.streams_by_params.get_mut(&gathering.params) {
				if param_streams.get(&gathering.allowed_tick) == Some(&stream_id) {
					param_streams.remove(&gathering.allowed_tick);
				}
				if param_streams.is_empty() {
					slot_data.streams_by_params.remove(&gathering.params);
				}
			}
			if gathering.min_dirty.satisfies(gathering.allowed_tick) {
				completed
					.entry(gathering.params)
					.or_default()
					.push((gathering.min_dirty, gathering.parts));
			} else if slot_data.active.get(&gathering.params).is_some_and(|m| m.contains_key(&gathering.allowed_tick)) {
				let new_id = requester.request(Request::new(gathering.params.clone(), gathering.allowed_tick), slot);
				slot_data.streams_by_params
					.entry(gathering.params.clone())
					.or_default()
					.insert(gathering.allowed_tick, new_id);
				slot_data.in_flight.insert(new_id, StreamGathering {
					params: gathering.params,
					allowed_tick: gathering.allowed_tick,
					min_dirty: DirtyState::UpToDate,
					parts: Vec::new(),
					finished: false,
				});
			}
		}
		completed
	}
}
