use std::marker::PhantomData;

use bevy::prelude::*;
use bevy_trait_query::RegisterExt;
use rustc_hash::FxHashMap;

use crate::{
	DataType, DirtyState, Request,
	cancel_range::{for_each_unheld_range, in_cancel_range},
	dyn_system_params::{DynParam, DynSystemParams, RegisterDynParam},
	streaming::api as streaming_api,
};
use super::super::query_source::{CompletedBatch, QuerySource, mark_query_source_registered, record_dirtied};

/// Queries a `bile_data::streaming` [`DataType`] by collecting its streamed parts until completion.
pub struct Stream<DT: DataType>(PhantomData<fn() -> DT>);

struct StreamGathering<DT: DataType> {
	params: DT::Params,
	allowed_tick: DirtyState,
	min_dirty: DirtyState,
	parts: Vec<DT::Data>,
	finished: bool,
}

#[derive(Default)]
struct StreamHold {
	refcount: usize,
	stream_id: Option<streaming_api::StreamId>,
}

#[derive(Component)]
pub struct StreamQuerySlot<DT: DataType> {
	holds: FxHashMap<DT::Params, FxHashMap<DirtyState, StreamHold>>,
	in_flight: FxHashMap<streaming_api::StreamId, StreamGathering<DT>>,
	finished: Vec<streaming_api::StreamId>,
	finished_scratch: Vec<streaming_api::StreamId>,
	dirtied: FxHashMap<DT::Params, u64>,
}

impl<DT: DataType> Default for StreamQuerySlot<DT> {
	fn default() -> Self {
		Self {
			holds: FxHashMap::default(),
			in_flight: FxHashMap::default(),
			finished: Vec::new(),
			finished_scratch: Vec::new(),
			dirtied: FxHashMap::default(),
		}
	}
}

impl<DT: DataType> streaming_api::SimpleRequesterAPI<DT> for StreamQuerySlot<DT> {
	fn push(&mut self, pushes: &mut [Option<streaming_api::PushArgs<'_, DT>>]) {
		for push in pushes {
			let Some(push) = push.take() else { continue };
			let Some(gathering) = self.in_flight.get_mut(&push.stream_id).filter(|g| !g.finished) else { continue };
			gathering.min_dirty = gathering.min_dirty.min(push.dirty_state);
			gathering.parts.push(push.data);
		}
	}

	fn finish(&mut self, finishes: &[streaming_api::FinishArgs<'_, DT>]) {
		for finish in finishes {
			let Some(gathering) = self.in_flight.get_mut(&finish.stream_id).filter(|g| !g.finished) else { continue };
			gathering.finished = true;
			self.finished.push(finish.stream_id);
		}
	}

	fn dirty_data(&mut self, dirtied: &[streaming_api::DirtyDataArgs<'_, DT>]) {
		for dirty in dirtied {
			if let Some(param_holds) = self.holds.get(dirty.params) {
				for hold in param_holds.values() {
					if let Some(stream_id) = hold.stream_id
						&& let Some(gathering) = self.in_flight.get_mut(&stream_id)
					{
						gathering.min_dirty = gathering.min_dirty.min(DirtyState::Dirty { tick: dirty.last_clean_tick });
					}
				}
			}
			record_dirtied(&mut self.dirtied, dirty.params, dirty.last_clean_tick);
		}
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
		let hold = slot_data.holds.entry(params.clone()).or_default().entry(allowed_tick).or_default();
		hold.refcount += 1;
		if hold.stream_id.is_none() {
			let stream_id = requester.request(slot, &[Request::new(params.clone(), allowed_tick)])[0];
			hold.stream_id = Some(stream_id);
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
		let Some(param_holds) = slot_data.holds.get_mut(params) else { return };
		let Some(hold) = param_holds.get_mut(&allowed_tick) else { return };
		hold.refcount -= 1;
		if hold.refcount > 0 { return; }
		let removed = param_holds.remove(&allowed_tick).expect("just found");
		if let Some(stream_id) = removed.stream_id {
			slot_data.in_flight.remove(&stream_id);
		}
		if param_holds.is_empty() {
			slot_data.holds.remove(params);
			requester.cancel(slot, &[streaming_api::CancelArgs { params, latest: DirtyState::UpToDate, oldest: None }]);
		} else {
			for_each_unheld_range(param_holds.keys().copied(), DirtyState::UpToDate, None, |latest, oldest| {
				if in_cancel_range(allowed_tick, latest, oldest) {
					requester.cancel(slot, &[streaming_api::CancelArgs { params, latest, oldest }]);
				}
			});
		}
	}

	fn drain_dirtied<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		out: &mut FxHashMap<Self::Params, u64>,
	) {
		out.clear();
		let (mut slots, _) = dyn_params.get::<StreamSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("StreamQuerySlot entity missing");
		std::mem::swap(&mut slot_data.dirtied, out);
	}

	fn drain_completed<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		out: &mut CompletedBatch<Self::Params, Self::Output>,
	) {
		out.clear();
		let (mut slots, mut requester) = dyn_params.get::<StreamSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("StreamQuerySlot entity missing");
		let slot_data = &mut *slot_data;
		if slot_data.finished.is_empty() { return; }
		slot_data.finished_scratch.clear();
		let mut finished = std::mem::take(&mut slot_data.finished_scratch);
		std::mem::swap(&mut slot_data.finished, &mut finished);
		for stream_id in finished.drain(..) {
			let Some(gathering) = slot_data.in_flight.remove(&stream_id) else { continue };
			if gathering.min_dirty.satisfies(gathering.allowed_tick) {
				if let Some(hold) = slot_data.holds.get_mut(&gathering.params).and_then(|m| m.get_mut(&gathering.allowed_tick))
					&& hold.stream_id == Some(stream_id)
				{
					hold.stream_id = None;
				}
				out.push(gathering.params, gathering.min_dirty, gathering.parts);
			} else if let Some(hold) = slot_data.holds.get_mut(&gathering.params).and_then(|m| m.get_mut(&gathering.allowed_tick)) {
				let new_id = requester.request(slot, &[Request::new(gathering.params.clone(), gathering.allowed_tick)])[0];
				hold.stream_id = Some(new_id);
				slot_data.in_flight.insert(new_id, StreamGathering {
					params: gathering.params,
					allowed_tick: gathering.allowed_tick,
					min_dirty: DirtyState::UpToDate,
					parts: Vec::new(),
					finished: false,
				});
			}
		}
		slot_data.finished_scratch = finished;
	}
}
