use std::marker::PhantomData;

use bevy::prelude::*;
use bevy_trait_query::RegisterExt;
use rustc_hash::FxHashMap;
use small_map::FxSmallMap;
use smallvec::SmallVec;

use crate::{
	DataType, DirtyState, ParamId,
	cancel_range::{for_each_unheld_range, in_cancel_range},
	dyn_system_params::{DynParam, DynSystemParams, RegisterDynParam},
	id::IdMap,
	streaming::api as streaming_api,
};
use super::super::query_source::{CompletedBatch, QuerySource, mark_query_source_registered, record_dirtied};

/// Queries a `bile_data::streaming` [`DataType`] by collecting its streamed parts until completion.
pub struct Stream<DT: DataType>(PhantomData<fn() -> DT>);

struct StreamGathering<DT: DataType> {
	param_id: ParamId,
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

struct ParamHoldEntry<DT: DataType> {
	params: DT::Params,
	ticks: FxSmallMap<2, DirtyState, StreamHold>,
}

#[derive(Component)]
pub struct StreamQuerySlot<DT: DataType> {
	holds: IdMap<ParamId, ParamHoldEntry<DT>>,
	param_ids: FxHashMap<DT::Params, ParamId>,
	in_flight: FxHashMap<streaming_api::StreamId, StreamGathering<DT>>,
	in_flight_by_param: IdMap<ParamId, SmallVec<[streaming_api::StreamId; 1]>>,
	finished: Vec<streaming_api::StreamId>,
	finished_scratch: Vec<streaming_api::StreamId>,
	dirtied: FxHashMap<ParamId, u64>,
}

impl<DT: DataType> Default for StreamQuerySlot<DT> {
	fn default() -> Self {
		Self {
			holds: IdMap::default(),
			param_ids: FxHashMap::default(),
			in_flight: FxHashMap::default(),
			in_flight_by_param: IdMap::default(),
			finished: Vec::new(),
			finished_scratch: Vec::new(),
			dirtied: FxHashMap::default(),
		}
	}
}

fn remove_in_flight_param(
	in_flight_by_param: &mut IdMap<ParamId, SmallVec<[streaming_api::StreamId; 1]>>,
	param_id: ParamId,
	stream_id: streaming_api::StreamId,
) {
	if let Some(streams) = in_flight_by_param.get_mut(param_id) {
		if let Some(pos) = streams.iter().position(|&id| id == stream_id) {
			streams.swap_remove(pos);
		}
		if streams.is_empty() {
			in_flight_by_param.remove(param_id);
		}
	}
}

impl<DT: DataType> streaming_api::SimpleRequesterAPI<DT> for StreamQuerySlot<DT> {
	fn push(&mut self, pushes: &mut [Option<streaming_api::PushArgs<DT>>]) {
		for push in pushes {
			let Some(push) = push.take() else { continue };
			let Some(gathering) = self.in_flight.get_mut(&push.stream_id).filter(|g| !g.finished) else { continue };
			gathering.min_dirty = gathering.min_dirty.min(push.dirty_state);
			gathering.parts.push(push.data);
		}
	}

	fn finish(&mut self, finishes: &[streaming_api::FinishArgs]) {
		for finish in finishes {
			let Some(gathering) = self.in_flight.get_mut(&finish.stream_id).filter(|g| !g.finished) else { continue };
			gathering.finished = true;
			self.finished.push(finish.stream_id);
		}
	}

	fn dirty_data(&mut self, dirtied: &[streaming_api::DirtyDataArgs<'_, DT>]) {
		for dirty in dirtied {
			if let Some(streams) = self.in_flight_by_param.get(dirty.param_id) {
				for &stream_id in streams {
					if let Some(gathering) = self.in_flight.get_mut(&stream_id) {
						gathering.min_dirty = gathering.min_dirty.min(DirtyState::Dirty { tick: dirty.last_clean_tick });
					}
				}
			}
			record_dirtied(&mut self.dirtied, &dirty.param_id, dirty.last_clean_tick);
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
		requests: &[(&Self::Params, DirtyState)],
	) -> SmallVec<[(ParamId, Option<(Self::Output, DirtyState)>); 1]> {
		if requests.is_empty() { return SmallVec::new(); }
		let (mut slots, mut requester) = dyn_params.get::<StreamSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("StreamQuerySlot entity missing");
		let slot_data = &mut *slot_data;

		let mut miss_reqs: SmallVec<[streaming_api::StorageRequestArgs<'_, DT>; 8]> = SmallVec::new();
		let mut miss_counts: SmallVec<[usize; 8]> = SmallVec::new();
		let mut batch_misses: FxSmallMap<8, (&DT::Params, DirtyState), usize> = FxSmallMap::default();
		let mut out_map: SmallVec<[Result<ParamId, usize>; 8]> = SmallVec::with_capacity(requests.len());

		for &(params, allowed_tick) in requests {
			if let Some(&param_id) = slot_data.param_ids.get(params)
				&& let Some(entry) = slot_data.holds.get_mut(param_id)
				&& let Some(hold) = entry.ticks.get_mut(&allowed_tick)
				&& hold.stream_id.is_some()
			{
				hold.refcount += 1;
				out_map.push(Ok(param_id));
				continue;
			}
			let key = (params, allowed_tick);
			if let Some(&miss_idx) = batch_misses.get(&key) {
				miss_counts[miss_idx] += 1;
				out_map.push(Err(miss_idx));
			} else {
				let miss_idx = miss_reqs.len();
				batch_misses.insert(key, miss_idx);
				miss_reqs.push(streaming_api::StorageRequestArgs { params, allowed_tick });
				miss_counts.push(1);
				out_map.push(Err(miss_idx));
			}
		}
		drop(batch_misses);

		let mut miss_ids: SmallVec<[ParamId; 8]> = SmallVec::new();
		if !miss_reqs.is_empty() {
			let requested = requester.request(slot, &miss_reqs);
			miss_ids.reserve(requested.len());
			for ((req, count), (stream_id, param_id)) in miss_reqs.into_iter().zip(miss_counts).zip(requested) {
				miss_ids.push(param_id);
				slot_data.param_ids.entry(req.params.clone()).or_insert(param_id);
				let entry = slot_data.holds.get_or_insert_with(param_id, || ParamHoldEntry {
					params: req.params.clone(),
					ticks: FxSmallMap::default(),
				});
				if let Some(hold) = entry.ticks.get_mut(&req.allowed_tick) {
					hold.refcount += count;
					hold.stream_id = Some(stream_id);
				} else {
					entry.ticks.insert(req.allowed_tick, StreamHold {
						refcount: count,
						stream_id: Some(stream_id),
					});
				}
				slot_data.in_flight.insert(stream_id, StreamGathering {
					param_id,
					allowed_tick: req.allowed_tick,
					min_dirty: DirtyState::UpToDate,
					parts: Vec::new(),
					finished: false,
				});
				slot_data.in_flight_by_param.get_or_default(param_id).push(stream_id);
			}
		}

		out_map.into_iter().map(|item| {
			let param_id = match item {
				Ok(param_id) => param_id,
				Err(miss_idx) => miss_ids[miss_idx],
			};
			(param_id, None)
		}).collect()
	}

	fn release<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		releases: &[(ParamId, DirtyState)],
	) {
		if releases.is_empty() { return; }
		let (mut slots, mut requester) = dyn_params.get::<StreamSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("StreamQuerySlot entity missing");
		let slot_data = &mut *slot_data;
		let mut cancels: SmallVec<[streaming_api::CancelArgs; 8]> = SmallVec::new();
		for &(param_id, allowed_tick) in releases {
			let Some(entry) = slot_data.holds.get_mut(param_id) else { continue };
			let Some(hold) = entry.ticks.get_mut(&allowed_tick) else { continue };
			hold.refcount -= 1;
			if hold.refcount > 0 { continue; }
			let removed = entry.ticks.remove(&allowed_tick).expect("just found");
			if let Some(stream_id) = removed.stream_id {
				slot_data.in_flight.remove(&stream_id);
				remove_in_flight_param(&mut slot_data.in_flight_by_param, param_id, stream_id);
			}
			if entry.ticks.is_empty() {
				let removed_entry = slot_data.holds.remove(param_id).expect("just found");
				slot_data.param_ids.remove(&removed_entry.params);
				cancels.push(streaming_api::CancelArgs { param_id, latest: DirtyState::UpToDate, oldest: None });
			} else {
				let held = entry.ticks.iter().map(|(&tick, _)| tick);
				for_each_unheld_range(held, DirtyState::UpToDate, None, |latest, oldest| {
					if in_cancel_range(allowed_tick, latest, oldest) {
						cancels.push(streaming_api::CancelArgs { param_id, latest, oldest });
					}
				});
			}
		}
		if !cancels.is_empty() {
			requester.cancel(slot, &cancels);
		}
	}

	fn drain_dirtied<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		out: &mut FxHashMap<ParamId, u64>,
	) {
		out.clear();
		let (mut slots, _) = dyn_params.get::<StreamSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("StreamQuerySlot entity missing");
		std::mem::swap(&mut slot_data.dirtied, out);
	}

	fn drain_completed<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		out: &mut CompletedBatch<ParamId, Self::Output>,
	) {
		out.clear();
		let (mut slots, mut requester) = dyn_params.get::<StreamSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("StreamQuerySlot entity missing");
		let slot_data = &mut *slot_data;
		if slot_data.finished.is_empty() { return; }
		slot_data.finished_scratch.clear();
		let mut finished = std::mem::take(&mut slot_data.finished_scratch);
		std::mem::swap(&mut slot_data.finished, &mut finished);
		let mut retry_items: SmallVec<[(ParamId, DirtyState); 4]> = SmallVec::new();
		for stream_id in finished.drain(..) {
			let Some(gathering) = slot_data.in_flight.remove(&stream_id) else { continue };
			remove_in_flight_param(&mut slot_data.in_flight_by_param, gathering.param_id, stream_id);
			if gathering.min_dirty.satisfies(gathering.allowed_tick) {
				if let Some(hold) = slot_data.holds.get_mut(gathering.param_id).and_then(|e| e.ticks.get_mut(&gathering.allowed_tick))
					&& hold.stream_id == Some(stream_id)
				{
					hold.stream_id = None;
				}
				out.push(gathering.param_id, gathering.min_dirty, gathering.parts);
			} else if let Some(entry) = slot_data.holds.get(gathering.param_id)
				&& entry.ticks.contains_key(&gathering.allowed_tick)
			{
				retry_items.push((gathering.param_id, gathering.allowed_tick));
			}
		}
		if !retry_items.is_empty() {
			let new_ids = {
				let retry_reqs: SmallVec<[streaming_api::StorageRequestArgs<'_, DT>; 4]> = retry_items.iter()
					.map(|&(param_id, allowed_tick)| streaming_api::StorageRequestArgs {
						params: &slot_data.holds[param_id].params,
						allowed_tick,
					})
					.collect();
				requester.request(slot, &retry_reqs)
			};
			for ((_, allowed_tick), (new_id, param_id)) in retry_items.into_iter().zip(new_ids) {
				if let Some(hold) = slot_data.holds.get_mut(param_id).and_then(|e| e.ticks.get_mut(&allowed_tick)) {
					hold.stream_id = Some(new_id);
				}
				slot_data.in_flight.insert(new_id, StreamGathering {
					param_id,
					allowed_tick,
					min_dirty: DirtyState::UpToDate,
					parts: Vec::new(),
					finished: false,
				});
				slot_data.in_flight_by_param.get_or_default(param_id).push(new_id);
			}
		}
		slot_data.finished_scratch = finished;
	}
}
