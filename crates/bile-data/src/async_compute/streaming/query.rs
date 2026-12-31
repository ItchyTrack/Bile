use std::marker::PhantomData;

use bevy::{ecs::{schedule::InternedSystemSet, system::SystemParamItem}, prelude::*};
use rustc_hash::FxHashMap;
use small_map::FxSmallMap;
use smallvec::SmallVec;

use super::super::query_source::{CompletedBatch, QuerySource, record_dirtied};
use crate::{
	DataType,
	DirtyState,
	IdAllocator,
	ParamId,
	ParamIdAllocator,
	cancel_range::{CancelRange, unheld_range_around},
	id::IdMap,
	setup::DirtiedTick,
	streaming::requester_api as streaming_api,
};

/// Queries a `bile_data::streaming` [`DataType`] by collecting its streamed parts until completion.
pub struct Stream<DT: DataType>(PhantomData<fn() -> DT>);

struct StreamGathering<DT: DataType> {
	param_id: ParamId,
	allowed_tick: DirtyState,
	min_dirty: DirtyState,
	parts: Vec<DT::Data>,
}

#[derive(Default)]
struct StreamHold {
	refcount: usize,
	stream_id: Option<streaming_api::RequesterStreamId>,
}

struct ParamHoldEntry<DT: DataType> {
	params: DT::Params,
	ticks: FxSmallMap<2, DirtyState, StreamHold>,
}

#[derive(Component)]
pub struct StreamQuerySlot<DT: DataType> {
	ids: ParamIdAllocator<DT::Params>,
	streams: IdAllocator<streaming_api::RequesterStreamId>,
	holds: IdMap<ParamId, ParamHoldEntry<DT>>,
	in_flight: FxHashMap<streaming_api::RequesterStreamId, StreamGathering<DT>>,
	in_flight_by_param: IdMap<ParamId, SmallVec<[streaming_api::RequesterStreamId; 1]>>,
}

impl<DT: DataType> Default for StreamQuerySlot<DT> {
	fn default() -> Self {
		Self {
			ids: ParamIdAllocator::default(),
			streams: IdAllocator::default(),
			holds: IdMap::default(),
			in_flight: FxHashMap::default(),
			in_flight_by_param: IdMap::default(),
		}
	}
}

fn remove_in_flight_param(
	in_flight_by_param: &mut IdMap<ParamId, SmallVec<[streaming_api::RequesterStreamId; 1]>>,
	param_id: ParamId,
	stream_id: streaming_api::RequesterStreamId,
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

impl<DT: DataType> QuerySource for Stream<DT> {
	type Params = DT::Params;
	type Output = Vec<DT::Data>;

	type Access = Query<
		'static,
		'static,
		(
			&'static mut StreamQuerySlot<DT>,
			&'static mut streaming_api::Requests<DT>,
			&'static mut streaming_api::Cancels<DT>,
			&'static mut streaming_api::Pushed<DT>,
			&'static mut streaming_api::Finished<DT>,
		),
	>;
	type DirtyAccess =
		(Res<'static, crate::StateTick>, Query<'static, 'static, (&'static mut StreamQuerySlot<DT>, &'static mut streaming_api::Dirtied<DT>)>);

	fn upstream_cancels(out: &mut Vec<InternedSystemSet>) {
		out.push(streaming_api::DataSet::<DT>::Cancel.intern());
	}

	fn register_and_spawn_slot(app: &mut App) -> Entity {
		use crate::async_compute::{Propagate, SlotActivity, builder::register_node_once};
		register_node_once::<StreamQuerySlot<DT>>(app, |app| {
			app.add_systems(
				crate::PropagateDirtySchedule,
				(|mut slots: Query<
					(&streaming_api::Dirtied<DT>, &mut SlotActivity),
					(With<StreamQuerySlot<DT>>, Changed<streaming_api::Dirtied<DT>>),
				>| {
					for (replies, mut slot) in &mut slots {
						slot.dirty = !replies.is_empty();
					}
				})
				.in_set(streaming_api::DataSet::<DT>::PropagateDirty)
				.before(Propagate),
			);
			app.add_systems(
				Update,
				(|mut slots: Query<
					(&streaming_api::Pushed<DT>, &streaming_api::Finished<DT>, &mut SlotActivity),
					(With<StreamQuerySlot<DT>>, Or<(Changed<streaming_api::Pushed<DT>>, Changed<streaming_api::Finished<DT>>)>),
				>| {
					for (replies, end, mut slot) in &mut slots {
						slot.completed = !replies.is_empty() || !end.is_empty();
					}
				})
				.in_set(streaming_api::DataSet::<DT>::PassData),
			);
		});
		app.world_mut()
			.spawn((
				SlotActivity::default(),
				Name::new("StreamQuerySlot"),
				StreamQuerySlot::<DT>::default(),
				streaming_api::Requests::<DT>::default(),
				streaming_api::Cancels::<DT>::default(),
				streaming_api::Dirtied::<DT>::default(),
				streaming_api::Pushed::<DT>::default(),
				streaming_api::Finished::<DT>::default(),
			))
			.id()
	}

	fn acquire(
		access: &mut SystemParamItem<'_, '_, Self::Access>, slot: Entity, requests: &[(&Self::Params, DirtyState)],
	) -> SmallVec<[(ParamId, Option<(Self::Output, DirtyState)>); 1]> {
		if requests.is_empty() { return SmallVec::new(); }
		let (mut slot_data, mut requester, ..) = access.get_mut(slot).expect("query slot missing");
		let slot_data = &mut *slot_data;

		let mut miss_reqs: SmallVec<[(&DT::Params, DirtyState); 8]> = SmallVec::new();
		let mut miss_counts: SmallVec<[usize; 8]> = SmallVec::new();
		let mut batch_misses: FxSmallMap<8, (&DT::Params, DirtyState), usize> = FxSmallMap::default();
		let mut out_map: SmallVec<[Result<ParamId, usize>; 8]> = SmallVec::with_capacity(requests.len());

		for &(params, allowed_tick) in requests {
			if let Some(param_id) = slot_data.ids.id(params)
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
				miss_reqs.push((params, allowed_tick));
				miss_counts.push(1);
				out_map.push(Err(miss_idx));
			}
		}
		drop(batch_misses);

		let mut miss_ids: SmallVec<[ParamId; 8]> = SmallVec::new();
		if !miss_reqs.is_empty() {
			miss_ids.reserve(miss_reqs.len());
			for ((params, allowed_tick), count) in miss_reqs.into_iter().zip(miss_counts) {
				let (param_id, _) = slot_data.ids.allocate(params);
				let stream_id = slot_data.streams.alloc();
				requester.push(streaming_api::RequestArgs {
					stream_id,
					param_id: streaming_api::RequesterParamId(param_id),
					params: params.clone(),
					allowed_tick,
				});
				miss_ids.push(param_id);
				let entry = slot_data.holds.get_or_insert_with(param_id, || ParamHoldEntry {
					params: params.clone(),
					ticks: FxSmallMap::default(),
				});
				if let Some(hold) = entry.ticks.get_mut(&allowed_tick) {
					hold.refcount += count;
					hold.stream_id = Some(stream_id);
				} else {
					entry.ticks.insert(allowed_tick, StreamHold {
						refcount: count,
						stream_id: Some(stream_id),
					});
				}
				slot_data.in_flight.insert(stream_id, StreamGathering {
					param_id,
					allowed_tick,
					min_dirty: DirtyState::UpToDate,
					parts: Vec::new(),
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

	fn release(access: &mut SystemParamItem<'_, '_, Self::Access>, slot: Entity, releases: &[(ParamId, DirtyState)]) {
		if releases.is_empty() {
			return;
		}
		let (mut slot_data, _, mut output, ..) = access.get_mut(slot).expect("query slot missing");
		let slot_data = &mut *slot_data;
		for &(param_id, allowed_tick) in releases {
			let Some(entry) = slot_data.holds.get_mut(param_id) else { continue };
			let Some(hold) = entry.ticks.get_mut(&allowed_tick) else { continue };
			hold.refcount -= 1;
			if hold.refcount > 0 { continue; }
			let removed = entry.ticks.remove(&allowed_tick).expect("just found");
			if let Some(stream_id) = removed.stream_id {
				slot_data.in_flight.remove(&stream_id);
				remove_in_flight_param(&mut slot_data.in_flight_by_param, param_id, stream_id);
				slot_data.streams.free(stream_id);
			}
			if entry.ticks.is_empty() {
				slot_data.holds.remove(param_id);
				slot_data.ids.remove(param_id);
				output.push(streaming_api::CancelArgs { param_id: streaming_api::RequesterParamId(param_id), range: CancelRange::ALL });
			} else if let Some(range) = unheld_range_around(entry.ticks.iter().map(|(&tick, _)| tick), allowed_tick) {
				output.push(streaming_api::CancelArgs { param_id: streaming_api::RequesterParamId(param_id), range });
			}
		}
	}

	fn drain_dirtied(access: &mut SystemParamItem<'_, '_, Self::DirtyAccess>, slot: Entity, out: &mut FxHashMap<ParamId, DirtiedTick>) {
		out.clear();
		let (mut slot_data, mut replies) = access.1.get_mut(slot).expect("query slot missing");
		let slot_data = &mut *slot_data;
		for dirty in replies.drain(..) {
			let param_id = dirty.param_id.0;
			if let Some(streams) = slot_data.in_flight_by_param.get(param_id) {
				for &stream_id in streams {
					if let Some(gathering) = slot_data.in_flight.get_mut(&stream_id) {
						gathering.min_dirty = gathering.min_dirty.min(DirtyState::Dirty(access.0.dirtied_tick()));
					}
				}
			}
			record_dirtied(out, &param_id, access.0.dirtied_tick());
		}
	}

	fn drain_completed(access: &mut SystemParamItem<'_, '_, Self::Access>, slot: Entity, out: &mut CompletedBatch<ParamId, Self::Output>) {
		out.clear();
		let (mut slot_data, mut requester, _, mut replies, mut end) = access.get_mut(slot).expect("query slot missing");
		let slot_data = &mut *slot_data;
		for push in replies.drain(..) {
			let Some(gathering) = slot_data.in_flight.get_mut(&push.stream_id) else { continue };
			gathering.min_dirty = gathering.min_dirty.min(push.dirty_state);
			gathering.parts.push(push.data);
		}
		let mut retry_items: SmallVec<[(ParamId, DirtyState); 4]> = SmallVec::new();
		for streaming_api::FinishArgs { stream_id, .. } in end.drain(..) {
			slot_data.streams.free(stream_id);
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
		for (param_id, allowed_tick) in retry_items {
			let new_id = slot_data.streams.alloc();
			let params = slot_data.holds[param_id].params.clone();
			requester.push(streaming_api::RequestArgs {
				stream_id: new_id,
				param_id: streaming_api::RequesterParamId(param_id),
				params,
				allowed_tick,
			});
			if let Some(hold) = slot_data.holds.get_mut(param_id).and_then(|e| e.ticks.get_mut(&allowed_tick)) {
				hold.stream_id = Some(new_id);
			}
			slot_data.in_flight.insert(new_id, StreamGathering {
				param_id,
				allowed_tick,
				min_dirty: DirtyState::UpToDate,
				parts: Vec::new(),
			});
			slot_data.in_flight_by_param.get_or_default(param_id).push(new_id);
		}
	}
}
