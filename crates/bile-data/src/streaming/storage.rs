use std::marker::PhantomData;

use bevy::prelude::*;
use bevy_trait_query::{One, RegisterExt};
use small_map::FxSmallSet;
use smallvec::SmallVec;
use tracy_client::span;

use crate::{
	CostArgs, DataType, DirtyState, ParamId, StorageRequestArgs,
	cancel_range::{for_each_unheld_range, in_cancel_range},
	dyn_system_params::{DynParam, RegisterDynParam},
	id::{IdAllocator, IdMap},
	params::ParamIdAllocator,
};
use super::api::{CancelArgs, DirtyDataArgs, DynFulfillerParams, DynRequesterParams, DynStorageFulfillerParams, DynStorageRequesterParams, FinishArgs, FulfillerAPI, PushArgs, RequesterAPI, StorageFulfillerAPI, StorageFulfillerParams, StoragePushArgs, StorageRequesterAPI, StorageRequesterParams, StreamId, StreamRequestArgs};

// ============================ Streaming Storage ============================

pub struct StorageRequesterSystemParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> DynParam<StorageRequesterParams<DT>> for StorageRequesterSystemParams<DT> {
	type Param = (Query<'static, 'static, (Entity, One<&'static mut dyn FulfillerAPI<DT>>)>, DynFulfillerParams<'static, 'static, DT>);
}

pub struct StorageFulfillerSystemParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> DynParam<StorageFulfillerParams<DT>> for StorageFulfillerSystemParams<DT> {
	type Param = (Query<'static, 'static, One<&'static mut dyn RequesterAPI<DT>>>, DynRequesterParams<'static, 'static, DT>);
}

struct StreamSlot {
	param_id: ParamId,
	allowed_tick: DirtyState,
	requesters: FxSmallSet<2, Entity>,
	passed: bool,
}

// Keeps no data. A request joins a stream of the same request until anything was passed on it, after that it gets a
// new stream that is requested from the fulfillers again.
#[derive(Resource)]
pub struct Storage<DT: DataType> {
	stream_ids: IdAllocator<StreamId>,
	streams: IdMap<StreamId, StreamSlot>,
	params: ParamIdAllocator<DT::Params>,
	streams_by_param: IdMap<ParamId, SmallVec<[StreamId; 1]>>,
}

impl<DT: DataType> Default for Storage<DT> {
	fn default() -> Self {
		Self {
			stream_ids: IdAllocator::default(),
			streams: IdMap::default(),
			params: ParamIdAllocator::default(),
			streams_by_param: IdMap::default(),
		}
	}
}

impl<DT: DataType> StorageRequesterAPI<DT> for Storage<DT> {
	fn request(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		requester: Entity,
		requests: &[StorageRequestArgs<'_, DT>],
	) -> SmallVec<[(StreamId, ParamId); 4]> {
		let _zone = span!("streaming::Storage::request");
		let mut out = SmallVec::with_capacity(requests.len());
		let mut misses: SmallVec<[(StreamId, ParamId, DirtyState); 8]> = SmallVec::new();
		{
			let Self { stream_ids, streams, params, streams_by_param } = self;
			for request in requests {
				let (param_id, inserted) = params.intern(request.params);
				if inserted {
					streams_by_param.insert(param_id, SmallVec::new());
				}
				let param_streams = streams_by_param.get_mut(param_id).expect("param_id just interned");
				if let Some(&stream_id) = param_streams.iter().find(|&&stream_id| {
					streams.get(stream_id).is_some_and(|slot| !slot.passed && slot.allowed_tick == request.allowed_tick)
				}) {
					let slot = streams.get_mut(stream_id).expect("stream just found");
					slot.requesters.insert(requester);
					out.push((stream_id, param_id));
					continue;
				}
				let mut requesters = FxSmallSet::default();
				requesters.insert(requester);
				let stream_id = stream_ids.alloc();
				streams.insert(stream_id, StreamSlot {
					param_id,
					allowed_tick: request.allowed_tick,
					requesters,
					passed: false,
				});
				param_streams.push(stream_id);
				misses.push((stream_id, param_id, request.allowed_tick));
				out.push((stream_id, param_id));
			}
		}
		if misses.is_empty() { return out; }

		let cost_args: SmallVec<[CostArgs<'_, DT>; 8]> = misses.iter()
			.map(|&( _, param_id, allowed_tick)| CostArgs {
				param_id,
				params: self.params.get(param_id).expect("param_id just interned"),
				allowed_tick,
			})
			.collect();
		let (mut fulfillers, mut fulfiller_params) = storage_params.get::<StorageRequesterSystemParams<DT>>();
		let mut best: SmallVec<[Option<(f32, Entity)>; 8]> = smallvec::smallvec![None; misses.len()];
		for (entity, fulfiller) in &fulfillers {
			let costs = fulfiller.cost(&mut fulfiller_params, &cost_args);
			for (i, cost) in costs.into_iter().enumerate() {
				let Some(cost) = cost else { continue; };
				if best[i].is_none_or(|(best_cost, _)| cost < best_cost) {
					best[i] = Some((cost, entity));
				}
			}
		}
		let mut by_fulfiller: SmallVec<[(Entity, usize); 8]> = best.into_iter().enumerate().map(|(i, winner)| {
			// TODO: a failure path, for now a request nothing can fulfill is a bug
			let Some((_, entity)) = winner else { panic!("No fulfiller of {} can fulfill the request", std::any::type_name::<DT>()); };
			(entity, i)
		}).collect();
		by_fulfiller.sort_unstable_by_key(|&(entity, idx)| (entity, idx));
		let mut send_batch: SmallVec<[Option<StreamRequestArgs<DT>>; 8]> = SmallVec::new();
		for group in by_fulfiller.chunk_by(|a, b| a.0 == b.0) {
			let entity = group[0].0;
			send_batch.clear();
			send_batch.extend(group.iter().map(|&(_, i)| {
				let (stream_id, param_id, allowed_tick) = misses[i];
				Some(StreamRequestArgs {
					stream_id,
					param_id,
					params: cost_args[i].params.clone(),
					allowed_tick,
				})
			}));
			fulfillers.get_mut(entity).expect("It was just found").1
				.request(&mut fulfiller_params, &mut send_batch);
		}
		out
	}

	fn cancel(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		requester: Entity,
		cancels: &[CancelArgs],
	) {
		let _zone = span!("streaming::Storage::cancel");
		let Self { stream_ids, streams, params, streams_by_param } = self;
		let mut cancelled: SmallVec<[DirtyState; 8]> = SmallVec::new();
		let mut cancel_ranges: SmallVec<[CancelArgs; 8]> = SmallVec::new();
		for &CancelArgs { param_id, latest, oldest } in cancels {
			let Some(param_streams) = streams_by_param.get_mut(param_id) else { continue; };
			cancelled.clear();
			param_streams.retain(|&mut stream_id| {
				let Some(slot) = streams.get_mut(stream_id) else { return false; };
				if !in_cancel_range(slot.allowed_tick, latest, oldest)
					|| !slot.requesters.remove(&requester)
					|| !slot.requesters.is_empty()
				{
					return true;
				}
				cancelled.push(slot.allowed_tick);
				streams.remove(stream_id);
				stream_ids.free(stream_id);
				false
			});
			if cancelled.is_empty() {
				if param_streams.is_empty() {
					streams_by_param.remove(param_id);
					params.remove(param_id);
				}
				continue;
			}
			// Only what no other stream still holds, the fulfillers are not told which stream it was
			if param_streams.is_empty() {
				streams_by_param.remove(param_id);
				params.remove(param_id);
				for_each_unheld_range(std::iter::empty(), latest, oldest, |latest, oldest| {
					cancel_ranges.push(CancelArgs { param_id, latest, oldest });
				});
			} else {
				let held = param_streams.iter().filter_map(|&stream_id| streams.get(stream_id).map(|slot| slot.allowed_tick));
				for_each_unheld_range(held, latest, oldest, |latest, oldest| {
					if cancelled.iter().any(|&allowed_tick| in_cancel_range(allowed_tick, latest, oldest)) {
						cancel_ranges.push(CancelArgs { param_id, latest, oldest });
					}
				});
			}
		}
		if cancel_ranges.is_empty() { return; }
		let (mut fulfillers, mut fulfiller_params) = storage_params.get::<StorageRequesterSystemParams<DT>>();
		for (_, mut fulfiller) in &mut fulfillers {
			fulfiller.cancel(&mut fulfiller_params, &cancel_ranges);
		}
	}
}

impl<DT: DataType> StorageFulfillerAPI<DT> for Storage<DT> {
	fn push(&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		pushes: &mut [Option<StoragePushArgs<DT>>],
	) {
		let _zone = span!("streaming::Storage::push");
		let mut remaining: SmallVec<[usize; 8]> = smallvec::smallvec![0; pushes.len()];
		let mut deliveries: SmallVec<[(Entity, usize, ParamId); 8]> = SmallVec::new();
		for (push_idx, push) in pushes.iter_mut().enumerate() {
			let Some(StoragePushArgs { stream_id, .. }) = push.as_ref() else { continue; };
			let Some(slot) = self.streams.get_mut(*stream_id) else {
				push.take();
				continue;
			};
			slot.passed = true;
			if slot.requesters.is_empty() {
				push.take();
				continue;
			}
			remaining[push_idx] = slot.requesters.len();
			let param_id = slot.param_id;
			for &requester in slot.requesters.iter() {
				deliveries.push((requester, push_idx, param_id));
			}
		}
		if deliveries.is_empty() { return; }
		deliveries.sort_unstable_by_key(|&(requester, idx, _)| (requester, idx));
		let (mut requester_apis, mut requester_params) = storage_params.get::<StorageFulfillerSystemParams<DT>>();
		let mut send_batch: SmallVec<[Option<PushArgs<DT>>; 8]> = SmallVec::new();
		for group in deliveries.chunk_by(|a, b| a.0 == b.0) {
			let requester = group[0].0;
			let Ok(mut requester_api) = requester_apis.get_mut(requester) else { continue; };
			send_batch.clear();
			for &(_, push_idx, param_id) in group {
				remaining[push_idx] -= 1;
				let (stream_id, dirty_state, data) = if remaining[push_idx] == 0 {
					let StoragePushArgs { stream_id, dirty_state, data } = pushes[push_idx].take().expect("Remaining count matches deliveries");
					(stream_id, dirty_state, data)
				} else {
					let StoragePushArgs { stream_id, dirty_state, data } = pushes[push_idx].as_ref().expect("Remaining count matches deliveries");
					(*stream_id, *dirty_state, data.clone())
				};
				send_batch.push(Some(PushArgs { stream_id, param_id, dirty_state, data }));
			}
			requester_api.push(&mut requester_params, &mut send_batch);
		}
	}

	fn finish(&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		stream_ids: &[StreamId],
	) {
		let _zone = span!("streaming::Storage::finish");
		let mut deliveries: SmallVec<[(Entity, StreamId, ParamId); 8]> = SmallVec::new();
		for &stream_id in stream_ids {
			let Some(slot) = self.streams.get_mut(stream_id) else { continue; };
			slot.passed = true;
			let param_id = slot.param_id;
			for &requester in slot.requesters.iter() {
				deliveries.push((requester, stream_id, param_id));
			}
		}
		if deliveries.is_empty() { return; }
		deliveries.sort_unstable_by_key(|&(requester, ..)| requester);
		let (mut requester_apis, mut requester_params) = storage_params.get::<StorageFulfillerSystemParams<DT>>();
		let mut send_batch: SmallVec<[FinishArgs; 8]> = SmallVec::new();
		for group in deliveries.chunk_by(|a, b| a.0 == b.0) {
			let requester = group[0].0;
			let Ok(mut requester_api) = requester_apis.get_mut(requester) else { continue; };
			send_batch.clear();
			send_batch.extend(group.iter().map(|&(_, stream_id, param_id)| FinishArgs { stream_id, param_id }));
			requester_api.finish(&mut requester_params, &send_batch);
		}
	}

	fn dirty_data(&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		dirtied: &[DirtyDataArgs<'_, DT>],
	) {
		let _zone = span!("streaming::Storage::dirty_data");
		let mut deliveries: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
		let mut dirty_seen: FxSmallSet<8, Entity> = FxSmallSet::default();
		for (dirty_idx, &DirtyDataArgs { param_id, .. }) in dirtied.iter().enumerate() {
			let Some(param_streams) = self.streams_by_param.get(param_id) else { continue; };
			// Only the requesters that got something, once per dirty entry
			dirty_seen.clear();
			for &stream_id in param_streams {
				let Some(slot) = self.streams.get(stream_id) else { continue; };
				if !slot.passed { continue; }
				for &requester in slot.requesters.iter() {
					if dirty_seen.insert(requester) {
						deliveries.push((requester, dirty_idx));
					}
				}
			}
		}
		if deliveries.is_empty() { return; }
		deliveries.sort_unstable_by_key(|&(requester, idx)| (requester, idx));
		let (mut requester_apis, mut requester_params) = storage_params.get::<StorageFulfillerSystemParams<DT>>();
		let mut send_batch: SmallVec<[DirtyDataArgs<'_, DT>; 8]> = SmallVec::new();
		for group in deliveries.chunk_by(|a, b| a.0 == b.0) {
			let requester = group[0].0;
			let Ok(mut requester_api) = requester_apis.get_mut(requester) else { continue; };
			send_batch.clear();
			send_batch.extend(group.iter().map(|&(_, idx)| {
				let d = &dirtied[idx];
				DirtyDataArgs { param_id: d.param_id, last_clean_tick: d.last_clean_tick, diff: d.diff }
			}));
			requester_api.dirty_data(&mut requester_params, &send_batch);
		}
	}
}

pub trait BileAddStreamingStorage {
	fn add_streaming_storage<DT: DataType>(&mut self) -> &mut Self;
}

impl BileAddStreamingStorage for App {
	fn add_streaming_storage<DT: DataType>(&mut self) -> &mut Self {
		self.init_resource::<Storage<DT>>()
			.register_component_as::<dyn StorageRequesterAPI<DT>, Storage<DT>>()
			.register_component_as::<dyn StorageFulfillerAPI<DT>, Storage<DT>>()
			.register_dyn_param::<StorageRequesterParams<DT>, StorageRequesterSystemParams<DT>>()
			.register_dyn_param::<StorageFulfillerParams<DT>, StorageFulfillerSystemParams<DT>>()
	}
}
