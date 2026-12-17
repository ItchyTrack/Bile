use std::marker::PhantomData;

use bevy::prelude::*;
use bevy_trait_query::{One, RegisterExt};
use rustc_hash::{FxHashMap, FxHashSet};
use small_map::FxSmallSet;
use smallvec::SmallVec;
use tracy_client::span;

use crate::{DataType, DirtyState, Request, cancel_range::{for_each_unheld_range, in_cancel_range}, dyn_system_params::{DynParam, RegisterDynParam}};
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

// Keeps no data. A request joins a stream of the same request until anything was passed on it, after that it gets a
// new stream that is requested from the fulfillers again.
#[derive(Resource)]
pub struct Storage<DT: DataType> {
	next_stream_id: u64,
	streams: FxHashMap<DT::Params, FxHashMap<StreamId, (DirtyState, FxHashSet<Entity>, bool)>>, // Params -> Stream -> The allowed tick it was requested with, its requesters, and if anything was passed on it
	stream_params: FxHashMap<StreamId, DT::Params>, // The fulfillers pass by the stream alone
	free_requester_sets: Vec<FxHashSet<Entity>>,
}

impl<DT: DataType> Default for Storage<DT> {
	fn default() -> Self {
		Self {
			next_stream_id: 0,
			streams: FxHashMap::default(),
			stream_params: FxHashMap::default(),
			free_requester_sets: Vec::new(),
		}
	}
}

impl<DT: DataType> StorageRequesterAPI<DT> for Storage<DT> {
	fn request(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		requester: Entity,
		requests: &[Request<DT>],
	) -> SmallVec<[StreamId; 4]> {
		let _zone = span!("streaming::Storage::request");
		let mut out = SmallVec::with_capacity(requests.len());
		let mut miss_reqs: Vec<Request<DT>> = Vec::new();
		let mut miss_ids: Vec<StreamId> = Vec::new();
		for request in requests {
			let streams = self.streams.entry(request.params.clone()).or_default();
			if let Some((&stream_id, (_, requesters, _))) = streams.iter_mut().find(|(_, (allowed_tick, _, passed))| *allowed_tick == request.allowed_tick && !passed) {
				requesters.insert(requester);
				out.push(stream_id);
				continue;
			}
			let stream_id = StreamId(self.next_stream_id);
			self.next_stream_id += 1;
			let mut requesters = self.free_requester_sets.pop().unwrap_or_default();
			requesters.insert(requester);
			streams.insert(stream_id, (request.allowed_tick, requesters, false));
			self.stream_params.insert(stream_id, request.params.clone());
			miss_reqs.push(request.clone());
			miss_ids.push(stream_id);
			out.push(stream_id);
		}
		if miss_reqs.is_empty() { return out; }

		let (mut fulfillers, mut fulfiller_params) = storage_params.get::<StorageRequesterSystemParams<DT>>();
		let mut best: Vec<Option<(f32, Entity)>> = vec![None; miss_reqs.len()];
		for (entity, fulfiller) in &fulfillers {
			let costs = fulfiller.cost(&mut fulfiller_params, &miss_reqs);
			for (i, cost) in costs.into_iter().enumerate() {
				let Some(cost) = cost else { continue; };
				if best[i].is_none_or(|(best_cost, _)| cost < best_cost) {
					best[i] = Some((cost, entity));
				}
			}
		}
		let mut by_fulfiller: Vec<(Entity, usize)> = best.into_iter().enumerate().map(|(i, winner)| {
			// TODO: a failure path, for now a request nothing can fulfill is a bug
			let Some((_, entity)) = winner else { panic!("No fulfiller of {} can fulfill the request", std::any::type_name::<DT>()); };
			(entity, i)
		}).collect();
		by_fulfiller.sort_unstable_by_key(|&(entity, idx)| (entity, idx));
		let mut opt_reqs: Vec<Option<Request<DT>>> = miss_reqs.drain(..).map(Some).collect();
		let mut send_batch: Vec<Option<StreamRequestArgs<DT>>> = Vec::new();
		for group in by_fulfiller.chunk_by(|a, b| a.0 == b.0) {
			let entity = group[0].0;
			send_batch.clear();
			send_batch.extend(group.iter().map(|&(_, i)| Some(StreamRequestArgs {
				stream_id: miss_ids[i],
				request: opt_reqs[i].take().expect("Unique miss index"),
			})));
			fulfillers.get_mut(entity).expect("It was just found").1
				.request(&mut fulfiller_params, &mut send_batch);
		}
		out
	}

	fn cancel(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		requester: Entity,
		cancels: &[CancelArgs<'_, DT>],
	) {
		let _zone = span!("streaming::Storage::cancel");
		let Self { streams: all_streams, stream_params, free_requester_sets, .. } = self;
		let mut cancelled: SmallVec<[DirtyState; 8]> = SmallVec::new();
		let mut cancel_ranges: SmallVec<[(usize, DirtyState, Option<u64>); 8]> = SmallVec::new();
		for (idx, &CancelArgs { params, latest, oldest }) in cancels.iter().enumerate() {
			let Some(streams) = all_streams.get_mut(params) else { continue; };
			cancelled.clear();
			streams.retain(|stream_id, (allowed_tick, requesters, _)| {
				if !in_cancel_range(*allowed_tick, latest, oldest) || !requesters.remove(&requester) || !requesters.is_empty() { return true; }
				stream_params.remove(stream_id);
				free_requester_sets.push(std::mem::take(requesters));
				cancelled.push(*allowed_tick);
				false
			});
			if cancelled.is_empty() {
				if streams.is_empty() { all_streams.remove(params); }
				continue;
			}
			// Only what no other stream still holds, the fulfillers are not told which stream it was
			if streams.is_empty() {
				all_streams.remove(params);
				for_each_unheld_range(std::iter::empty(), latest, oldest, |latest, oldest| {
					cancel_ranges.push((idx, latest, oldest));
				});
			} else {
				let held = streams.values().map(|(allowed_tick, _, _)| *allowed_tick);
				for_each_unheld_range(held, latest, oldest, |latest, oldest| {
					if cancelled.iter().any(|&allowed_tick| in_cancel_range(allowed_tick, latest, oldest)) {
						cancel_ranges.push((idx, latest, oldest));
					}
				});
			}
		}
		if cancel_ranges.is_empty() { return; }
		let fulfiller_cancels: SmallVec<[CancelArgs<'_, DT>; 8]> = cancel_ranges.iter()
			.map(|&(idx, latest, oldest)| CancelArgs { params: cancels[idx].params, latest, oldest })
			.collect();
		let (mut fulfillers, mut fulfiller_params) = storage_params.get::<StorageRequesterSystemParams<DT>>();
		for (_, mut fulfiller) in &mut fulfillers {
			fulfiller.cancel(&mut fulfiller_params, &fulfiller_cancels);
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
		let mut deliveries: Vec<(Entity, usize)> = Vec::new();
		for (push_idx, push) in pushes.iter_mut().enumerate() {
			let Some(StoragePushArgs { stream_id, .. }) = push.as_ref() else { continue; };
			let Some(params) = self.stream_params.get(stream_id) else {
				push.take();
				continue;
			};
			let Some((_, requesters, passed)) = self.streams.get_mut(params).and_then(|streams| streams.get_mut(stream_id)) else {
				push.take();
				continue;
			};
			*passed = true;
			if requesters.is_empty() {
				push.take();
				continue;
			}
			remaining[push_idx] = requesters.len();
			for &requester in requesters.iter() {
				deliveries.push((requester, push_idx));
			}
		}
		if deliveries.is_empty() { return; }
		deliveries.sort_unstable_by_key(|&(requester, idx)| (requester, idx));
		let (mut requester_apis, mut requester_params) = storage_params.get::<StorageFulfillerSystemParams<DT>>();
		let mut send_batch: Vec<Option<PushArgs<'_, DT>>> = Vec::new();
		for group in deliveries.chunk_by(|a, b| a.0 == b.0) {
			let requester = group[0].0;
			let Ok(mut requester_api) = requester_apis.get_mut(requester) else { continue; };
			send_batch.clear();
			for &(_, push_idx) in group {
				remaining[push_idx] -= 1;
				let (stream_id, dirty_state, data) = if remaining[push_idx] == 0 {
					let StoragePushArgs { stream_id, dirty_state, data } = pushes[push_idx].take().expect("Remaining count matches deliveries");
					(stream_id, dirty_state, data)
				} else {
					let StoragePushArgs { stream_id, dirty_state, data } = pushes[push_idx].as_ref().expect("Remaining count matches deliveries");
					(*stream_id, *dirty_state, data.clone())
				};
				let params = &self.stream_params[&stream_id];
				send_batch.push(Some(PushArgs { stream_id, params, dirty_state, data }));
			}
			requester_api.push(&mut requester_params, &mut send_batch);
		}
	}

	fn finish(&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		stream_ids: &[StreamId],
	) {
		let _zone = span!("streaming::Storage::finish");
		let mut deliveries: Vec<(Entity, StreamId)> = Vec::new();
		for &stream_id in stream_ids {
			let Some(params) = self.stream_params.get(&stream_id) else { continue; };
			let Some((_, requesters, passed)) = self.streams.get_mut(params).and_then(|streams| streams.get_mut(&stream_id)) else { continue; };
			*passed = true;
			for &requester in requesters.iter() {
				deliveries.push((requester, stream_id));
			}
		}
		if deliveries.is_empty() { return; }
		deliveries.sort_unstable_by_key(|&(requester, _)| requester);
		let (mut requester_apis, mut requester_params) = storage_params.get::<StorageFulfillerSystemParams<DT>>();
		let mut send_batch: SmallVec<[FinishArgs<'_, DT>; 8]> = SmallVec::new();
		for group in deliveries.chunk_by(|a, b| a.0 == b.0) {
			let requester = group[0].0;
			let Ok(mut requester_api) = requester_apis.get_mut(requester) else { continue; };
			send_batch.clear();
			send_batch.extend(group.iter().map(|&(_, stream_id)| FinishArgs {
				stream_id,
				params: &self.stream_params[&stream_id],
			}));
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
		for (dirty_idx, &DirtyDataArgs { params, .. }) in dirtied.iter().enumerate() {
			let Some(streams) = self.streams.get(params) else { continue; };
			// Only the requesters that got something, once per dirty entry
			dirty_seen.clear();
			for requester in streams.values().filter(|(_, _, passed)| *passed).flat_map(|(_, requesters, _)| requesters.iter().copied()) {
				if dirty_seen.insert(requester) {
					deliveries.push((requester, dirty_idx));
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
				DirtyDataArgs { params: d.params, last_clean_tick: d.last_clean_tick, diff: d.diff }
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
