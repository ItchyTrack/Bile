use std::marker::PhantomData;

use bevy::prelude::*;
use bevy_trait_query::{One, RegisterExt};
use rustc_hash::{FxHashMap, FxHashSet};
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
	cancel_scratch: Vec<DirtyState>,
	dirty_requesters_scratch: FxHashSet<Entity>,
}

impl<DT: DataType> Default for Storage<DT> {
	fn default() -> Self {
		Self {
			next_stream_id: 0,
			streams: FxHashMap::default(),
			stream_params: FxHashMap::default(),
			free_requester_sets: Vec::new(),
			cancel_scratch: Vec::new(),
			dirty_requesters_scratch: FxHashSet::default(),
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
			let (mut fulfillers, mut fulfiller_params) = storage_params.get::<StorageRequesterSystemParams<DT>>();
			let fulfiller = fulfillers.iter()
				.filter_map(|(entity, fulfiller)| Some((fulfiller.cost(&mut fulfiller_params, std::slice::from_ref(request))[0]?, entity)))
				.min_by(|a, b| a.0.total_cmp(&b.0));
			// TODO: a failure path, for now a request nothing can fulfill is a bug
			let Some((_, entity)) = fulfiller else { panic!("No fulfiller of {} can fulfill the request", std::any::type_name::<DT>()); };
			fulfillers.get_mut(entity).expect("It was just found").1
				.request(&mut fulfiller_params, &mut [Some(StreamRequestArgs { stream_id, request: request.clone() })]);
			out.push(stream_id);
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
		for &CancelArgs { params, latest, oldest } in cancels {
			let Self { streams: all_streams, stream_params, free_requester_sets, cancel_scratch, .. } = self;
			let Some(streams) = all_streams.get_mut(params) else { continue; };
			cancel_scratch.clear();
			let mut cancelled = std::mem::take(cancel_scratch);
			streams.retain(|stream_id, (allowed_tick, requesters, _)| {
				if !in_cancel_range(*allowed_tick, latest, oldest) || !requesters.remove(&requester) || !requesters.is_empty() { return true; }
				stream_params.remove(stream_id);
				free_requester_sets.push(std::mem::take(requesters));
				cancelled.push(*allowed_tick);
				false
			});
			if cancelled.is_empty() {
				if streams.is_empty() { all_streams.remove(params); }
				*cancel_scratch = cancelled;
				continue;
			}
			// Only what no other stream still holds, the fulfillers are not told which stream it was
			let (mut fulfillers, mut fulfiller_params) = storage_params.get::<StorageRequesterSystemParams<DT>>();
			if streams.is_empty() {
				all_streams.remove(params);
				for_each_unheld_range(std::iter::empty(), latest, oldest, |latest, oldest| {
					for (_, mut fulfiller) in &mut fulfillers {
						fulfiller.cancel(&mut fulfiller_params, &[CancelArgs { params, latest, oldest }]);
					}
				});
			} else {
				let held = streams.values().map(|(allowed_tick, _, _)| *allowed_tick);
				for_each_unheld_range(held, latest, oldest, |latest, oldest| {
					if !cancelled.iter().any(|&allowed_tick| in_cancel_range(allowed_tick, latest, oldest)) { return; }
					for (_, mut fulfiller) in &mut fulfillers {
						fulfiller.cancel(&mut fulfiller_params, &[CancelArgs { params, latest, oldest }]);
					}
				});
			}
			cancelled.clear();
			*cancel_scratch = cancelled;
		}
	}
}

impl<DT: DataType> StorageFulfillerAPI<DT> for Storage<DT> {
	fn push(&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		pushes: &mut [Option<StoragePushArgs<DT>>],
	) {
		let _zone = span!("streaming::Storage::push");
		for push in pushes {
			let Some(StoragePushArgs { stream_id, dirty_state, data }) = push.take() else { continue; };
			let Some(params) = self.stream_params.get(&stream_id) else { continue; };
			let Some((_, requesters, passed)) = self.streams.get_mut(params).and_then(|streams| streams.get_mut(&stream_id)) else { continue; };
			*passed = true;
			let (mut requester_apis, mut requester_params) = storage_params.get::<StorageFulfillerSystemParams<DT>>();
			for &requester in requesters.iter() {
				let Ok(mut requester) = requester_apis.get_mut(requester) else { continue; };
				requester.push(&mut requester_params, &mut [Some(PushArgs { stream_id, params, dirty_state, data: data.clone() })]);
			}
		}
	}

	fn finish(&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		stream_ids: &[StreamId],
	) {
		let _zone = span!("streaming::Storage::finish");
		for &stream_id in stream_ids {
			let Some(params) = self.stream_params.get(&stream_id) else { continue; };
			let Some((_, requesters, passed)) = self.streams.get_mut(params).and_then(|streams| streams.get_mut(&stream_id)) else { continue; };
			*passed = true;
			let (mut requester_apis, mut requester_params) = storage_params.get::<StorageFulfillerSystemParams<DT>>();
			for &requester in requesters.iter() {
				let Ok(mut requester) = requester_apis.get_mut(requester) else { continue; };
				requester.finish(&mut requester_params, &[FinishArgs { stream_id, params }]);
			}
		}
	}

	fn dirty_data(&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		dirtied: &[DirtyDataArgs<'_, DT>],
	) {
		let _zone = span!("streaming::Storage::dirty_data");
		for &DirtyDataArgs { params, last_clean_tick, diff } in dirtied {
			let Some(streams) = self.streams.get(params) else { continue; };
			// Only the requesters that got something, once
			self.dirty_requesters_scratch.clear();
			let mut requesters = std::mem::take(&mut self.dirty_requesters_scratch);
			requesters.extend(streams.values().filter(|(_, _, passed)| *passed).flat_map(|(_, requesters, _)| requesters.iter().copied()));
			let (mut requester_apis, mut requester_params) = storage_params.get::<StorageFulfillerSystemParams<DT>>();
			for requester in requesters.drain() {
				let Ok(mut requester) = requester_apis.get_mut(requester) else { continue; };
				requester.dirty_data(&mut requester_params, &[DirtyDataArgs { params, last_clean_tick, diff }]);
			}
			self.dirty_requesters_scratch = requesters;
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
