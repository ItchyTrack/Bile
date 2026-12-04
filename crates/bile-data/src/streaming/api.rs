use std::marker::PhantomData;

use bevy::{ecs::{resource::IsResource, system::SystemParam}, prelude::*};
use bevy_trait_query::One;
use tracy_client::span;

use crate::{DataType, DirtyState, Request, StateTick, dyn_system_params::DynSystemParams};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct StreamId(pub u64);

// ============================ Requester ============================

pub struct StorageRequesterParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> Default for StorageRequesterParams<DT> {
	fn default() -> Self { Self(Default::default()) }
}

pub type DynStorageRequesterParams<'w, 's, DT: DataType> = DynSystemParams<'w, 's, StorageRequesterParams<DT>>;

#[bevy_trait_query::queryable]
pub trait StorageRequesterAPI<DT: DataType> {
	fn request(
		&mut self,
		storage_params: &mut DynSystemParams<StorageRequesterParams<DT>>,
		requester: Entity,
		request: Request<DT>,
	) -> StreamId;
	fn cancel(
		&mut self,
		storage_params: &mut DynSystemParams<StorageRequesterParams<DT>>,
		requester: Entity,
		params: &DT::Params,
		latest: DirtyState,
		oldest: Option<u64>, // None if everything before latest
	);
}

#[derive(SystemParam)]
pub struct Requester<'w, 's, DT: DataType> {
	storage: Single<'w, 's, One<&'static mut dyn StorageRequesterAPI<DT>>, With<IsResource>>,
	storage_params: DynStorageRequesterParams<'w, 's, DT>,
}

impl<DT: DataType> Requester<'_, '_, DT> {
	pub fn request(&mut self, request: Request<DT>, requester_node: Entity) -> StreamId {
		let _zone = span!("streaming::Requester::request");
		self.storage.request(&mut self.storage_params, requester_node, request)
	}
	pub fn cancel(&mut self, params: &DT::Params, latest: DirtyState, oldest: Option<u64>, requester_node: Entity) {
		let _zone = span!("streaming::Requester::cancel");
		self.storage.cancel(&mut self.storage_params, requester_node, params, latest, oldest);
	}
}

pub struct RequesterParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> Default for RequesterParams<DT> {
	fn default() -> Self { Self(Default::default()) }
}

pub type DynRequesterParams<'w, 's, DT: DataType> = DynSystemParams<'w, 's, RequesterParams<DT>>;

#[bevy_trait_query::queryable]
pub trait RequesterAPI<DT: DataType> {
	fn push(&mut self,
		requester_params: &mut DynRequesterParams<DT>,
		stream_id: StreamId,
		params: &DT::Params,
		dirty_state: DirtyState,
		data: DT::Data,
	);
	fn finish(&mut self,
		requester_params: &mut DynRequesterParams<DT>,
		stream_id: StreamId,
		params: &DT::Params,
	);
	fn dirty_data(&mut self,
		requester_params: &mut DynRequesterParams<DT>,
		params: &DT::Params,
		last_clean_tick: u64,
		diff: Option<&DT::Diff>,
	);
}

/// [`RequesterAPI`] for nodes that do not need [`DynRequesterParams`].
pub trait SimpleRequesterAPI<DT: DataType>: 'static {
	fn push(&mut self, stream_id: StreamId, params: &DT::Params, dirty_state: DirtyState, data: DT::Data);
	fn finish(&mut self, stream_id: StreamId, params: &DT::Params);
	fn dirty_data(&mut self, params: &DT::Params, last_clean_tick: u64, diff: Option<&DT::Diff>);
}

impl<DT: DataType, T: SimpleRequesterAPI<DT>> RequesterAPI<DT> for T {
	fn push(&mut self, _requester_params: &mut DynRequesterParams<DT>, stream_id: StreamId, params: &DT::Params, dirty_state: DirtyState, data: DT::Data) {
		SimpleRequesterAPI::push(self, stream_id, params, dirty_state, data);
	}
	fn finish(&mut self, _requester_params: &mut DynRequesterParams<DT>, stream_id: StreamId, params: &DT::Params) {
		SimpleRequesterAPI::finish(self, stream_id, params);
	}
	fn dirty_data(&mut self, _requester_params: &mut DynRequesterParams<DT>, params: &DT::Params, last_clean_tick: u64, diff: Option<&DT::Diff>) {
		SimpleRequesterAPI::dirty_data(self, params, last_clean_tick, diff);
	}
}

// ============================ Fulfiller ============================

pub struct StorageFulfillerParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> Default for StorageFulfillerParams<DT> {
	fn default() -> Self { Self(Default::default()) }
}

pub type DynStorageFulfillerParams<'w, 's, DT: DataType> = DynSystemParams<'w, 's, StorageFulfillerParams<DT>>;

#[bevy_trait_query::queryable]
pub trait StorageFulfillerAPI<DT: DataType> {
	fn push(&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		stream_id: StreamId,
		dirty_state: DirtyState,
		data: DT::Data,
	);
	fn finish(&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		stream_id: StreamId,
	);
	fn dirty_data(&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		params: &DT::Params,
		last_clean_tick: u64,
		diff: Option<&DT::Diff>,
	);
}

#[derive(SystemParam)]
pub struct DataPasser<'w, 's, DT: DataType> {
	storage: Single<'w, 's, One<&'static mut dyn StorageFulfillerAPI<DT>>, With<IsResource>>,
	storage_params: DynStorageFulfillerParams<'w, 's, DT>,
}

impl<DT: DataType> DataPasser<'_, '_, DT> {
	pub fn push(&mut self, stream_id: StreamId, dirty_state: DirtyState, data: DT::Data) {
		let _zone = span!("streaming::DataPasser::push");
		self.storage.push(&mut self.storage_params, stream_id, dirty_state, data);
	}
	pub fn finish(&mut self, stream_id: StreamId) {
		let _zone = span!("streaming::DataPasser::finish");
		self.storage.finish(&mut self.storage_params, stream_id);
	}
}

#[derive(SystemParam)]
pub struct DataDirtier<'w, 's, DT: DataType> {
	bile_state_tick: Res<'w, StateTick>,
	storage: Single<'w, 's, One<&'static mut dyn StorageFulfillerAPI<DT>>, With<IsResource>>,
	storage_params: DynStorageFulfillerParams<'w, 's, DT>,
}

impl<DT: DataType> DataDirtier<'_, '_, DT> {
	// The tick a leaf source dirties with, a node that passes on a dirty uses the tick it got
	pub fn current_tick(&self) -> u64 {
		self.bile_state_tick.current_tick()
	}
	pub fn mark_dirty(&mut self, params: &DT::Params, last_clean_tick: u64, diff: Option<&DT::Diff>) {
		let _zone = span!("streaming::DataDirtier::mark_dirty");
		self.storage.dirty_data(&mut self.storage_params, params, last_clean_tick, diff);
	}
}

pub struct FulfillerParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> Default for FulfillerParams<DT> {
	fn default() -> Self { Self(Default::default()) }
}

pub type DynFulfillerParams<'w, 's, DT: DataType> = DynSystemParams<'w, 's, FulfillerParams<DT>>;

#[bevy_trait_query::queryable]
pub trait FulfillerAPI<DT: DataType> {
	fn cost(
		&self,
		fulfiller_params: &mut DynFulfillerParams<DT>,
		request: &Request<DT>,
	) -> Option<f32>; // None if the node can not fulfill the request
	fn request(
		&mut self,
		fulfiller_params: &mut DynFulfillerParams<DT>,
		stream_id: StreamId,
		request: Request<DT>,
	);
	fn cancel(
		&mut self,
		fulfiller_params: &mut DynFulfillerParams<DT>,
		params: &DT::Params,
		latest: DirtyState,
		oldest: Option<u64>, // None if everything before latest
	);
}
