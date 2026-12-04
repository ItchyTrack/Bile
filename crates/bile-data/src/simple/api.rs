use std::marker::PhantomData;

use bevy::{ecs::{resource::IsResource, system::SystemParam}, prelude::*};
use bevy_trait_query::One;
use tracy_client::span;

use crate::{DataType, DirtyState, Request, StateTick, dyn_system_params::DynSystemParams};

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
		request: &Request<DT>,
	) -> Option<(DT::Data, DirtyState)>;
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
	pub fn request(&mut self, requester_node: Entity, request: &Request<DT>) -> Option<(DT::Data, DirtyState)> {
		let _zone = span!("simple::Requester::request");
		self.storage.request(&mut self.storage_params, requester_node, request)
	}
	pub fn cancel(&mut self, requester_node: Entity, params: &DT::Params, latest: DirtyState, oldest: Option<u64>) {
		let _zone = span!("simple::Requester::cancel");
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
	fn pass_data(
		&mut self,
		requester_params: &mut DynRequesterParams<DT>,
		params: &DT::Params,
		dirty_state: DirtyState,
		data: &DT::Data,
	);
	fn dirty_data(
		&mut self,
		requester_params: &mut DynRequesterParams<DT>,
		params: &DT::Params,
		last_clean_tick: u64,
		diff: Option<&DT::Diff>,
	);
}

/// [`RequesterAPI`] for nodes that do not need [`DynRequesterParams`].
pub trait SimpleRequesterAPI<DT: DataType>: 'static {
	fn pass_data(&mut self, params: &DT::Params, dirty_state: DirtyState, data: &DT::Data);
	fn dirty_data(&mut self, params: &DT::Params, last_clean_tick: u64, diff: Option<&DT::Diff>);
}

impl<DT: DataType, T: SimpleRequesterAPI<DT>> RequesterAPI<DT> for T {
	fn pass_data(&mut self, _requester_params: &mut DynRequesterParams<DT>, params: &DT::Params, dirty_state: DirtyState, data: &DT::Data) {
		SimpleRequesterAPI::pass_data(self, params, dirty_state, data);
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
	fn pass_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		fulfiller: Entity,
		params: &DT::Params,
		dirty_state: DirtyState,
		data: DT::Data,
	);
	fn dirty_data(
		&mut self,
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
	pub fn pass_data(&mut self, source_entity: Entity, params: &DT::Params, dirty_state: DirtyState, data: DT::Data) {
		let _zone = span!("simple::DataPasser::pass_data");
		self.storage.pass_data(&mut self.storage_params, source_entity, params, dirty_state, data);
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
		let _zone = span!("simple::DataDirtier::dirty_data");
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

/// [`FulfillerAPI`] for nodes that do not need [`DynFulfillerParams`].
pub trait SimpleFulfillerAPI<DT: DataType>: 'static {
	fn cost(&self, request: &Request<DT>) -> Option<f32>;
	fn request(&mut self, request: Request<DT>);
	fn cancel(&mut self, params: &DT::Params, latest: DirtyState, oldest: Option<u64>);
}

impl<DT: DataType, T: SimpleFulfillerAPI<DT>> FulfillerAPI<DT> for T {
	fn cost(&self, _fulfiller_params: &mut DynFulfillerParams<DT>, request: &Request<DT>) -> Option<f32> {
		SimpleFulfillerAPI::cost(self, request)
	}
	fn request(&mut self, _fulfiller_params: &mut DynFulfillerParams<DT>, request: Request<DT>) {
		SimpleFulfillerAPI::request(self, request);
	}
	fn cancel(&mut self, _fulfiller_params: &mut DynFulfillerParams<DT>, params: &DT::Params, latest: DirtyState, oldest: Option<u64>) {
		SimpleFulfillerAPI::cancel(self, params, latest, oldest);
	}
}
