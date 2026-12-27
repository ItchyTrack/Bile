// #![warn(missing_docs)]

use std::marker::PhantomData;

use bevy::{ecs::{resource::IsResource, system::SystemParam}, prelude::*};
use bevy_trait_query::One;
use smallvec::SmallVec;
use tracy_client::span;

use crate::{ArenaId, DataType, DirtyState, ParamId, StateTick, dyn_system_params::DynSystemParams, setup::DirtiedTick};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct StreamId(pub u64);

impl ArenaId for StreamId {
	#[inline]
	fn from_parts(index: u32, generation: u32) -> Self {
		let gen_bits = generation.max(1) as u64;
		Self((gen_bits << 32) | (index as u64))
	}

	#[inline]
	fn index(self) -> usize {
		(self.0 as u32) as usize
	}

	#[inline]
	fn generation(self) -> u32 {
		(self.0 >> 32) as u32
	}
}

// ============================ Requester ============================

pub struct StorageRequesterParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> Default for StorageRequesterParams<DT> {
	fn default() -> Self { Self(Default::default()) }
}

pub type DynStorageRequesterParams<'w, 's, DT: DataType> = DynSystemParams<'w, 's, StorageRequesterParams<DT>>;

pub struct StorageRequestArgs<'a, DT: DataType> {
	pub params: &'a DT::Params,
	pub allowed_tick: DirtyState,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CancelArgs {
	pub param_id: ParamId,
	pub latest: DirtyState,
	/// The oldest unclean tick that should be canceled, so [`DirtyState::Dirty`]`{ tick: oldest }` is kept. None if everything up to latest.
	pub oldest: Option<DirtiedTick>,
}

#[bevy_trait_query::queryable]
pub trait StorageRequesterAPI<DT: DataType> {
	fn request(
		&mut self,
		storage_params: &mut DynSystemParams<StorageRequesterParams<DT>>,
		requester: Entity,
		requests: &[StorageRequestArgs<'_, DT>],
	) -> SmallVec<[(StreamId, ParamId); 4]>;
	fn cancel(
		&mut self,
		storage_params: &mut DynSystemParams<StorageRequesterParams<DT>>,
		requester: Entity,
		cancels: &[CancelArgs],
	);
}

#[derive(SystemParam)]
pub struct Requester<'w, 's, DT: DataType> {
	storage: Single<'w, 's, One<&'static mut dyn StorageRequesterAPI<DT>>, With<IsResource>>,
	storage_params: DynStorageRequesterParams<'w, 's, DT>,
}

impl<DT: DataType> Requester<'_, '_, DT> {
	pub fn request(&mut self, requester_node: Entity, requests: &[StorageRequestArgs<'_, DT>]) -> SmallVec<[(StreamId, ParamId); 4]> {
		let _zone = span!("streaming::Requester::request");
		self.storage.request(&mut self.storage_params, requester_node, requests)
	}
	pub fn cancel(&mut self, requester_node: Entity, cancels: &[CancelArgs]) {
		let _zone = span!("streaming::Requester::cancel");
		self.storage.cancel(&mut self.storage_params, requester_node, cancels);
	}
}

pub struct RequesterParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> Default for RequesterParams<DT> {
	fn default() -> Self { Self(Default::default()) }
}

pub type DynRequesterParams<'w, 's, DT: DataType> = DynSystemParams<'w, 's, RequesterParams<DT>>;

pub struct PushArgs<DT: DataType> {
	pub stream_id: StreamId,
	pub param_id: ParamId,
	pub dirty_state: DirtyState,
	pub data: DT::Data,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FinishArgs {
	pub stream_id: StreamId,
	pub param_id: ParamId,
}

pub struct DirtyDataArgs<'a, DT: DataType> {
	pub param_id: ParamId,
	pub dirtied_tick: DirtiedTick,
	pub diff: Option<&'a DT::Diff>,
}

#[bevy_trait_query::queryable]
pub trait RequesterAPI<DT: DataType> {
	fn push(&mut self,
		requester_params: &mut DynRequesterParams<DT>,
		pushes: &mut Vec<PushArgs<DT>>,
	);
	fn finish(&mut self,
		requester_params: &mut DynRequesterParams<DT>,
		finishes: &[FinishArgs],
	);
	fn dirty_data(&mut self,
		requester_params: &mut DynRequesterParams<DT>,
		dirtied: &[DirtyDataArgs<'_, DT>],
	);
}

/// [`RequesterAPI`] for nodes that do not need [`DynRequesterParams`].
pub trait SimpleRequesterAPI<DT: DataType>: 'static {
	fn push(&mut self, pushes: &mut Vec<PushArgs<DT>>);
	fn finish(&mut self, finishes: &[FinishArgs]);
	fn dirty_data(&mut self, dirtied: &[DirtyDataArgs<'_, DT>]);
}

impl<DT: DataType, T: SimpleRequesterAPI<DT>> RequesterAPI<DT> for T {
	fn push(&mut self, _requester_params: &mut DynRequesterParams<DT>, pushes: &mut Vec<PushArgs<DT>>) {
		SimpleRequesterAPI::push(self, pushes);
	}
	fn finish(&mut self, _requester_params: &mut DynRequesterParams<DT>, finishes: &[FinishArgs]) {
		SimpleRequesterAPI::finish(self, finishes);
	}
	fn dirty_data(&mut self, _requester_params: &mut DynRequesterParams<DT>, dirtied: &[DirtyDataArgs<'_, DT>]) {
		SimpleRequesterAPI::dirty_data(self, dirtied);
	}
}

// ============================ Fulfiller ============================

pub struct StorageFulfillerParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> Default for StorageFulfillerParams<DT> {
	fn default() -> Self { Self(Default::default()) }
}

pub type DynStorageFulfillerParams<'w, 's, DT: DataType> = DynSystemParams<'w, 's, StorageFulfillerParams<DT>>;

pub struct StoragePushArgs<DT: DataType> {
	pub stream_id: StreamId,
	pub dirty_state: DirtyState,
	pub data: DT::Data,
}

#[bevy_trait_query::queryable]
pub trait StorageFulfillerAPI<DT: DataType> {
	fn push(&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		pushes: &mut Vec<StoragePushArgs<DT>>,
	);
	fn finish(&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		stream_ids: &[StreamId],
	);
	fn dirty_data(&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		dirtied: &[DirtyDataArgs<'_, DT>],
	);
}

#[derive(SystemParam)]
pub struct DataPasser<'w, 's, DT: DataType> {
	storage: Single<'w, 's, One<&'static mut dyn StorageFulfillerAPI<DT>>, With<IsResource>>,
	storage_params: DynStorageFulfillerParams<'w, 's, DT>,
}

impl<DT: DataType> DataPasser<'_, '_, DT> {
	pub fn push(&mut self, pushes: &mut Vec<StoragePushArgs<DT>>) {
		let _zone = span!("streaming::DataPasser::push");
		self.storage.push(&mut self.storage_params, pushes);
	}
	pub fn finish(&mut self, stream_ids: &[StreamId]) {
		let _zone = span!("streaming::DataPasser::finish");
		self.storage.finish(&mut self.storage_params, stream_ids);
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
	pub fn dirtied_tick(&self) -> DirtiedTick {
		self.bile_state_tick.dirtied_tick()
	}
	pub fn mark_dirty(&mut self, dirtied: &[DirtyDataArgs<'_, DT>]) {
		let _zone = span!("streaming::DataDirtier::mark_dirty");
		self.storage.dirty_data(&mut self.storage_params, dirtied);
	}
}

pub struct FulfillerParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> Default for FulfillerParams<DT> {
	fn default() -> Self { Self(Default::default()) }
}

pub type DynFulfillerParams<'w, 's, DT: DataType> = DynSystemParams<'w, 's, FulfillerParams<DT>>;

pub struct RequestArgs<DT: DataType> {
	pub stream_id: StreamId,
	pub param_id: ParamId,
	pub params: DT::Params,
	pub allowed_tick: DirtyState,
}

pub struct CostArgs<'a, DT: DataType> {
	pub param_id: crate::ParamId,
	pub params: &'a DT::Params,
	pub allowed_tick: DirtyState,
}

#[bevy_trait_query::queryable]
pub trait FulfillerAPI<DT: DataType> {
	fn cost(
		&self,
		fulfiller_params: &mut DynFulfillerParams<DT>,
		requests: &[CostArgs<'_, DT>],
	) -> SmallVec<[Option<f32>; 4]>; // None if the node can not fulfill the request
	fn request(
		&mut self,
		fulfiller_params: &mut DynFulfillerParams<DT>,
		requests: &mut Vec<RequestArgs<DT>>,
	);
	fn cancel(
		&mut self,
		fulfiller_params: &mut DynFulfillerParams<DT>,
		cancels: &[CancelArgs],
	);
}
