// #![warn(missing_docs)]

use std::marker::PhantomData;

use bevy::{ecs::{resource::IsResource, system::SystemParam}, prelude::*};
use bevy_trait_query::One;
use smallvec::SmallVec;
use tracy_client::span;

use crate::{DataType, DirtyState, ParamId, StateTick, dyn_system_params::DynSystemParams};

// ============================ Requester ============================

/// The tag struct used to define [`DynStorageRequesterParams`]
pub struct StorageRequesterParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> Default for StorageRequesterParams<DT> {
	fn default() -> Self { Self(Default::default()) }
}

/// The [`DynSystemParams`] that the [`StorageRequesterAPI`] impl needs.
pub type DynStorageRequesterParams<'w, 's, DT: DataType> = DynSystemParams<'w, 's, StorageRequesterParams<DT>>;

/// The args passed to [`StorageRequesterAPI`] to make requests for data.
pub struct StorageRequestArgs<'a, DT: DataType> {
	/// Identifies which data is wanted.
	pub params: &'a DT::Params,
	/// Oldest allowed dirty state that would satisfy the request.
	pub allowed_tick: DirtyState,
}

/// The args passed to [`StorageRequesterAPI`] to cancel requests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CancelArgs {
	/// Id of the Requested Params that should be canceled
	pub param_id: ParamId,
	/// What is the lastest request dirty state that should be cancelled.
	pub latest: DirtyState,
	/// The oldest unclean tick that should be canceled, so [`DirtyState::Dirty`]`{ tick: oldest }` is kept. None if everything up to latest.
	pub oldest: Option<u64>,
}

/// API that requests uses to talk to the storage.
///
/// Storage [`bevy::ecs::Component'] impl this to allow reciving requests throught the simple API.
#[bevy_trait_query::queryable]
pub trait StorageRequesterAPI<DT: DataType> {
	/// Requests data from the storage.
	///
	/// `requester` is a entity that implements [`RequesterAPI`].
	///
	/// `requests` is a slice of requests that are being made is bulk.
	fn request(
		&mut self,
		storage_params: &mut DynSystemParams<StorageRequesterParams<DT>>,
		requester: Entity,
		requests: &[StorageRequestArgs<'_, DT>],
	) -> SmallVec<[(ParamId, Option<(DT::Data, DirtyState)>); 1]>;

	/// Cancels requested data over a range of dirty states.
	///
	/// `requester` is the entity that made the requests.
	fn cancel(
		&mut self,
		storage_params: &mut DynSystemParams<StorageRequesterParams<DT>>,
		requester: Entity,
		cancels: &[CancelArgs],
	);
}


/// This wraps [`StorageRequesterAPI`] [`request`](StorageRequesterAPI::request)/[`cancel`](StorageRequesterAPI::cancel) without the [`DynStorageRequesterParams`] argument.
///
/// Still takes [`DynStorageRequesterParams`] as a param internally.
#[derive(SystemParam)]
pub struct Requester<'w, 's, DT: DataType> {
	storage: Single<'w, 's, One<&'static mut dyn StorageRequesterAPI<DT>>, With<IsResource>>,
	storage_params: DynStorageRequesterParams<'w, 's, DT>,
}

impl<DT: DataType> Requester<'_, '_, DT> {
	/// Calls [`StorageRequesterAPI::request`] without needing the storage_params
	pub fn request(&mut self, requester_node: Entity, requests: &[StorageRequestArgs<'_, DT>]) -> SmallVec<[(ParamId, Option<(DT::Data, DirtyState)>); 1]> {
		let _zone = span!("simple::Requester::request");
		self.storage.request(&mut self.storage_params, requester_node, requests)
	}
	/// Calls [`StorageRequesterAPI::cancel`] without needing the storage_params
	pub fn cancel(&mut self, requester_node: Entity, cancels: &[CancelArgs]) {
		let _zone = span!("simple::Requester::cancel");
		self.storage.cancel(&mut self.storage_params, requester_node, cancels);
	}
}

/// The tag struct used to define [`DynRequesterParams`]
pub struct RequesterParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> Default for RequesterParams<DT> {
	fn default() -> Self { Self(Default::default()) }
}

/// The [`DynSystemParams`] that the [`RequesterAPI`] impl needs.
pub type DynRequesterParams<'w, 's, DT: DataType> = DynSystemParams<'w, 's, RequesterParams<DT>>;

/// The args passed to [`RequesterAPI`] to pass data.
pub struct PassDataArgs<'a, DT: DataType> {
	/// Id of the Params for the data
	pub param_id: ParamId,
	/// The dirty state of the data
	pub dirty_state: DirtyState,
	/// The data
	pub data: &'a DT::Data,
}

/// The args passed to [`DirtyDataArgs`] to dirty data.
pub struct DirtyDataArgs<'a, DT: DataType> {
	/// Id of the Params for the data.
	pub param_id: ParamId,
	/// The tick in which the data was dirtied (Set [`DirtyState::Dirty`]`{ tick: dirtied_tick }`). Data that was already dirty keeps the older tick.
	pub dirtied_tick: u64,
	/// An optinal diff that represents the changes that happened to the data.
	pub diff: Option<&'a DT::Diff>,
}

/// The args passed to [`StorageFulfillerAPI`] and [`RequesterAPI`] when data can no longer be provided.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FailArgs {
	/// Id of the Params for the data.
	pub param_id: ParamId,
	/// The oldest tick that clean data can not be provided for, so data that is [`DirtyState::Dirty`]`{ tick: oldest }` still
	/// can. None if no data can be provided.
	pub oldest: Option<u64>,
}

impl FailArgs {
	/// Checks if a request for data with this dirty state fails.
	pub fn fails(&self, dirty_state: DirtyState) -> bool {
		self.oldest.is_none_or(|tick| dirty_state > DirtyState::Dirty { tick })
	}

	/// What fails for one requester, after a fulfiller failed with these args. The requester has the `waiting` requests, and no
	/// other fulfiller can fulfill the `unfulfilled` ones. The oldest `unfulfilled` request of the requester fails, and every
	/// newer request, even if it still has a fulfiller. The older requests do not fail. `None` if nothing fails.
	pub fn for_requester(self, waiting: &[DirtyState], unfulfilled: &[DirtyState]) -> Option<Self> {
		let oldest_unfulfilled = waiting.iter().filter(|dirty_state| unfulfilled.contains(dirty_state)).min()?;
		let oldest = match waiting.iter().filter(|dirty_state| *dirty_state < oldest_unfulfilled).max() {
			Some(&DirtyState::Dirty { tick }) => self.oldest.max(Some(tick)),
			_ => self.oldest,
		};
		Some(Self { oldest, ..self })
	}
}

/// API that the storage uses to talk to requesters.
#[bevy_trait_query::queryable]
pub trait RequesterAPI<DT: DataType> {
	fn pass_data(
		&mut self,
		requester_params: &mut DynRequesterParams<DT>,
		passed: &[PassDataArgs<'_, DT>],
	);
	fn dirty_data(
		&mut self,
		requester_params: &mut DynRequesterParams<DT>,
		dirtied: &[DirtyDataArgs<'_, DT>],
	);
	/// Requests of this requester can not be fulfilled. The waiting requests that [fail](FailArgs::fails) are already canceled.
	/// Data that was already passed is not canceled, the requester can go on using it.
	///
	/// The requester can request the data again later, or do without it. If it is also a fulfiller, then it has to fail the
	/// requests that it can not answer without the data.
	fn fail(
		&mut self,
		requester_params: &mut DynRequesterParams<DT>,
		fails: &[FailArgs],
	);
}

/// [`RequesterAPI`] for nodes that do not need [`DynRequesterParams`].
pub trait SimpleRequesterAPI<DT: DataType>: 'static {
	fn pass_data(&mut self, passed: &[PassDataArgs<'_, DT>]);
	fn dirty_data(&mut self, dirtied: &[DirtyDataArgs<'_, DT>]);
	fn fail(&mut self, fails: &[FailArgs]);
}

impl<DT: DataType, T: SimpleRequesterAPI<DT>> RequesterAPI<DT> for T {
	fn pass_data(&mut self, _requester_params: &mut DynRequesterParams<DT>, passed: &[PassDataArgs<'_, DT>]) {
		SimpleRequesterAPI::pass_data(self, passed);
	}
	fn dirty_data(&mut self, _requester_params: &mut DynRequesterParams<DT>, dirtied: &[DirtyDataArgs<'_, DT>]) {
		SimpleRequesterAPI::dirty_data(self, dirtied);
	}
	fn fail(&mut self, _requester_params: &mut DynRequesterParams<DT>, fails: &[FailArgs]) {
		SimpleRequesterAPI::fail(self, fails);
	}
}

// ============================ Fulfiller ============================

/// The tag struct used to define [`DynStorageFulfillerParams`]
pub struct StorageFulfillerParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> Default for StorageFulfillerParams<DT> {
	fn default() -> Self { Self(Default::default()) }
}

/// The [`DynSystemParams`] that the [`StorageFulfillerAPI`] impl needs.
pub type DynStorageFulfillerParams<'w, 's, DT: DataType> = DynSystemParams<'w, 's, StorageFulfillerParams<DT>>;

/// The params that the [`StorageFulfillerAPI::fail`] impl needs, to request from other fulfillers and to tell the requesters.
pub type StorageFailParams<'w, 's, DT: DataType> = ParamSet<'w, 's, (
	DynStorageRequesterParams<'static, 'static, DT>,
	DynStorageFulfillerParams<'static, 'static, DT>,
	Res<'static, StateTick>,
)>;

pub struct StoragePassDataArgs<DT: DataType> {
	pub param_id: ParamId,
	pub dirty_state: DirtyState,
	pub data: DT::Data,
}

#[bevy_trait_query::queryable]
pub trait StorageFulfillerAPI<DT: DataType> {
	fn pass_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		fulfiller: Entity,
		passes: &mut Vec<StoragePassDataArgs<DT>>,
	);
	fn dirty_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		dirtied: &[DirtyDataArgs<'_, DT>],
	);
	/// The fulfiller can no longer provide the data. The requests to it that [fail](FailArgs::fails) count as canceled. For its
	/// other requests it must not pass data that is newer than [`DirtyState::Dirty`]`{ tick: oldest }`. It does not dirty
	/// the data anymore. The `fails` contain each param at most once.
	///
	/// This is only about requests that were already made. To decline new ones, return `None` from [`FulfillerAPI::cost`].
	///
	/// The storage requests the data from another fulfiller if a requester still waits for it. The requester only fails if
	/// there is none. If the stored data is from the fulfiller then it is dirtied, so that requesters that need it up to date
	/// request it again.
	fn fail(
		&mut self,
		storage_params: &mut StorageFailParams<DT>,
		fulfiller: Entity,
		fails: &[FailArgs],
	);
}

#[derive(SystemParam)]
pub struct DataPasser<'w, 's, DT: DataType> {
	storage: Single<'w, 's, One<&'static mut dyn StorageFulfillerAPI<DT>>, With<IsResource>>,
	storage_params: DynStorageFulfillerParams<'w, 's, DT>,
}

impl<DT: DataType> DataPasser<'_, '_, DT> {
	pub fn pass_data(&mut self, fulfiller: Entity, passes: &mut Vec<StoragePassDataArgs<DT>>) {
		let _zone = span!("simple::DataPasser::pass_data");
		self.storage.pass_data(&mut self.storage_params, fulfiller, passes);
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
	pub fn mark_dirty(&mut self, dirtied: &[DirtyDataArgs<'_, DT>]) {
		let _zone = span!("simple::DataDirtier::dirty_data");
		self.storage.dirty_data(&mut self.storage_params, dirtied);
	}
}

/// This wraps [`StorageFulfillerAPI::fail`] without the [`StorageFailParams`] argument.
///
/// It accesses the storage and all fulfillers and requesters of the data. A system that also accesses one of these needs a
/// [`ParamSet`].
#[derive(SystemParam)]
pub struct DataFailer<'w, 's, DT: DataType> {
	storage: Single<'w, 's, One<&'static mut dyn StorageFulfillerAPI<DT>>, With<IsResource>>,
	storage_params: StorageFailParams<'w, 's, DT>,
}

impl<DT: DataType> DataFailer<'_, '_, DT> {
	pub fn fail(&mut self, fulfiller: Entity, fails: &[FailArgs]) {
		let _zone = span!("simple::DataFailer::fail");
		let mut fails: SmallVec<[FailArgs; 8]> = fails.into();
		fails.sort_by_key(|args| (args.param_id, args.oldest)); // The first one for a param fails the most, None is before Some
		fails.dedup_by_key(|args| args.param_id);
		self.storage.fail(&mut self.storage_params, fulfiller, &fails);
	}
}

/// The tag struct used to define [`DynFulfillerParams`]
pub struct FulfillerParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> Default for FulfillerParams<DT> {
	fn default() -> Self { Self(Default::default()) }
}

/// The [`DynSystemParams`] that the [`RequestArgs`] impl needs.
pub type DynFulfillerParams<'w, 's, DT: DataType> = DynSystemParams<'w, 's, FulfillerParams<DT>>;

/// The args for a single cost query in [`FulfillerAPI::cost`].
pub struct CostArgs<'a, DT: DataType> {
	pub param_id: crate::ParamId,
	pub params: &'a DT::Params,
	pub allowed_tick: DirtyState,
}

/// The args for a single cost query in [`FulfillerAPI::request`].
pub struct RequestArgs<DT: DataType> {
	pub param_id: ParamId,
	pub params: DT::Params,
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

/// [`FulfillerAPI`] for nodes that do not need [`DynFulfillerParams`].
pub trait SimpleFulfillerAPI<DT: DataType>: 'static {
	fn cost(&self, requests: &[CostArgs<'_, DT>]) -> SmallVec<[Option<f32>; 4]>;
	fn request(&mut self, requests: &mut Vec<RequestArgs<DT>>);
	fn cancel(&mut self, cancels: &[CancelArgs]);
}

impl<DT: DataType, T: SimpleFulfillerAPI<DT>> FulfillerAPI<DT> for T {
	fn cost(&self, _fulfiller_params: &mut DynFulfillerParams<DT>, requests: &[CostArgs<'_, DT>]) -> SmallVec<[Option<f32>; 4]> {
		SimpleFulfillerAPI::cost(self, requests)
	}
	fn request(&mut self, _fulfiller_params: &mut DynFulfillerParams<DT>, requests: &mut Vec<RequestArgs<DT>>) {
		SimpleFulfillerAPI::request(self, requests);
	}
	fn cancel(&mut self, _fulfiller_params: &mut DynFulfillerParams<DT>, cancels: &[CancelArgs]) {
		SimpleFulfillerAPI::cancel(self, cancels);
	}
}
