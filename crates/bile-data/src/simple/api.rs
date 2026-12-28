// #![warn(missing_docs)]

use bevy::prelude::*;
use smallvec::SmallVec;

use crate::{DataType, DirtyState, ParamId, StateTick, setup::DirtiedTick};

// ============================ Requester ============================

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
	/// Range of dirty states that should be canceled.
	pub range: crate::cancel_range::CancelRange,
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
		requester: Entity,
		requests: &[StorageRequestArgs<'_, DT>],
	) -> SmallVec<[(ParamId, Option<(DT::Data, DirtyState)>); 1]>;

	/// Cancels requested data over a range of dirty states.
	///
	/// `requester` is the entity that made the requests.
	fn cancel(
		&mut self,
		requester: Entity,
		cancels: &[CancelArgs],
	);
}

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
	/// The tick when this change happned.
	pub dirtied_tick: DirtiedTick,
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
	pub oldest: Option<DirtiedTick>,
}

impl FailArgs {
	/// Checks if a request for data with this dirty state fails.
	pub fn fails(&self, dirty_state: DirtyState) -> bool {
		self.oldest.is_none_or(|tick| dirty_state > DirtyState::Dirty(tick))
	}

	/// What fails for one requester, after a fulfiller failed with these args. The requester has the `waiting` requests, and no
	/// other fulfiller can fulfill the `unfulfilled` ones. The oldest `unfulfilled` request of the requester fails, and every
	/// newer request, even if it still has a fulfiller. The older requests do not fail. `None` if nothing fails.
	pub fn for_requester(self, waiting: &[DirtyState], unfulfilled: &[DirtyState]) -> Option<Self> {
		let oldest_unfulfilled = waiting.iter().filter(|dirty_state| unfulfilled.contains(dirty_state)).min()?;
		let oldest = match waiting.iter().filter(|dirty_state| *dirty_state < oldest_unfulfilled).max() {
			Some(&DirtyState::Dirty(tick)) => self.oldest.max(Some(tick)),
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
		passed: &[PassDataArgs<'_, DT>],
	);
	fn dirty_data(
		&mut self,
		dirtied: &[DirtyDataArgs<'_, DT>],
	);
	/// Requests of this requester can not be fulfilled. The waiting requests that [fail](FailArgs::fails) are already canceled.
	/// Data that was already passed is not canceled, the requester can go on using it.
	///
	/// The requester can request the data again later, or do without it. If it is also a fulfiller, then it has to fail the
	/// requests that it can not answer without the data.
	fn fail(
		&mut self,
		fails: &[FailArgs],
	);
}

// ============================ Fulfiller ============================

pub struct StoragePassDataArgs<DT: DataType> {
	pub param_id: ParamId,
	pub dirty_state: DirtyState,
	pub data: DT::Data,
}

#[bevy_trait_query::queryable]
pub trait StorageFulfillerAPI<DT: DataType> {
	fn pass_data(
		&mut self,
		fulfiller: Entity,
		passes: &mut Vec<StoragePassDataArgs<DT>>,
	);
	fn dirty_data(
		&mut self,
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
		storage_params: Res<'static, StateTick>,
		fulfiller: Entity,
		fails: &[FailArgs],
	);
}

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
		requests: &[CostArgs<'_, DT>],
	) -> SmallVec<[Option<f32>; 4]>; // None if the node can not fulfill the request
	fn request(
		&mut self,
		requests: &mut Vec<RequestArgs<DT>>,
	);
	fn cancel(
		&mut self,
		cancels: &[CancelArgs],
	);
}
