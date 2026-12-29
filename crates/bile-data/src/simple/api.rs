//! Each requester owns its request, cancel, and reply columns using requester-local [`RequesterParamId`]s.
//! Storage remaps them per requester entity to its own [`ParamId`].
//! Each fulfiller writes one cost per shared cost request, then drains the work selected for it by storage.
use crate::{ArenaId, DataType, DirtyState, ParamId, cancel_range::CancelRange, setup::DirtiedTick};
use bevy::prelude::*;

/// Requester-local parameter ID, remapped per requester entity inside storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RequesterParamId(pub ParamId);

impl ArenaId for RequesterParamId {
	#[inline]
	fn from_parts(index: u32, generation: u32) -> Self { Self(ParamId::from_parts(index, generation)) }
	#[inline]
	fn index(self) -> usize { self.0.index() }
	#[inline]
	fn generation(self) -> u32 { self.0.generation() }
}

/// Request sent from a requester to storage.
pub struct StorageRequestArgs<DT: DataType> {
	pub param_id: RequesterParamId,
	pub params: DT::Params,
	pub allowed_tick: DirtyState,
}

/// Cancellation sent from a requester to storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequesterCancelArgs {
	pub param_id: RequesterParamId,
	pub range: CancelRange,
}

/// Invalidation sent from storage to a requester. Always applies to the current state tick.
pub struct RequesterDirtyDataArgs<DT: DataType> {
	pub param_id: RequesterParamId,
	pub diff: Option<DT::Diff>,
}

/// Data delivered from storage to a requester.
pub struct PassDataArgs<DT: DataType> {
	pub param_id: RequesterParamId,
	pub dirty_state: DirtyState,
	pub data: DT::Data,
}

/// Failure delivered from storage to a requester.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequesterFailArgs {
	pub param_id: RequesterParamId,
	/// The oldest tick that clean data can not be provided for, so data that is [`DirtyState::Dirty`]`{ tick: oldest }` still
	/// can. None if no data can be provided.
	pub oldest: Option<DirtiedTick>,
}

/// Cancellation sent from storage to a fulfiller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CancelArgs {
	pub param_id: ParamId,
	pub range: CancelRange,
}

/// Invalidations always apply to the current state tick.
pub struct DirtyDataArgs<DT: DataType> {
	pub param_id: ParamId,
	pub diff: Option<DT::Diff>,
}

pub struct CostArgs<DT: DataType> {
	pub param_id: ParamId,
	pub params: DT::Params,
	pub allowed_tick: DirtyState,
}

/// Data delivered from a fulfiller to storage.
pub struct StoragePassDataArgs<DT: DataType> {
	pub param_id: ParamId,
	pub dirty_state: DirtyState,
	pub data: DT::Data,
}

pub type RequestArgs<DT> = CostArgs<DT>;

column!(Requests<DT>, pub requests: StorageRequestArgs<DT>);
column!(Cancels<DT>, pub cancels: RequesterCancelArgs);
column!(Dirtied<DT>, pub dirtied: RequesterDirtyDataArgs<DT>);
column!(Passed<DT>, pub passed: PassDataArgs<DT>);
column!(Failed<DT>, pub failed: RequesterFailArgs);

/// Entities whose [`Requests<DT>`] component was despawned or replaced.
#[derive(Resource)]
pub struct Removed<DT: DataType>(pub Vec<Entity>, std::marker::PhantomData<fn() -> DT>);

impl<DT: DataType> Default for Removed<DT> {
	fn default() -> Self { Self(Vec::new(), default()) }
}

pub(super) fn remove<DT: DataType>(event: On<Discard<Requests<DT>>>, mut removed: ResMut<Removed<DT>>) { removed.0.push(event.entity); }

/// Installs the fulfiller columns. Systems query each column directly.
#[derive(Component)]
#[require(FulfillerCosts<DT>, FulfillerRequests<DT>, FulfillerCancels<DT>, Dirties<DT>, Passes<DT>, Failures<DT>)]
pub struct Fulfiller<DT: DataType>(std::marker::PhantomData<fn() -> DT>);

impl<DT: DataType> Default for Fulfiller<DT> {
	fn default() -> Self { Self(default()) }
}

column!(FulfillerCosts<DT>, pub costs: Option<f32>);
column!(FulfillerRequests<DT>, pub requests: RequestArgs<DT>);
column!(FulfillerCancels<DT>, pub cancels: CancelArgs);
column!(Dirties<DT>, pub dirtied: DirtyDataArgs<DT>);
column!(Passes<DT>, pub passes: StoragePassDataArgs<DT>);
column!(Failures<DT>, pub fails: FailArgs);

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
	pub fn fails(&self, dirty_state: DirtyState) -> bool { self.oldest.is_none_or(|tick| dirty_state > DirtyState::Dirty(tick)) }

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
