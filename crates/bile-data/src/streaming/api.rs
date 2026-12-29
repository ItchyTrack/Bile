//! Streaming columns. Each requester owns its request, cancel, and reply columns using requester-local
//! [`RequesterParamId`] and [`RequesterStreamId`]. Storage remaps them per requester entity to shared upstream work.
use crate::{ArenaId, DataType, DirtyState, ParamId, cancel_range::CancelRange, setup::DirtiedTick};
use bevy::prelude::*;

// ============================ Requester ============================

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

/// Requester-local stream ID, echoed back by storage with each push and finish.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RequesterStreamId(pub StreamId);

impl ArenaId for RequesterStreamId {
	#[inline]
	fn from_parts(index: u32, generation: u32) -> Self { Self(StreamId::from_parts(index, generation)) }
	#[inline]
	fn index(self) -> usize { self.0.index() }
	#[inline]
	fn generation(self) -> u32 { self.0.generation() }
}

/// Request sent from a requester to storage.
pub struct StorageRequestArgs<DT: DataType> {
	pub stream_id: RequesterStreamId,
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

/// Push delivered from storage to a requester.
pub struct PushArgs<DT: DataType> {
	pub stream_id: RequesterStreamId,
	pub param_id: RequesterParamId,
	pub dirty_state: DirtyState,
	pub data: DT::Data,
}

/// Finish delivered from storage to a requester.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FinishArgs {
	pub stream_id: RequesterStreamId,
	pub param_id: RequesterParamId,
}

/// Failure delivered from storage to a requester.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequesterFailArgs {
	pub param_id: RequesterParamId,
	/// The oldest tick that clean data can not be provided for, so streams with `allowed_tick <= Dirty(oldest)`
	/// are unaffected. None if all streams for this parameter failed.
	pub oldest: Option<DirtiedTick>,
}

column!(Requests<DT>, pub requests: StorageRequestArgs<DT>);
column!(Cancels<DT>, pub cancels: RequesterCancelArgs);
column!(Dirtied<DT>, pub dirtied: RequesterDirtyDataArgs<DT>);
column!(Pushed<DT>, pub pushes: PushArgs<DT>);
column!(Finished<DT>, pub finishes: FinishArgs);
column!(Failed<DT>, pub failed: RequesterFailArgs);

/// Entities whose [`Requests<DT>`] component was despawned or replaced.
#[derive(Resource)]
pub(super) struct Removed<DT: DataType>(pub Vec<Entity>, std::marker::PhantomData<fn() -> DT>);

impl<DT: DataType> Default for Removed<DT> {
	fn default() -> Self { Self(Vec::new(), default()) }
}

pub(super) fn remove<DT: DataType>(event: On<Discard<Requests<DT>>>, mut removed: ResMut<Removed<DT>>) { removed.0.push(event.entity); }

// ============================ Fulfiller ============================

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct StreamId(pub u64);

impl ArenaId for StreamId {
	#[inline]
	fn from_parts(index: u32, generation: u32) -> Self {
		let gen_bits = generation.max(1) as u64;
		Self((gen_bits << 32) | (index as u64))
	}

	#[inline]
	fn index(self) -> usize { (self.0 as u32) as usize }

	#[inline]
	fn generation(self) -> u32 { (self.0 >> 32) as u32 }
}

pub struct RequestArgs<DT: DataType> {
	pub stream_id: StreamId,
	pub param_id: ParamId,
	pub params: DT::Params,
	pub allowed_tick: DirtyState,
}

impl<DT: DataType> Clone for RequestArgs<DT> {
	fn clone(&self) -> Self {
		Self { stream_id: self.stream_id, param_id: self.param_id, params: self.params.clone(), allowed_tick: self.allowed_tick }
	}
}

/// Cancellation sent from storage to a fulfiller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CancelArgs {
	pub param_id: ParamId,
	pub range: CancelRange,
}

pub struct StoragePushArgs<DT: DataType> {
	pub stream_id: StreamId,
	pub dirty_state: DirtyState,
	pub data: DT::Data,
}

/// Invalidations always apply to the current state tick.
pub struct DirtyDataArgs<DT: DataType> {
	pub param_id: ParamId,
	pub diff: Option<DT::Diff>,
}

/// Failure sent from a fulfiller to storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FailArgs {
	pub param_id: ParamId,
	/// The oldest tick that clean data can not be provided for, so streams with `allowed_tick <= Dirty(oldest)`
	/// are unaffected. None if all streams for this parameter failed.
	pub oldest: Option<DirtiedTick>,
}

impl FailArgs {
	/// Checks if a stream for data with this dirty state fails.
	pub fn fails(&self, dirty_state: DirtyState) -> bool { self.oldest.is_none_or(|tick| dirty_state > DirtyState::Dirty(tick)) }
}

column!(FulfillerCosts<DT>, pub costs: Option<f32>);
column!(FulfillerRequests<DT>, pub requests: RequestArgs<DT>);
column!(FulfillerCancels<DT>, pub cancels: CancelArgs);
column!(Pushes<DT>, pub pushes: StoragePushArgs<DT>);
column!(Finishes<DT>, pub finishes: StreamId);
column!(Dirties<DT>, pub dirtied: DirtyDataArgs<DT>);
column!(Failures<DT>, pub fails: FailArgs);
