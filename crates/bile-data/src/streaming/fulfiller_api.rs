//! Streaming columns for fulfillers.
use crate::{ArenaId, BileNotifier, DataType, DirtyNotifier, DirtyState, ParamId, PreBileTickSchedule, PrePropagateDirtySchedule, RequestSchedule, bile_column, bile_resource_column, cancel_range::CancelRange, setup::DirtiedTick, streaming::DataSet};
use bevy::prelude::*;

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

bile_resource_column!(CostRequests<DT>, RequestArgs<DT>);

impl<DT: DataType> CostRequests<DT> {
	pub fn pending(costs: Res<Self>) -> bool { !costs.is_empty() }
}

bile_column!(Costs<DT>, Option<f32>);
bile_column!(Requests<DT>, RequestArgs<DT>);

/// Cancellation sent from storage to a fulfiller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CancelArgs {
	pub param_id: ParamId,
	pub range: CancelRange,
}
bile_column!(Cancels<DT>, CancelArgs);

pub struct PushArgs<DT: DataType> {
	pub stream_id: StreamId,
	pub dirty_state: DirtyState,
	pub data: DT::Data,
}
bile_column!(Pushes<DT>, PushArgs<DT>);

pub fn notify_pushes<DT: DataType>(items: Query<&Pushes<DT>>, mut work: BileNotifier) {
	if items.iter().any(|i| !i.is_empty()) { work.notify(); }
}

bile_column!(Finishes<DT>, StreamId);

pub fn notify_finishes<DT: DataType>(items: Query<&Finishes<DT>>, mut work: BileNotifier) {
	if items.iter().any(|i| !i.is_empty()) { work.notify(); }
}

/// Invalidations always apply to the current state tick.
pub struct DirtyDataArgs<DT: DataType> {
	pub param_id: ParamId,
	pub diff: Option<DT::Diff>,
}
bile_column!(Dirties<DT>, DirtyDataArgs<DT>);

pub fn notify_dirties<DT: DataType>(items: Query<&Dirties<DT>>, mut work: BileNotifier) {
	if items.iter().any(|i| !i.is_empty()) { work.notify(); }
}

pub fn notify_dirties_dirty<DT: DataType>(items: Query<&Dirties<DT>>, mut work: DirtyNotifier) {
	if items.iter().any(|i| !i.is_empty()) { work.notify(); }
}

/// Failure sent from a fulfiller to storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FailArgs {
	pub param_id: ParamId,
	/// The oldest tick that clean data can not be provided for, so streams with `allowed_tick <= Dirty(oldest)`
	/// are unaffected. None if all streams for this parameter failed.
	pub oldest: Option<DirtiedTick>,
}
bile_column!(Failures<DT>, FailArgs);

pub fn notify_failures<DT: DataType>(items: Query<&Failures<DT>>, mut work: BileNotifier) {
	if items.iter().any(|i| !i.is_empty()) { work.notify(); }
}

pub fn notify_failures_dirty<DT: DataType>(items: Query<&Failures<DT>>, mut work: DirtyNotifier) {
	if items.iter().any(|i| !i.is_empty()) { work.notify(); }
}

pub struct FulfillerApiPlugin<DT: DataType>(std::marker::PhantomData<fn() -> DT>);

impl<DT: DataType> Default for FulfillerApiPlugin<DT> {
	fn default() -> Self { Self(std::marker::PhantomData) }
}

impl<DT: DataType> Plugin for FulfillerApiPlugin<DT> {
	fn build(&self, app: &mut App) {
		app.init_resource::<CostRequests<DT>>()
			.configure_sets(RequestSchedule, (DataSet::<DT>::RequestCosts, DataSet::<DT>::ReturnCosts, DataSet::<DT>::RequestData).chain())
			.add_systems(PreBileTickSchedule, (notify_pushes::<DT>, notify_finishes::<DT>, notify_dirties::<DT>, notify_failures::<DT>))
			.add_systems(PrePropagateDirtySchedule, (notify_dirties_dirty::<DT>, notify_failures_dirty::<DT>));
	}
}
