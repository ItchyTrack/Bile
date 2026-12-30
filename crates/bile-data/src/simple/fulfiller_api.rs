//! Each fulfiller writes one cost per shared cost request, then drains the work selected for it by storage.
use crate::{BileNotifier, DataType, DirtyNotifier, DirtyState, ParamId, PreBileTickSchedule, PrePropagateDirtySchedule, RequestSchedule, bile_column, bile_resource_column, cancel_range::CancelRange, setup::DirtiedTick, simple::DataSet};
use bevy::prelude::*;

pub struct CostArgs<DT: DataType> {
	pub param_id: ParamId,
	pub params: DT::Params,
	pub allowed_tick: DirtyState,
}
bile_resource_column!(CostRequests<DT>, CostArgs<DT>);

impl<DT: DataType> CostRequests<DT> {
	pub fn pending(costs: Res<Self>) -> bool { !costs.is_empty() }
}

bile_column!(Costs<DT>, Option<f32>);

pub type RequestArgs<DT> = CostArgs<DT>;
bile_column!(Requests<DT>, RequestArgs<DT>);

/// Cancellation sent from storage to a fulfiller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CancelArgs {
	pub param_id: ParamId,
	pub range: CancelRange,
}
bile_column!(Cancels<DT>, CancelArgs);

/// Data delivered from a fulfiller to storage.
pub struct PassDataArgs<DT: DataType> {
	pub param_id: ParamId,
	pub dirty_state: DirtyState,
	pub data: DT::Data,
}
bile_column!(Passes<DT>, PassDataArgs<DT>);

pub fn notify_passes<DT: DataType>(items: Query<&Passes<DT>>, mut work: BileNotifier) {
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FailArgs {
	/// Id of the Params for the data.
	pub param_id: ParamId,
	/// The oldest tick that clean data can not be provided for, so data that is [`DirtyState::Dirty`]`{ tick: oldest }` still
	/// can. None if no data can be provided.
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
			.add_systems(PreBileTickSchedule, (notify_passes::<DT>, notify_dirties::<DT>, notify_failures::<DT>))
			.add_systems(PrePropagateDirtySchedule, (notify_dirties_dirty::<DT>, notify_failures_dirty::<DT>));
	}
}
