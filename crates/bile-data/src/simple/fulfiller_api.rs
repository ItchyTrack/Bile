//! Each fulfiller writes one cost per shared cost request, then drains the work selected for it by storage.
use crate::{DataType, DirtyState, ParamId, cancel_range::CancelRange, setup::DirtiedTick};
use bevy::prelude::*;

pub struct CostArgs<DT: DataType> {
	pub param_id: ParamId,
	pub params: DT::Params,
	pub allowed_tick: DirtyState,
}
resource_column!(CostRequests<DT>, CostArgs<DT>);

impl<DT: DataType> CostRequests<DT> {
	pub fn pending(costs: Res<Self>) -> bool { !costs.is_empty() }
}

column!(Costs<DT>, Option<f32>);

pub type RequestArgs<DT> = CostArgs<DT>;
column!(Requests<DT>, RequestArgs<DT>);

/// Cancellation sent from storage to a fulfiller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CancelArgs {
	pub param_id: ParamId,
	pub range: CancelRange,
}
column!(Cancels<DT>, CancelArgs);

/// Data delivered from a fulfiller to storage.
pub struct PassDataArgs<DT: DataType> {
	pub param_id: ParamId,
	pub dirty_state: DirtyState,
	pub data: DT::Data,
}
column!(Passes<DT>, PassDataArgs<DT>);

/// Invalidations always apply to the current state tick.
pub struct DirtyDataArgs<DT: DataType> {
	pub param_id: ParamId,
	pub diff: Option<DT::Diff>,
}
column!(Dirties<DT>, DirtyDataArgs<DT>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FailArgs {
	/// Id of the Params for the data.
	pub param_id: ParamId,
	/// The oldest tick that clean data can not be provided for, so data that is [`DirtyState::Dirty`]`{ tick: oldest }` still
	/// can. None if no data can be provided.
	pub oldest: Option<DirtiedTick>,
}
column!(Failures<DT>, FailArgs);
