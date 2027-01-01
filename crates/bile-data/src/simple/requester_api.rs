//! Each requester owns its request, cancel, and reply columns using requester-local [`RequesterParamId`]s.
//! Storage remaps them per requester entity to its own [`ParamId`].
use crate::{ArenaId, BileDataSet, DataType, DirtyNotifier, DirtyState, ParamId, PrePropagateDirtySchedule, bile_column, cancel_range::CancelRange, setup::{DirtiedTick, data_set}};
use bevy::prelude::*;

data_set!(DataSet { PropagateDirty, Cancel, Request, PassData });

/// Requester <-> Storage parameter ID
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
pub struct RequestArgs<DT: DataType> {
	pub param_id: RequesterParamId,
	pub params: DT::Params,
	pub allowed_tick: DirtyState,
}
bile_column!(Requests<DT>, RequestArgs<DT>);

/// Cancellation sent from a requester to storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CancelArgs {
	pub param_id: RequesterParamId,
	pub range: CancelRange,
}
bile_column!(Cancels<DT>, CancelArgs);

/// Data invalidation sent from storage to a requester.
pub struct DirtyDataArgs<DT: DataType> {
	pub param_id: RequesterParamId,
	pub diff: Option<DT::Diff>,
}
bile_column!(Dirtied<DT>, DirtyDataArgs<DT>);

pub fn notify_dirtied_dirty<DT: DataType>(items: Query<&Dirtied<DT>>, mut work: DirtyNotifier) {
	if items.iter().any(|i| !i.is_empty()) { work.notify(); }
}

/// Data delivered from storage to a requester.
pub struct PassDataArgs<DT: DataType> {
	pub param_id: RequesterParamId,
	pub dirty_state: DirtyState,
	pub data: DT::Data,
}
bile_column!(Passed<DT>, PassDataArgs<DT>);

/// Failure delivered from storage to a requester.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FailArgs {
	pub param_id: RequesterParamId,
	/// The oldest tick that clean data can not be provided for. None if all data of this param failed.
	pub oldest: Option<DirtiedTick>,
}
bile_column!(Failed<DT>, FailArgs);

pub struct RequesterApiPlugin<DT: DataType>(std::marker::PhantomData<fn() -> DT>);

impl<DT: DataType> Default for RequesterApiPlugin<DT> {
	fn default() -> Self { Self(std::marker::PhantomData) }
}

impl<DT: DataType> Plugin for RequesterApiPlugin<DT> {
	fn build(&self, app: &mut App) {
		app.configure_sets(
				Update,
				(
					DataSet::<DT>::Cancel,
					DataSet::<DT>::Request,
				)
					.chain()
					.in_set(BileDataSet)
			)
			.configure_sets(Update, DataSet::<DT>::PassData.in_set(BileDataSet))
			.add_systems(PrePropagateDirtySchedule, notify_dirtied_dirty::<DT>);
	}
}
