//! Data loading pipelines for Bevy.
//!
//! A requester queues work in a `Requests` component and drains separate reply components.
//! Parameter and stream IDs in those columns are local to the requester. Storage
//! maps them to shared work and sends the original IDs back with each reply.
//!
//! Each API orders its own reading stages per data type inside [`BileDataSet`].
//! For example, [`simple::requester_api::DataSet`] and [`simple::fulfiller_api::DataSet`]
//! are bridged by storage inside [`BileDataSet`]. [`setup::run_state_update`] runs
//! [`PreStateUpdateSchedule`], loops [`PropagateDirtySchedule`] while [`DirtyWork`] is set,
//! and advances [`StateTick`]. See [`simple::requester_api`], [`simple::fulfiller_api`],
//! [`streaming::requester_api`], and [`streaming::fulfiller_api`].

pub mod async_compute;
pub mod setup;
pub mod btree_drain;
pub mod cancel_range;
pub mod id;
pub mod params;
pub mod simple;
pub mod streaming;
mod column;

use bevy::prelude::*;

use crate::setup::BileDataDefaultPlugin;
pub use column::BileColumn;
pub use id::{ArenaId, IdAllocator, IdMap};
pub use params::{ParamId, ParamIdAllocator};
pub use setup::{
	BileDataSet,
	DataType,
	DirtyNotifier,
	DirtyState,
	DirtiedTick,
	DirtyWork,
	Notifier,
	PrePropagateDirtySchedule,
	PreStateUpdateSchedule,
	PropagateDirtySchedule,
	StateTick,
	WorkFlag,
	run_state_update,
};

#[derive(Default)]
pub struct BileDataPlugin;

impl Plugin for BileDataPlugin {
	fn build(&self, app: &mut App) { app.add_plugins(BileDataDefaultPlugin); }
}
