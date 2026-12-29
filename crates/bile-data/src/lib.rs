//! Data loading pipelines for Bevy.
//!
//! A requester queues work in a `Requests` component and drains separate reply components.
//! Parameter and stream IDs in those columns are local to the requester. Storage
//! maps them to shared work and sends the original IDs back with each reply.
//!
//! Each API orders its storage and node systems per data type. For example,
//! [`simple::DataSet`] orders cost collection, bidding and dispatch.
//! Only [`PropagateDirtySchedule`] repeats. Cancellation, requests and delivery
//! run once, then [`StateTick`] advances. See [`simple::requester_api`],
//! [`simple::fulfiller_api`], [`streaming::requester_api`], and [`streaming::fulfiller_api`].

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
	BileDataSchedule,
	BileDataSystemSet,
	CancelSchedule,
	DataType,
	DirtyState,
	DirtyWork,
	PassDataSchedule,
	PropagateDirtySchedule,
	RequestSchedule,
	StateTick,
	flush,
};

#[derive(Default)]
pub struct BileDataPlugin;

impl Plugin for BileDataPlugin {
	fn build(&self, app: &mut App) { app.add_plugins(BileDataDefaultPlugin); }
}
