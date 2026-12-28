//! Data loading pipelines for Bevy.
//!
//! A requester queues work in a `Requests` component and drains its `Replies`.
//! Parameter and stream IDs in those columns are local to the requester. Storage
//! maps them to shared work and sends the original IDs back with each reply.
//!
//! Sources read a shared cost batch in [`ExchangeSet::Cost`] and submit one
//! bid per request in order. In [`ExchangeSet::Handle`] they drain requests
//! and cancellations from their own fulfiller component. See [`simple::api`]
//! for single values and [`streaming::api`] for streams.
//!
//! [`flush`] repeats [`Exchange`] until queued work settles. Background tasks
//! can finish on later frames. [`StateTick`] advances once per [`BileDataSchedule`].

pub mod async_compute;
pub mod setup;
pub mod btree_drain;
pub mod cancel_range;
mod columns;
pub mod id;
pub mod params;
pub mod simple;
pub mod streaming;

use bevy::prelude::*;

use crate::setup::BileDataDefaultPlugin;

pub use id::{ArenaId, IdAllocator, IdMap};
pub use params::{ParamId, ParamIdAllocator};
pub use setup::{BileDataSchedule, BileDataSystemSet, DataType, DirtyState, Exchange, ExchangeSet, Pending, StateTick, flush};

#[derive(Default)]
pub struct BileDataPlugin;

impl Plugin for BileDataPlugin {
	fn build(&self, app: &mut App) { app.add_plugins(BileDataDefaultPlugin); }
}
