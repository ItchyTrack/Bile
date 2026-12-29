pub mod builder;
pub mod main_thread;
pub mod param;
pub mod query;
pub mod query_source;
pub mod simple;
pub mod streaming;

pub use builder::{AppendMap, AsyncComputeBuilder, BeforeMap, ComputeTarget, TakeMapper};
pub use main_thread::{BatchParam, MainThread, MainThreadFuture};
pub use param::{NodeCtx, NodeFunction, NodeParam, Params};
pub use query::{Before, During, DuringFuture, DuringQuery, NodeQuery, QueryBatch, QueryMapper};
pub use query_source::{CompletedBatch, QuerySource, SingleDepTracker, release_hold, release_hold_id};
pub use simple::{BileAddAsyncComputeSimple, Simple, SimpleSender};
pub use streaming::{BileAddAsyncComputeGather, BileAddAsyncComputeStream, Stream, StreamSender};

use bevy::prelude::*;

/// Inputs flag their own slot, so unrelated data types don't wake every node.
#[derive(Component, Default)]
struct SlotActivity {
	dirty: bool,
	completed: bool,
}

#[derive(SystemSet, Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Propagate;
