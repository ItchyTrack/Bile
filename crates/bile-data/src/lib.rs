//! Dynamic data loader for Bevy
//!
//! The goal is to create a way for data loading pipelines to be built and extended without coupling code.
//!
//! This is a good fit if:
//! - You have mutiple diffrent ways of getting, proccessing, or useing data.
//! - Need to be able extend data loading without touching old code.
//! - Loaded data is non static, i.g., modifying terrain or building vehicles
//!
//! This is a bad fit if:
//! - You only load pre-processed assets.
//! - Data pipelines have only one way of doing things.
//! - Data is not modifyed after its loaded.
//!
//! This create defines a pattern of implementing interfaces that allow requesting and producing data.
//! It defines a few APIs ([`simple::api`], [`streaming::api`], [`streaming::gather`]) and implemntations for them that work in most cases but defining more APIs is totally possible.
//!


#![allow(type_alias_bounds)]

pub mod async_compute;
pub mod setup;
pub mod dyn_system_params;
pub mod btree_drain;
pub mod cancel_range;
pub mod id;
pub mod params;
pub mod simple;
pub mod streaming;


use bevy::prelude::*;

use crate::{setup::BileDataDefaultPlugin};

pub use id::{ArenaId, IdAllocator, IdMap};
pub use params::{ParamId, ParamIdAllocator};
pub use setup::{StateTick, DirtyState, DataType, BileDataSchedule, BileDataSystemSet};

#[derive(Default)]
pub struct BileDataPlugin;

impl Plugin for BileDataPlugin {
	fn build(&self, app: &mut App) {
		app.add_plugins(BileDataDefaultPlugin);
	}
}
