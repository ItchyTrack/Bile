#![allow(type_alias_bounds)]

pub mod async_compute;
pub mod setup;
pub mod dyn_system_params;
pub mod btree_drain;
pub mod cancel_range;
pub mod param_table;
pub mod simple;
pub mod streaming;


use bevy::prelude::*;

use crate::{setup::BileDataDefaultPlugin};

pub use param_table::ParamId;
pub use setup::{StateTick, StorageRequestArgs, CostArgs, DirtyState, DataType, BileDataSchedule, BileDataSystemSet};

#[derive(Default)]
pub struct BileDataPlugin;

impl Plugin for BileDataPlugin {
	fn build(&self, app: &mut App) {
		app.add_plugins(BileDataDefaultPlugin);
	}
}
