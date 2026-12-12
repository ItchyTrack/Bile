mod bvh;
mod key;
mod index;
mod components;
mod query;
mod tile_management;

use bevy::{app::MainScheduleOrder, ecs::{query::QueryFilter, schedule::ScheduleLabel}, prelude::*};
use bile_data::{BileDataSchedule, BileDataSystemSet};
use bile_scene::SceneNodePlugin;
pub use bvh::TileBvh;
pub use components::{DesireForClass, DesiredComponents, TileClassReady};
pub use index::{TileIndex, TileIndexKey, TileKeyMap, TileKeySet};
pub use key::TileKey;
pub use query::{TileRaycastHit, TileSceneQuery};
pub use tile_management::TileInstances;

#[derive(ScheduleLabel, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct BileTilesSchedule;

#[derive(SystemSet, Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BileTilesSystemSet {
	UpdateReadyClasses,
	UpdateWantedClasses,
	ClassRequest,
	UpdateWantedComponents,
	ComponentRequest,
}

#[derive(Default)]
pub struct TileDataPlugin;

impl Plugin for TileDataPlugin {
	fn build(&self, app: &mut App) {
		if !app.is_plugin_added::<SceneNodePlugin>() {
			app.add_plugins(SceneNodePlugin);
		}
		app.init_schedule(BileTilesSchedule);
		app.world_mut()
			.resource_mut::<MainScheduleOrder>()
			.insert_after(Update, BileTilesSchedule);

		app.configure_sets(
			BileTilesSchedule,
			(
				BileTilesSystemSet::UpdateReadyClasses,
				BileTilesSystemSet::UpdateWantedClasses,
				BileTilesSystemSet::ClassRequest,
				BileTilesSystemSet::UpdateWantedComponents,
				BileTilesSystemSet::ComponentRequest,
			).chain(),
		);

		app.add_message::<TileClassReady>()
			.add_message::<bile_components::ComponentResolved>();

		app.add_systems(
			BileTilesSchedule,
			(
				components::update_ready_classes.in_set(BileTilesSystemSet::UpdateReadyClasses),
				tile_management::modify_tile_classes.in_set(BileTilesSystemSet::ClassRequest),
			),
		);
	}
}

pub trait RegisterTileClass {
	fn register_tile_class<T: Component>(&mut self) -> &mut Self;
}

impl RegisterTileClass for App {
	fn register_tile_class<T: Component>(&mut self) -> &mut Self {
		self.add_systems(
			BileTilesSchedule,
			components::remove_desired_components_for_removed_classes::<T>.in_set(BileTilesSystemSet::ComponentRequest),
		)
	}
}

pub trait RegisterTileBvh {
	fn register_tile_bvh<F: QueryFilter + 'static>(&mut self) -> &mut Self;
}

impl RegisterTileBvh for App {
	fn register_tile_bvh<F: QueryFilter + 'static>(&mut self) -> &mut Self {
		self.add_systems(
			BileDataSchedule,
			bvh::update_tile_bvhs::<F>
				.after(BileDataSystemSet::Store)
				.before(BileDataSystemSet::UpdateStateTick),
		)
	}
}