//! Rocks on the terrain and floating islands, as an example of a source of scene nodes.
//!
//! - `generation` has the nodes of the generated world, and where they are.
//! - `source` is the source of these nodes, until they are edited and the [`SceneStore`] takes them.
//! - `ground` requests the heights that the rocks stand on.
//! - `rendering` gives the loaded nodes their meshes.
//! - `camera` loads what is around the camera, and edits what it looks at.
//!
//! [`SceneStore`]: bile_scene::store::SceneStore

use bevy::prelude::*;
use bile_components::AddComponentData;
use bile_data::{BileDataSchedule, BileDataSystemSet, async_compute::BileAddAsyncComputeSimple, simple::api as simple_api};
use bile_scene::{SceneNodeId, store::SceneStorePlugin};

mod camera;
mod generation;
mod ground;
mod rendering;
mod source;

use self::{
	camera::{edit_scenery, follow_camera, spawn_loader},
	generation::SceneryIds,
	ground::{cancel_ground, restart_stale_ground},
	rendering::{SceneryMesh, add_materials, add_scenery_materials, build_scenery_mesh, draw_unloaded_nodes, want_meshes},
	source::{ScenerySource, dirty_lists, dirty_rocks, pass_children_lists, pass_lists, pass_nodes},
};

pub struct SceneryPlugin;

impl Plugin for SceneryPlugin {
	fn build(&self, app: &mut App) {
		app.add_plugins(SceneStorePlugin);
		ScenerySource::register(app);
		simple_api::add_requester(app, ScenerySource::receive);
		app.init_resource::<SceneryIds>()
			.register_required_components::<SceneNodeId, Visibility>()
			.add_component_data::<SceneryMesh>()
			.compute_simple::<SceneryMesh>()
			.run(build_scenery_mesh)
			.add_systems(Startup, (add_materials, spawn_loader))
			.add_systems(Update, (follow_camera, edit_scenery, draw_unloaded_nodes))
			.add_systems(PostUpdate, add_scenery_materials)
			.add_systems(
				bile_data::PropagateDirtySchedule,
				(ScenerySource::dirty_data, dirty_rocks)
					.chain()
					.after(bile_data::simple::PropagateDirtySet::<crate::heightmap::Heightmap>::Storage)
					.before(bile_data::simple::PropagateDirtySet::<crate::heightmap::Heightmap>::Notify)
					.before(bile_data::simple::PropagateDirtySet::<bile_scene::SceneNodeData>::Storage),
			)
			.add_systems(
				BileDataSchedule,
				(
					(want_meshes, dirty_lists).in_set(BileDataSystemSet::PropagateDirty).before(bile_data::setup::propagate_dirty),
					cancel_ground.in_set(BileDataSystemSet::Cancel).before(bile_data::setup::cancel),
					restart_stale_ground.in_set(BileDataSystemSet::Request).before(bile_data::setup::request),
					(pass_lists, pass_children_lists, pass_nodes).in_set(BileDataSystemSet::PassData).before(bile_data::setup::pass_data),
				),
			);
		let source = app.world_mut().spawn(Name::new("ScenerySource")).id();
		app.world_mut().entity_mut(source).insert(ScenerySource::new(source));
	}
}
