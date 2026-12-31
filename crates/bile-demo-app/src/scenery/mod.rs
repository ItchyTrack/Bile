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
use bile_data::{BileDataSet, PreStateUpdateSchedule, async_compute::BileAddAsyncComputeSimple, simple::{self, requester_api as simple_api}};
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
		app.register_required_components::<ScenerySource, simple_api::Requests<crate::heightmap::Heightmap>>()
			.register_required_components::<ScenerySource, simple_api::Cancels<crate::heightmap::Heightmap>>()
			.register_required_components::<ScenerySource, simple_api::Dirtied<crate::heightmap::Heightmap>>()
			.register_required_components::<ScenerySource, simple_api::Passed<crate::heightmap::Heightmap>>()
			.register_required_components::<ScenerySource, simple_api::Failed<crate::heightmap::Heightmap>>()
			.add_systems(
				Update,
				(|mut nodes: Query<(&mut ScenerySource, &mut simple_api::Passed<crate::heightmap::Heightmap>, &mut simple_api::Failed<crate::heightmap::Heightmap>)>| {
					for (mut node, mut data, mut end) in &mut nodes {
						if !data.is_empty() {
							node.pass_data(&*data);
							data.clear();
						}
						if !end.is_empty() {
							node.fail(&*end);
							end.clear();
						}
					}
				})
				.in_set(simple_api::DataSet::<crate::heightmap::Heightmap>::PassData)
				.run_if(|nodes: Query<(&simple_api::Passed<crate::heightmap::Heightmap>, &simple_api::Failed<crate::heightmap::Heightmap>), With<ScenerySource>>| {
					nodes.iter().any(|(a, b)| !a.is_empty() || !b.is_empty())
				}),
			);
		app.init_resource::<SceneryIds>()
			.register_required_components::<SceneNodeId, Visibility>()
			.add_component_data::<SceneryMesh>()
			.compute_simple::<SceneryMesh>()
			.run(build_scenery_mesh)
			.add_systems(Startup, (add_materials, spawn_loader))
			.add_systems(Update, (follow_camera, edit_scenery, draw_unloaded_nodes, want_meshes))
			.add_systems(PreStateUpdateSchedule, dirty_lists.after(bile_scene::SceneSourceTransfer))
			.add_systems(PostUpdate, add_scenery_materials)
			.add_systems(
				bile_data::PropagateDirtySchedule,
				(ScenerySource::dirty_data, dirty_rocks).chain(),
			)
			.add_systems(
				Update,
				(
					cancel_ground
						.in_set(BileDataSet)
						.after(bile_scene::SceneSourceCancel)
						.before(simple_api::DataSet::<crate::heightmap::Heightmap>::Cancel),
					restart_stale_ground
						.in_set(BileDataSet)
						.after(bile_scene::SceneSourceHandle)
						.before(simple_api::DataSet::<crate::heightmap::Heightmap>::Request),
					pass_lists
						.in_set(BileDataSet)
						.after(bile_scene::SceneSourceHandle)
						.before(bile_data::streaming::gather::collect::<bile_scene::SceneNodesData>),
					pass_children_lists
						.in_set(BileDataSet)
						.after(bile_scene::SceneSourceHandle)
						.before(bile_data::streaming::fulfiller_api::DataSet::<bile_scene::SceneChildrenData>::PassData),
					pass_nodes
						.in_set(BileDataSet)
						.after(bile_scene::SceneSourceHandle)
						.before(simple::fulfiller_api::DataSet::<bile_scene::SceneNodeData>::PassData),
				),
			);
		app.world_mut().spawn((Name::new("ScenerySource"), ScenerySource::new()));
	}
}
