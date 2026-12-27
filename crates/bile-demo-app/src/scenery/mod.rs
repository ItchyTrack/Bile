//! Rocks on the terrain and floating islands, as an example of a source of scene nodes.
//!
//! - `generation` has the nodes of the generated world, and where they are.
//! - `source` passes them to the scene, except for those that were edited. They belong to the [`SceneStore`] then.
//! - `ground` requests the heights that the rocks stand on.
//! - `rendering` gives the loaded nodes their meshes.
//! - `camera` loads what is around the camera, and edits what it looks at.
//!
//! [`SceneStore`]: bile_scene::store::SceneStore

use bevy::prelude::*;
use bevy_trait_query::RegisterExt;
use bile_components::AddComponentData;
use bile_data::{
	BileDataSchedule, BileDataSystemSet,
	async_compute::BileAddAsyncComputeSimple,
	dyn_system_params::RegisterDynParam,
	simple::{
		api::{self as simple_api, RequesterAPI},
		ownership::{BileRegisterOwnershipFulfiller, OwnershipFulfillerParams},
	},
	streaming::{api as streaming_api, gather::BileRegisterGather},
};
use bile_scene::{SceneChildrenData, SceneNodeData, SceneNodeId, SceneNodesData, store::SceneStorePlugin};

mod camera;
mod generation;
mod ground;
mod rendering;
mod source;

use crate::heightmap::Heightmap;
use self::{
	camera::{edit_scenery, follow_camera, spawn_loader},
	generation::SceneryIds,
	ground::{cancel_ground, restart_stale_ground},
	rendering::{SceneryMesh, add_materials, add_scenery_materials, build_scenery_mesh, draw_unloaded_nodes, want_meshes},
	source::{SceneryChildrenParams, SceneryFulfillerParams, SceneryOwnershipParams, ScenerySource, dirty_lists, dirty_rocks, pass_children_lists, pass_lists, pass_nodes},
};

pub struct SceneryPlugin;

impl Plugin for SceneryPlugin {
	fn build(&self, app: &mut App) {
		app.add_plugins(SceneStorePlugin)
			.register_producer_gather::<SceneNodesData, ScenerySource>()
			.register_component_as::<dyn streaming_api::FulfillerAPI<SceneChildrenData>, ScenerySource>()
			.register_dyn_param::<streaming_api::FulfillerParams<SceneChildrenData>, SceneryChildrenParams>()
			.register_ownership_fulfiller::<SceneNodeData, ScenerySource>()
			.register_component_as::<dyn RequesterAPI<Heightmap>, ScenerySource>()
			.register_dyn_param::<simple_api::FulfillerParams<SceneNodeData>, SceneryFulfillerParams>()
			.register_dyn_param::<OwnershipFulfillerParams<SceneNodeData>, SceneryOwnershipParams>()
			.init_resource::<SceneryIds>()
			.register_required_components::<SceneNodeId, Visibility>()
			.add_component_data::<SceneryMesh>()
			.compute_simple::<SceneryMesh>()
			.run(build_scenery_mesh)
			.add_systems(Startup, (add_materials, spawn_loader))
			.add_systems(Update, (follow_camera, edit_scenery, draw_unloaded_nodes))
			.add_systems(PostUpdate, add_scenery_materials)
			.add_systems(BileDataSchedule, (
				(want_meshes, dirty_lists, dirty_rocks).in_set(BileDataSystemSet::PropagateDirty),
				cancel_ground.in_set(BileDataSystemSet::Cancel),
				restart_stale_ground.in_set(BileDataSystemSet::Request),
				(pass_lists, pass_children_lists, pass_nodes).in_set(BileDataSystemSet::PassData),
			));
		let source = app.world_mut().spawn(Name::new("ScenerySource")).id();
		app.world_mut().entity_mut(source).insert(ScenerySource::new(source));
	}
}
