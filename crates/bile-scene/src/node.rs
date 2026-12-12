use bevy::prelude::*;
use bile_data::{BileDataSchedule, BileDataSystemSet, DataType};

use crate::{NodeBounds, RootSceneBvh, SceneBvh, update_scene_bvhs};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SceneNodeId(u64);

#[derive(Component, Default, Debug)]
#[require(Transform, SceneBvh)]
pub struct SceneNode;

#[derive(Clone)]
pub struct SceneNodeData {
	bounds: NodeBounds,
}

pub struct SceneNodeDataType;

impl DataType for SceneNodeDataType {
	type Params = SceneNodeId;
	type Data = SceneNodeData;
	type Diff = ();
}

#[derive(Default)]
pub struct SceneNodePlugin;

impl Plugin for SceneNodePlugin {
	fn build(&self, app: &mut App) {
		app.init_resource::<RootSceneBvh>()
			.add_systems(BileDataSchedule, update_scene_bvhs.in_set(BileDataSystemSet::UpdateStateTick));
	}
}
