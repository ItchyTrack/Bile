use bevy::prelude::*;
use bile_data::DataType;

use crate::NodeBounds;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SceneNodeId(u64);

#[derive(Component, Debug)]
pub struct SceneNode;

#[derive(Clone)]
pub struct SceneNodeData {
	bounds: NodeBounds
}

pub struct SceneNodeDataType;

impl DataType for SceneNodeDataType {
	type Params = SceneNodeId;
	type Data = SceneNodeData;
	type Diff = ();
}

pub struct SceneNodePlugin;

impl Plugin for SceneNodePlugin {
	fn build(&self, _app: &mut App) {

	}
}
