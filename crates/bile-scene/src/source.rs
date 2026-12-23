use bevy::prelude::*;
use bile_data::DataType;
use bile_math::NonZeroRegion;

use crate::SceneNodeId;

/// Asks for what is inside of an unloaded node.
///
/// Every unloaded node that overlaps `region` and is larger than `max_size` should be split up or loaded.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SceneNodeRequest {
	pub node_id: SceneNodeId,
	/// In the frame of the node.
	pub region: NonZeroRegion,
	/// Compared with the largest axis of the bounds. 0 leaves nothing unloaded in the region.
	pub max_size: u32,
}

/// Which nodes there are in place of an unloaded node. Gathered from every source, each lists the nodes it owns.
///
/// If a part of it remains unloaded, the unloaded node can be listed itself, next to what came out of it. Its bounds
/// can still overlap the region then, but everything in the region has to be listed.
pub struct SceneNodesData;

impl DataType for SceneNodesData {
	type Params = SceneNodeRequest;
	type Data = SceneNodeId;
	type Diff = SceneNodesDiff;
}

/// A node that moves is removed from one request and added to another.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SceneNodesDiff {
	Added(SceneNodeId),
	Removed(SceneNodeId),
}

/// A single node, owned by one source at a time. `None` if it was deleted.
///
/// It does not depend on the requests for what is inside of the node.
pub struct SceneNodeData;

impl DataType for SceneNodeData {
	type Params = SceneNodeId;
	type Data = Option<SceneNodeEntry>;
	type Diff = SceneNodeDiff;
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SceneNodeEntry {
	/// Never scaled. A node is placed next to the unloaded node it came out of, or inside of it if that has `keep_children`.
	pub transform: Transform,
	pub bounds: NonZeroRegion,
	/// See [`UnloadedNode`](crate::UnloadedNode).
	pub unloaded: bool,
	/// See [`KeepChildren`](crate::KeepChildren).
	pub keep_children: bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum SceneNodeDiff {
	Transform(Transform),
	Bounds(NonZeroRegion),
	Unloaded(bool),
	KeepChildren(bool),
}
