use bevy::prelude::*;
use bile_data::{DataType, DirtyState, StateTick};
use bile_math::{NonZeroRegion, aabb_of_transformed_aabb};

use crate::SceneNodeId;

/// Asks which nodes there are in a part of the world.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SceneNodeRequest {
	/// In world space.
	pub region: NonZeroRegion,
	/// The longest side that the bounds of a listed unloaded node can have. With 0 no unloaded nodes are listed.
	pub max_size: u32,
}

impl SceneNodeRequest {
	pub fn overlaps(&self, world_transform: &Transform, bounds: NonZeroRegion) -> bool {
		let (min, max) = bounds.to_aabb();
		let (min, max) = aabb_of_transformed_aabb(world_transform, min, max);
		let (region_min, region_max) = self.region.to_aabb();
		min.cmplt(region_max).all() && max.cmpgt(region_min).all()
	}
}

/// The nodes that overlap the region of a request, gathered from all sources.
///
/// A source lists the nodes that overlap the region, out of the nodes without a parent that it owns and all their descendants.
/// This includes the descendants that other sources own, it finds them with [`SceneChildrenData`].
///
/// All requests to a source see the same tree of nodes. If an unloaded node is too large for one of the requests that it
/// overlaps, then the source splits it for all requests, also for those that would allow it. If none of the requests needs the
/// split anymore, then it can be undone. The source sends these changes as diffs to all requests in the same
/// [`PropagateDirty`](bile_data::BileDataSystemSet::PropagateDirty).
///
/// Changing the owner of a node does not change which nodes exist. When a node without a parent is taken, the previous source
/// stops listing it and its descendants, and the new source starts listing the same nodes. Neither of them dirties its list for
/// that. The node has to be taken after `PropagateDirty` and before [`Cancel`](bile_data::BileDataSystemSet::Cancel), when both
/// sources have the same requests.
///
/// There are two cases in which a list has to be dirtied, with `None` as the diff. The previous source does it if it listed an
/// unloaded node in place of the taken node, because the unloaded node does not include the taken one anymore. The new source
/// does it if it does not know what the previous source listed.
///
/// A list can contain a node without its parent. It can also contain loaded nodes outside of the region, and deleted nodes,
/// which have `None` as their [`SceneNodeData`].
pub struct SceneNodesData;

impl DataType for SceneNodesData {
	type Params = SceneNodeRequest;
	type Data = SceneNodeId;
	type Diff = SceneNodesDiff;
}

/// The children of a node, or the nodes that an unloaded node is split into. Only the source that owns the node
/// accepts requests for them.
///
/// The children of an unloaded node can include nodes that another source has taken. Only that source knows where they are now.
///
/// Changing the owner of a node does not change its children, so this is not dirtied for that. The new source has requested the
/// children before it took the node (see [`SceneNodeData`]). It keeps that request, because it needs the
/// [`ParamId`](bile_data::ParamId) to dirty the children when they change. If the previous source still has to answer a
/// request, then it passes the children as [`DirtyState::Dirty`], with the first tick of the new source.
pub struct SceneChildrenData;

impl DataType for SceneChildrenData {
	type Params = SceneNodeId;
	type Data = SceneNodeId;
	type Diff = SceneNodesDiff;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SceneNodesDiff {
	Added(SceneNodeId),
	Removed(SceneNodeId),
}

/// A single node, [owned](bile_data::simple::ownership) by one source at a time. `None` if it was deleted.
///
/// Only the source that owns the node changes it, see [`SceneStore`](crate::store::SceneStore) for how to edit a node.
///
/// A source owns only the node itself, not its children. A source that takes the node has to request its
/// [`SceneChildrenData`] before that, because the previous source does not accept requests for them afterwards.
pub struct SceneNodeData;

impl DataType for SceneNodeData {
	type Params = SceneNodeId;
	type Data = Option<SceneNodeEntry>;
	type Diff = SceneNodeDiff;
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SceneNodeEntry {
	/// Never an unloaded node.
	pub parent: Option<SceneNodeId>,
	/// Relative to the parent, never scaled.
	pub transform: Transform,
	/// Relative to the node itself. Includes all children, also those that are not loaded. If a child can move without an edit,
	/// then the bounds have to include every place that it can move to, because they are not updated while nothing requests the
	/// child.
	pub bounds: NonZeroRegion,
	/// See [`UnloadedNode`](crate::UnloadedNode).
	pub unloaded: bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum SceneNodeDiff {
	Parent(Option<SceneNodeId>),
	Transform(Transform),
	Bounds(NonZeroRegion),
	Unloaded(bool),
}

impl SceneNodeEntry {
	/// The bounds relative to the parent.
	pub fn bounds_in_parent(&self) -> NonZeroRegion {
		let (min, max) = self.bounds.to_aabb();
		let (min, max) = aabb_of_transformed_aabb(&self.transform, min, max);
		NonZeroRegion::from_aabb_enclosing(min, max)
	}

	pub fn apply(&mut self, diff: SceneNodeDiff) {
		match diff {
			SceneNodeDiff::Parent(parent) => self.parent = parent,
			SceneNodeDiff::Transform(transform) => self.transform = transform,
			SceneNodeDiff::Bounds(bounds) => self.bounds = bounds,
			SceneNodeDiff::Unloaded(unloaded) => self.unloaded = unloaded,
		}
	}
}

/// The [`DirtyState`] to request data that is clean for the current tick. Unlike for [`DirtyState::UpToDate`], the data still
/// satisfies the request if it is dirtied in a later tick.
pub(crate) fn as_of_now(tick: &StateTick) -> DirtyState {
	DirtyState::Dirty { tick: tick.current_tick() + 1 }
}
