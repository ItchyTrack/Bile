use bevy::prelude::*;
use bile_data::{DataType, DirtyState, StateTick};
use bile_math::{NonZeroRegion, aabb_of_transformed_aabb};

use crate::SceneNodeId;

/// Asks which nodes there are in a part of the world.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SceneNodeRequest {
	/// In world space.
	pub region: NonZeroRegion,
	/// No unloaded node in the region has bounds with a longer side than this. With 0 there are none in it.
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

/// The nodes that overlap the region of a request. Gathered from every source, each lists the nodes that it owns and that
/// have no parent, and everything in them. What is in a node of another source it finds with [`SceneChildrenData`].
///
/// A source has one tree of nodes that it shows to all the requests. An unloaded node is split when it is too large for one
/// of the requests that it overlaps, and only then, also for the requests that it is small enough for. They get the change
/// as diffs. All of them have to be dirtied in the same [`PropagateDirty`](bile_data::BileDataSystemSet::PropagateDirty), so
/// that they always show the same tree.
///
/// This is not dirtied when a node gets another owner. The previous source stops to list the node and what is in it, and the
/// new one goes on with the same, both without a diff. Only an unloaded node that the previous source has shown instead of it
/// does not include it anymore, so the lists with that are dirtied. For this the nodes have to be taken after
/// `PropagateDirty` and before [`Cancel`](bile_data::BileDataSystemSet::Cancel), when both have the same requests.
///
/// The parents of a node do not have to be listed. Loaded nodes outside of the region can be, and those that were deleted, the
/// data of these is `None`.
pub struct SceneNodesData;

impl DataType for SceneNodesData {
	type Params = SceneNodeRequest;
	type Data = SceneNodeId;
	type Diff = SceneNodesDiff;
}

/// The nodes directly in a node, or what an unloaded node is split into. Only passed by the source that owns the node.
///
/// An unloaded node can still list nodes that were taken from it, the new source of those knows where they are now.
///
/// It is not dirtied when the node gets another owner, because what is in the node stays the same. The new source keeps the
/// request that it had to make before (see [`SceneNodeData`]), so it has the [`ParamId`](bile_data::ParamId) to dirty this
/// with when it changes. Streams that the previous source did not finish are [`DirtyState::Dirty`] since the node was taken.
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
/// Only the source changes it, see [`SceneStore`](crate::store::SceneStore) for how to edit a node.
///
/// The ownership is only of the node itself. What takes it from another source has to ask for the [`SceneChildrenData`]
/// before, or it does not know what is in the node.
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
	/// Includes the children, also those that are not loaded. If one can change without an edit, then also where it can be
	/// after that, because nothing follows it while it is not loaded.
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

/// The data with everything that has happened until now. Unlike [`DirtyState::UpToDate`] this is also passed while the
/// data is changed all the time.
pub(crate) fn as_of_now(tick: &StateTick) -> DirtyState {
	DirtyState::Dirty { tick: tick.current_tick() + 1 }
}
