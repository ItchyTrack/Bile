use std::collections::BTreeSet;

use bevy::prelude::*;
use bile_data::{
	DataType, DirtyState, ParamId, StateTick,
	cancel_range::in_cancel_range,
	streaming::{
		api::{CancelArgs, DirtyDataArgs, RequestArgs, StoragePushArgs, StreamId},
		gather::{DataDirtier, DataPasser},
	},
};
use bile_math::{NonZeroRegion, aabb_of_transformed_aabb};
use rustc_hash::{FxHashMap, FxHashSet};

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

/// The nodes that overlap the region of a request. Gathered from every source, each lists the nodes it owns.
///
/// A source has one tree of nodes that it shows to all the requests, so its unloaded nodes have to be small enough for
/// every request they overlap, not only for the one they are listed for. When a new request splits an unloaded node, the
/// other requests get the change as diffs.
///
/// The parents of a node do not have to be listed, and loaded nodes outside of the region can be. If a parent belongs to
/// another source, the node still has to be listed for where that parent is now.
pub struct SceneNodesData;

impl DataType for SceneNodesData {
	type Params = SceneNodeRequest;
	type Data = SceneNodeId;
	type Diff = SceneNodesDiff;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SceneNodesDiff {
	Added(SceneNodeId),
	Removed(SceneNodeId),
}

/// A single node, owned by one source at a time. `None` if it was deleted.
///
/// Only the source changes it, see [`SceneStore`](crate::SceneStore) for how to edit a node.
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
	/// A [`SceneQuery`](crate::SceneQuery) does not find children outside of these.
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

// ============================ Listing ============================

/// The [`SceneNodesData`] requests that a source got, and the nodes it lists for them.
#[derive(Default)]
pub struct NodeListings {
	listings: FxHashMap<ParamId, Listing>,
}

struct Listing {
	request: SceneNodeRequest,
	allowed_ticks: BTreeSet<DirtyState>, // of the requests that were not canceled
	unanswered: Vec<StreamId>,
	listed: Option<FxHashSet<SceneNodeId>>, // None until the first update
}

impl NodeListings {
	pub fn request(&mut self, requests: &[RequestArgs<SceneNodesData>]) {
		for &RequestArgs { stream_id, param_id, params, allowed_tick } in requests {
			let listing = self.listings.entry(param_id)
				.or_insert_with(|| Listing { request: params, allowed_ticks: BTreeSet::new(), unanswered: Vec::new(), listed: None });
			listing.allowed_ticks.insert(allowed_tick);
			listing.unanswered.push(stream_id);
		}
	}

	pub fn cancel(&mut self, cancels: &[CancelArgs]) {
		for &CancelArgs { param_id, latest, oldest } in cancels {
			let Some(Listing { allowed_ticks, .. }) = self.listings.get_mut(&param_id) else { continue };
			allowed_ticks.retain(|&allowed_tick| !in_cancel_range(allowed_tick, latest, oldest));
			if allowed_ticks.is_empty() { self.listings.remove(&param_id); }
		}
	}

	/// The source has to comply with all of these at once.
	pub fn requests(&self) -> impl Iterator<Item = SceneNodeRequest> {
		self.listings.values().map(|listing| listing.request)
	}

	/// Lists what `find_nodes` finds now, and tells the requests that were answered before what is different. Has to be
	/// in [`PropagateDirty`](bile_data::BileDataSystemSet::PropagateDirty), so that all requests see a change at once.
	pub fn update(&mut self, dirtier: &mut DataDirtier<SceneNodesData>, find_nodes: impl Fn(SceneNodeRequest) -> FxHashSet<SceneNodeId>) {
		let mut diffs = Vec::new();
		for (&param_id, Listing { request, listed, .. }) in &mut self.listings {
			let found = find_nodes(*request);
			if let Some(listed) = listed {
				diffs.extend(found.difference(listed).map(|&id| (param_id, SceneNodesDiff::Added(id))));
				diffs.extend(listed.difference(&found).map(|&id| (param_id, SceneNodesDiff::Removed(id))));
			}
			*listed = Some(found);
		}
		if diffs.is_empty() { return; }
		let last_clean_tick = dirtier.current_tick();
		let dirtied: Vec<_> = diffs.iter().map(|(param_id, diff)| DirtyDataArgs { param_id: *param_id, last_clean_tick, diff: Some(diff) }).collect();
		dirtier.mark_dirty(&dirtied);
	}

	/// Answers the requests that were there in the last update.
	pub fn answer(&mut self, source: Entity, passer: &mut DataPasser<SceneNodesData>) {
		let mut pushes = Vec::new();
		let mut finishes = Vec::new();
		for Listing { unanswered, listed, .. } in self.listings.values_mut() {
			let Some(listed) = listed else { continue };
			for stream_id in unanswered.drain(..) {
				pushes.extend(listed.iter().map(|&data| StoragePushArgs { stream_id, dirty_state: DirtyState::UpToDate, data }));
				finishes.push(stream_id);
			}
		}
		if finishes.is_empty() { return; }
		passer.push(source, &mut pushes);
		passer.finish(source, &finishes);
	}
}
