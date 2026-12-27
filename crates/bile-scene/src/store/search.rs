use bevy::prelude::*;
use bile_math::NonZeroRegion;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{SceneNodeId, SceneNodeRequest, SceneNodes};
use super::{SceneStore, foreign::{ForeignChildren, ForeignNodes}, groups::GroupKey};

/// The nodes that a search found, each with the outermost node that it was found in. That is the node itself if there is none.
pub(super) type ListedNodes = FxHashMap<SceneNodeId, SceneNodeId>;

/// The nodes of other sources that the store has to request, their data and their children.
#[derive(Default)]
pub(super) struct Needed {
	pub nodes: FxHashSet<SceneNodeId>,
	pub children: FxHashSet<SceneNodeId>,
}

/// Finds the nodes for a request, in the stored nodes and in their descendants from other sources.
pub(super) struct Search<'a> {
	pub store: &'a SceneStore,
	pub scene: &'a SceneNodes<'a, 'a>,
	pub foreign: &'a ForeignNodes,
	pub children: &'a ForeignChildren,
	pub all_requests: &'a [SceneNodeRequest],
	pub request: SceneNodeRequest,
	pub listed_groups: &'a FxHashSet<GroupKey>, // nodes in them are listed, so they stay split
	pub needed: &'a mut Needed,
	pub found: ListedNodes,
	pub complete: bool, // false if a needed node is not known yet, so nodes can be missing in `found`
}

impl Search<'_> {
	/// If the unloaded node is too large for any of the requests that it overlaps.
	fn is_split(&self, world_transform: &Transform, bounds: NonZeroRegion) -> bool {
		self.all_requests.iter().any(|request| request.max_size < bounds.size().max_element() && request.overlaps(world_transform, bounds))
	}

	/// Visits the children of a stored node, or all nodes without a parent. The `root` is the outermost node that they are in.
	pub(super) fn visit_children(&mut self, parent: Option<SceneNodeId>, root: Option<SceneNodeId>, world_transform: &Transform) {
		let store = self.store;
		for key in store.groups.largest(parent) { self.visit_group(key, root, world_transform); }
	}

	fn visit_group(&mut self, key: GroupKey, root: Option<SceneNodeId>, world_transform: &Transform) {
		let store = self.store;
		let group = store.groups.group(key);
		if !self.request.overlaps(world_transform, group.bounds) { return; }
		if !self.listed_groups.contains(&key) && !self.is_split(world_transform, group.bounds) {
			match store.groups.only_unloaded(key) {
				Some(id) => self.visit_node(id, root, world_transform),
				None => { self.found.insert(group.id, root.unwrap_or(group.id)); }
			}
			return;
		}
		for &id in &group.nodes { self.visit_node(id, root, world_transform); }
		for key in store.groups.smaller(key) { self.visit_group(key, root, world_transform); }
	}

	pub(super) fn visit_node(&mut self, id: SceneNodeId, root: Option<SceneNodeId>, parent_transform: &Transform) {
		let root = root.unwrap_or(id);
		if let Some(node) = self.store.nodes.get(&id) {
			let Some(entry) = node.entry else { return };
			let world_transform = *parent_transform * entry.transform;
			if !self.request.overlaps(&world_transform, entry.bounds) { return; }
			self.found.insert(id, root);
			// The places of children from other sources are only updated while their data is requested
			for child in self.store.groups.children(id) {
				if self.store.nodes.contains_key(&child) { continue; }
				self.needed.nodes.insert(child);
				self.complete &= self.foreign.is_known(child);
			}
			self.visit_children(Some(id), Some(root), &world_transform);
			return;
		}

		self.needed.nodes.insert(id);
		let Some(data) = self.scene.data(id) else {
			self.complete = false;
			return;
		};
		let Some(entry) = data else { return };
		let world_transform = *parent_transform * entry.transform;
		if !self.request.overlaps(&world_transform, entry.bounds) { return; }
		let is_split = entry.unloaded && self.is_split(&world_transform, entry.bounds);
		if !is_split { self.found.insert(id, root); }
		if !is_split && entry.unloaded { return; }
		self.needed.children.insert(id);
		let Some(children) = self.children.get(id) else {
			self.complete = false;
			return;
		};
		// The nodes that an unloaded node is split into have the same parent as the unloaded node
		let children_transform = if entry.unloaded { parent_transform } else { &world_transform };
		for &child in children {
			// A stored node is found from its current parent. This list can still have it from before it was taken.
			if !self.store.nodes.contains_key(&child) { self.visit_node(child, Some(root), children_transform); }
		}
	}
}
