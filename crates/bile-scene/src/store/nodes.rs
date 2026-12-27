use bevy::prelude::*;
use bile_data::DirtyState;

use crate::{SceneNodeAllocator, SceneNodeDiff, SceneNodeEntry, SceneNodeId, SceneNodes};
use super::{Edit, SceneStore, StoredNode, foreign::ForeignNodes};

impl SceneStore {
	pub(super) fn entry(&self, id: SceneNodeId) -> Option<SceneNodeEntry> {
		if let Some(node) = self.nodes.get(&id) { return node.entry; }
		let key = self.groups.key(id)?;
		Some(SceneNodeEntry { parent: key.parent, transform: Transform::IDENTITY, bounds: self.groups.group(key).bounds, unloaded: true })
	}

	/// If its source still has to pass it, it can have another parent by now.
	pub(super) fn is_dirty(&self, scene: &SceneNodes, id: SceneNodeId) -> bool {
		if self.nodes.contains_key(&id) { return self.awaited.contains_key(&id); }
		scene.get(id).is_some_and(|(dirty_state, _)| dirty_state != DirtyState::UpToDate)
	}

	/// If what is in a node of another source is known. That a node is in it is known before the node is passed.
	pub(super) fn are_passed(&self, scene: &SceneNodes, id: SceneNodeId, children: &[SceneNodeId]) -> bool {
		children.iter().all(|child| {
			let is_edited = self.nodes.contains_key(child) && !self.awaited.contains_key(child); // can be in another one
			is_edited || scene.data(*child).is_some_and(|entry| entry.is_none_or(|entry| entry.parent == Some(id)))
		})
	}

	/// Where a stored node is in the world, or what has no parent. `None` if it was deleted.
	pub(super) fn world_transform(&self, id: Option<SceneNodeId>) -> Option<Transform> {
		let Some(id) = id else { return Some(Transform::IDENTITY) };
		let entry = self.nodes.get(&id)?.entry?;
		Some(self.world_transform(entry.parent)? * entry.transform)
	}

	/// Fits the bounds of the node and its ancestors to what is in them, and groups them by where they are.
	pub(super) fn update_bounds(&mut self, id: Option<SceneNodeId>, allocator: &mut SceneNodeAllocator) {
		let mut next = id;
		while let Some(id) = next {
			let Some(StoredNode { entry: Some(entry), own_bounds, .. }) = self.nodes.get_mut(&id) else { return };
			let bounds = self.groups.bounds(id).map_or(*own_bounds, |children| own_bounds.union(children));
			if entry.bounds != bounds {
				entry.bounds = bounds;
				self.diffs.push((id, Some(SceneNodeDiff::Bounds(bounds))));
			}
			self.groups.place(id, entry, &mut self.diffs, allocator);
			next = entry.parent;
		}
	}

	/// The `children` are all nodes that are directly in it, they stay with their source.
	pub(super) fn store(&mut self, id: SceneNodeId, entry: SceneNodeEntry, children: impl IntoIterator<Item = (SceneNodeId, SceneNodeEntry)>, allocator: &mut SceneNodeAllocator) {
		for (child, child_entry) in children {
			let child_entry = self.nodes.get(&child).map_or(Some(child_entry), |node| node.entry);
			let Some(child_entry) = child_entry.filter(|entry| entry.parent == Some(id)) else { continue };
			self.groups.place(child, &child_entry, &mut self.diffs, allocator);
		}
		self.insert(id, entry, allocator);
	}

	/// The nodes are passed one after the other, so an ancestor can have older data that has it inside of the node. That one
	/// has no parent then, until it is passed too.
	pub(super) fn insert(&mut self, id: SceneNodeId, entry: SceneNodeEntry, allocator: &mut SceneNodeAllocator) {
		self.nodes.insert(id, StoredNode { entry: Some(entry), own_bounds: entry.bounds, outdated: false });
		if self.ancestors(id).any(|ancestor| ancestor == id) {
			let is_older = |id: &SceneNodeId| self.awaited.contains_key(id) || self.nodes[id].outdated;
			let older = self.ancestors(id).take_while(|&ancestor| ancestor != id).find(is_older).unwrap_or(id);
			let transform = self.nodes[&older].entry.expect("It is a parent").transform;
			self.apply(older, Edit::Parent(None, transform), allocator);
		}
		self.update_bounds(Some(id), allocator);
	}

	fn ancestors(&self, id: SceneNodeId) -> impl Iterator<Item = SceneNodeId> {
		let parent = |id: SceneNodeId| self.nodes.get(&id)?.entry?.parent;
		std::iter::successors(parent(id), move |&id| parent(id))
	}

	pub(super) fn delete_node(&mut self, id: SceneNodeId, allocator: &mut SceneNodeAllocator) {
		self.groups.remove(id, &mut self.diffs, allocator);
		let Some(node) = self.nodes.get_mut(&id) else { return };
		node.entry = None;
		self.diffs.push((id, None));
		for child in self.groups.children(id) { self.delete_node(child, allocator); }
	}

	pub(super) fn apply(&mut self, id: SceneNodeId, edit: Edit, allocator: &mut SceneNodeAllocator) {
		let Some(StoredNode { entry: Some(entry), .. }) = self.nodes.get_mut(&id) else { return };
		let previous_parent = entry.parent;
		match edit {
			Edit::Transform(transform) => {
				entry.transform = transform;
				self.diffs.push((id, Some(SceneNodeDiff::Transform(transform))));
			}
			Edit::Parent(parent, transform) => {
				(entry.parent, entry.transform) = (parent, transform);
				self.diffs.extend([(id, Some(SceneNodeDiff::Parent(parent))), (id, Some(SceneNodeDiff::Transform(transform)))]);
			}
			Edit::Delete => self.delete_node(id, allocator),
		}
		self.update_bounds(Some(id), allocator);
		self.update_bounds(previous_parent, allocator);
	}

	/// The children of other sources can still change, like when terrain under them is edited.
	pub(super) fn follow_children(&mut self, foreign: &ForeignNodes, scene: &SceneNodes, allocator: &mut SceneNodeAllocator) {
		for id in foreign.iter_known() {
			if self.nodes.contains_key(&id) { continue; }
			let Some(Some(parent)) = self.groups.parent(id) else { continue };
			let Some(data) = scene.data(id) else { continue };
			match data.filter(|entry| entry.parent == Some(parent)) {
				Some(entry) => self.groups.place(id, &entry, &mut self.diffs, allocator),
				None => self.groups.remove(id, &mut self.diffs, allocator),
			}
			self.update_bounds(Some(parent), allocator);
		}
	}
}
