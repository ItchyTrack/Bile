use bevy::prelude::*;
use bile_math::NonZeroRegion;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{SceneNodeAllocator, SceneNodeDiff, SceneNodeEntry, SceneNodeId};
use super::Diffs;

/// Groups nodes with the same parent by their position, in a loose octree for each parent. Every group has a node id, so that
/// it can be listed as one unloaded node in place of the nodes in it.
#[derive(Default)]
pub(crate) struct NodeGroups {
	groups: FxHashMap<GroupKey, Group>,
	keys: FxHashMap<SceneNodeId, GroupKey>,
	places: FxHashMap<SceneNodeId, Place>,
}

#[derive(Clone, Copy, PartialEq)]
struct Place {
	key: GroupKey,
	bounds: NonZeroRegion, // relative to the parent
	unloaded: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct GroupKey {
	pub parent: Option<SceneNodeId>,
	level: u8,
	cell: IVec3, // contains the centers of the nodes, which are not larger than the cell
}

pub(crate) struct Group {
	pub id: SceneNodeId,
	/// The bounds of all nodes in the group and in smaller groups, relative to the parent.
	pub bounds: NonZeroRegion,
	/// Does not include the nodes in smaller groups.
	pub nodes: FxHashSet<SceneNodeId>,
}

impl GroupKey {
	const TOP_LEVEL: u8 = 31;

	fn new(parent: Option<SceneNodeId>, bounds: NonZeroRegion) -> Self {
		let size = bounds.size().max_element();
		let level = size.checked_next_power_of_two().map_or(Self::TOP_LEVEL, |size| (size.trailing_zeros() as u8).min(Self::TOP_LEVEL));
		Self { parent, level, cell: (bounds.min() + (bounds.size() / 2).as_ivec3()) >> level as i32 }
	}

	fn larger(self) -> Option<Self> {
		(self.level < Self::TOP_LEVEL).then(|| Self { level: self.level + 1, cell: self.cell >> 1, ..self })
	}

	fn smaller(self) -> impl Iterator<Item = Self> {
		let level = self.level.checked_sub(1);
		level.into_iter().flat_map(move |level| corners(self.cell * 2).map(move |cell| Self { level, cell, ..self }))
	}
}

fn corners(min: IVec3) -> impl Iterator<Item = IVec3> {
	(0..8).map(move |corner| min + IVec3::new(corner & 1, corner >> 1 & 1, corner >> 2))
}

impl NodeGroups {
	/// The largest groups of the children of the parent.
	pub fn largest(&self, parent: Option<SceneNodeId>) -> impl Iterator<Item = GroupKey> {
		corners(IVec3::NEG_ONE).map(move |cell| GroupKey { parent, level: GroupKey::TOP_LEVEL, cell }).filter(|key| self.groups.contains_key(key))
	}

	pub fn smaller(&self, key: GroupKey) -> impl Iterator<Item = GroupKey> {
		key.smaller().filter(|key| self.groups.contains_key(key))
	}

	pub fn group(&self, key: GroupKey) -> &Group {
		&self.groups[&key]
	}

	pub fn key(&self, group_id: SceneNodeId) -> Option<GroupKey> {
		self.keys.get(&group_id).copied()
	}

	/// The parent that the node was placed in.
	pub fn parent(&self, id: SceneNodeId) -> Option<Option<SceneNodeId>> {
		self.places.get(&id).map(|place| place.key.parent)
	}

	/// The groups that the node is in, from the smallest to the largest.
	pub fn around(&self, id: SceneNodeId) -> impl Iterator<Item = GroupKey> {
		std::iter::successors(self.places.get(&id).map(|place| place.key), |key| key.larger())
	}

	pub fn children(&self, parent: SceneNodeId) -> Vec<SceneNodeId> {
		let mut children = Vec::new();
		let mut queue: Vec<GroupKey> = self.largest(Some(parent)).collect();
		while let Some(key) = queue.pop() {
			children.extend(&self.group(key).nodes);
			queue.extend(self.smaller(key));
		}
		children
	}

	/// The bounds of all children of the parent.
	pub fn bounds(&self, parent: SceneNodeId) -> Option<NonZeroRegion> {
		self.largest(Some(parent)).map(|key| self.group(key).bounds).reduce(NonZeroRegion::union)
	}

	/// The only node in the group, if it is unloaded. It can be listed itself, the group is not needed as another unloaded node.
	pub fn only_unloaded(&self, mut key: GroupKey) -> Option<SceneNodeId> {
		loop {
			let mut smaller = self.smaller(key);
			let mut nodes = self.group(key).nodes.iter();
			match (nodes.next(), nodes.next(), smaller.next(), smaller.next()) {
				(Some(&id), None, None, None) => return self.places[&id].unloaded.then_some(id),
				(None, None, Some(only), None) => key = only,
				_ => return None,
			}
		}
	}

	/// Adds the node to the groups of its parent, or moves it there.
	pub fn place(&mut self, id: SceneNodeId, entry: &SceneNodeEntry, diffs: &mut Diffs, allocator: &mut SceneNodeAllocator) {
		let bounds = entry.bounds_in_parent();
		let place = Place { key: GroupKey::new(entry.parent, bounds), bounds, unloaded: entry.unloaded };
		let previous = self.places.insert(id, place);
		if previous == Some(place) { return; }
		self.groups.entry(place.key)
			.or_insert_with(|| Group { id: allocator.alloc(), bounds, nodes: FxHashSet::default() })
			.nodes.insert(id);
		self.update(place.key, diffs, allocator);
		// After it was added to the new group, so that the larger groups that contain both are not removed in between
		if let Some(previous) = previous && previous.key != place.key { self.remove_from_group(id, previous.key, diffs, allocator); }
	}

	pub fn remove(&mut self, id: SceneNodeId, diffs: &mut Diffs, allocator: &mut SceneNodeAllocator) {
		if let Some(place) = self.places.remove(&id) { self.remove_from_group(id, place.key, diffs, allocator); }
	}

	fn remove_from_group(&mut self, id: SceneNodeId, key: GroupKey, diffs: &mut Diffs, allocator: &mut SceneNodeAllocator) {
		if let Some(group) = self.groups.get_mut(&key) { group.nodes.remove(&id); }
		self.update(key, diffs, allocator);
	}

	/// Updates the bounds of the group and of the larger groups around it. Removes those that are empty.
	fn update(&mut self, key: GroupKey, diffs: &mut Diffs, allocator: &mut SceneNodeAllocator) {
		for key in std::iter::successors(Some(key), |key| key.larger()) {
			let nodes = self.groups.get(&key).into_iter().flat_map(|group| &group.nodes).map(|id| self.places[id].bounds);
			let bounds = nodes.chain(self.smaller(key).map(|key| self.groups[&key].bounds)).reduce(NonZeroRegion::union);
			let Some(bounds) = bounds else {
				if let Some(group) = self.groups.remove(&key) {
					self.keys.remove(&group.id);
					diffs.push((group.id, None));
					allocator.free(group.id);
				}
				continue;
			};
			let group = self.groups.entry(key).or_insert_with(|| Group { id: allocator.alloc(), bounds, nodes: FxHashSet::default() });
			if group.bounds != bounds {
				group.bounds = bounds;
				diffs.push((group.id, Some(SceneNodeDiff::Bounds(bounds))));
			}
			self.keys.insert(group.id, key);
		}
	}
}
