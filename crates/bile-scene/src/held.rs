use bevy::prelude::*;
use bile_data::{
	DirtyState, IdMap, ParamId, StateTick,
	simple::api::{CancelArgs, DirtyDataArgs, PassDataArgs, Requester, SimpleRequesterAPI, StorageRequestArgs},
};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{SceneNodeData, SceneNodeEntry, SceneNodeId, source::as_of_now};

/// Requests the data of nodes and of all their ancestors, from the sources that own them.
#[derive(Component, Default)]
pub(crate) struct HeldNodes {
	pub wanted: FxHashSet<SceneNodeId>, // without the ancestors
	nodes: FxHashMap<SceneNodeId, HeldNode>,
	by_param: IdMap<ParamId, SceneNodeId>,
}

struct HeldNode {
	param_id: ParamId,
	data: Option<Option<SceneNodeEntry>>, // None until it was passed
	requested: bool,
	stale: bool,
}

impl HeldNode {
	fn pass(&mut self, entry: Option<SceneNodeEntry>, dirty_state: DirtyState) {
		self.data = Some(entry);
		self.requested = false;
		self.stale = dirty_state != DirtyState::UpToDate;
	}
}

impl SimpleRequesterAPI<SceneNodeData> for HeldNodes {
	fn pass_data(&mut self, passed: &[PassDataArgs<'_, SceneNodeData>]) {
		for &PassDataArgs { param_id, dirty_state, data } in passed {
			let Some(node) = self.by_param.get(param_id).and_then(|id| self.nodes.get_mut(id)) else { continue };
			node.pass(*data, dirty_state);
		}
	}

	fn dirty_data(&mut self, dirtied: &[DirtyDataArgs<'_, SceneNodeData>]) {
		for &DirtyDataArgs { param_id, diff, .. } in dirtied {
			let Some(node) = self.by_param.get(param_id).and_then(|id| self.nodes.get_mut(id)) else { continue };
			if let (Some(&diff), Some(Some(entry))) = (diff, &mut node.data) { entry.apply(diff); }
			node.stale = true; // also with a diff, the storage keeps the diffs until it has new data
		}
	}
}

impl HeldNodes {
	/// The data of a wanted node or an ancestor. `Some(None)` if it was deleted, `None` if it is not known yet.
	pub fn data(&self, id: SceneNodeId) -> Option<Option<SceneNodeEntry>> {
		self.nodes.get(&id)?.data
	}

	pub fn entry(&self, id: SceneNodeId) -> Option<SceneNodeEntry> {
		self.data(id)?
	}

	pub fn param_id(&self, id: SceneNodeId) -> Option<ParamId> {
		self.nodes.get(&id).map(|node| node.param_id)
	}

	/// Where the node is in the world. `Some(None)` if it or an ancestor was deleted, `None` if it is not known yet.
	pub fn world_transform(&self, id: SceneNodeId) -> Option<Option<Transform>> {
		let mut world_transform = Transform::IDENTITY;
		let mut next = Some(id);
		// Ends if changes from different sources make a loop for a moment
		for _ in 0..self.nodes.len() {
			let Some(id) = next else { break };
			let Some(entry) = self.data(id)? else { return Some(None) };
			world_transform = entry.transform * world_transform;
			next = entry.parent;
		}
		next.is_none().then_some(Some(world_transform))
	}

	fn request(&mut self, requester: &mut Requester<SceneNodeData>, holder: Entity, id: SceneNodeId, allowed_tick: DirtyState) {
		if self.nodes.get(&id).is_some_and(|node| node.requested || !node.stale) { return; }
		for (param_id, data) in requester.request(holder, &[StorageRequestArgs { params: &id, allowed_tick }]) {
			self.by_param.insert(param_id, id);
			let node = self.nodes.entry(id).or_insert(HeldNode { param_id, data: None, requested: false, stale: false });
			(node.requested, node.stale) = (true, false);
			if let Some((entry, dirty_state)) = data { node.pass(entry, dirty_state); }
		}
	}
}

pub(crate) fn request_held_nodes(mut holders: Query<(Entity, &mut HeldNodes)>, mut requester: Requester<SceneNodeData>, tick: Res<StateTick>) {
	for (holder, mut held) in &mut holders {
		let held = &mut *held;
		let mut visited = FxHashSet::default();
		let mut queue: Vec<SceneNodeId> = held.wanted.iter().copied().collect();
		while let Some(id) = queue.pop() {
			if !visited.insert(id) { continue; }
			held.request(&mut requester, holder, id, as_of_now(&tick));
			queue.extend(held.entry(id).and_then(|entry| entry.parent));
		}
		let mut cancels = Vec::new();
		held.nodes.retain(|id, node| {
			if visited.contains(id) { return true; }
			held.by_param.remove(node.param_id);
			cancels.push(CancelArgs { param_id: node.param_id, latest: DirtyState::UpToDate, oldest: None });
			false
		});
		if !cancels.is_empty() { requester.cancel(holder, &cancels); }
	}
}
