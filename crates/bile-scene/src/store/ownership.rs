use bevy::prelude::*;
use bile_data::{
	DirtyState, ParamId, StateTick,
	dyn_system_params::DynParam,
	simple::{
		api as simple_api,
		ownership::{DynOwnershipFulfillerParams, OwnershipFulfillerAPI, OwnershipFulfillerParams, OwnershipTaker},
	},
	setup::DirtiedTick,
};
use rustc_hash::FxHashSet;
use smallvec::SmallVec;

use crate::{SceneNodeAllocator, SceneNodeData, SceneNodeEntry, SceneNodeId, SceneNodeRequest, SceneNodes};
use super::{ChildrenList, LostNode, SceneStore, foreign::{ForeignChildren, ForeignNodes}, nodes::all_have_parent, search::{ListedNodes, Needed, Search}};

// ============================ Taking ============================

/// Runs after [`PropagateDirty`](bile_data::BileDataSystemSet::PropagateDirty), so that the previous owner and the store have both
/// updated their lists for the same requests, see [`SceneNodesData`](crate::SceneNodesData).
pub(super) fn take_nodes(
	mut params: ParamSet<(
		(Single<(Entity, &mut SceneStore, &ForeignNodes, &ForeignChildren)>, SceneNodes, ResMut<SceneNodeAllocator>),
		simple_api::Requester<SceneNodeData>,
		OwnershipTaker<SceneNodeData>,
	)>,
	tick: Res<StateTick>,
) {
	let (store, ..) = params.p0();
	let (store_entity, store, ..) = store.into_inner();
	let missing: FxHashSet<SceneNodeId> = store.missing.iter().flatten().copied().collect();
	if missing.is_empty() { return; }
	// Requested before the previous owners lose the nodes. finish_taking reads the answers from the storage
	let now = DirtyState::Dirty(tick.currently_clean_dirtied_tick());
	let requests: Vec<_> = missing.iter().map(|id| simple_api::StorageRequestArgs { params: id, allowed_tick: now }).collect();
	params.p1().request(store_entity, &requests);

	let (store, scene, mut allocator) = params.p0();
	let (_, mut store, foreign, children) = store.into_inner();
	let store = &mut *store;
	let mut taken = Vec::new();
	for mut missing in std::mem::take(&mut store.missing) {
		missing.retain(|id| !store.nodes.contains_key(id));
		let entries: Option<Vec<_>> = missing.iter().map(|&id| {
			let entry = scene.data(id)??;
			let is_parent_stored = entry.parent.is_none_or(|parent| missing.contains(&parent) || store.nodes.contains_key(&parent));
			let node_children = children.get(id)?;
			(is_parent_stored && all_have_parent(&scene, node_children, id)).then_some((id, entry, node_children))
		}).collect();
		let Some(entries) = entries else { continue }; // it changed after the edit was prepared, apply_edits prepares it again
		store.continue_lists(&entries, &scene, foreign, children);
		for (id, entry, node_children) in entries {
			if let Some(param_id) = children.param_id(id) { store.continue_children_list(param_id, id, node_children); }
			store.store(id, entry, node_children.iter().filter_map(|&child| Some((child, scene.data(child)??))), &mut allocator);
			store.awaited.insert(id, now);
			taken.push(id);
		}
	}
	if !taken.is_empty() { params.p2().take(store_entity, &taken); }
}

impl SceneStore {
	/// The previous owner listed the taken nodes without a parent and their descendants. The store lists the same from now on.
	fn continue_lists(&mut self, taken: &[(SceneNodeId, SceneNodeEntry, &[SceneNodeId])], scene: &SceneNodes, foreign: &ForeignNodes, children: &ForeignChildren) {
		let mut lists = std::mem::take(&mut self.lists);
		let requests: Vec<SceneNodeRequest> = lists.iter().map(|(_, list)| list.request).collect();
		for (_, list) in lists.iter_mut() {
			let mut visited = Needed { nodes: taken.iter().map(|&(id, ..)| id).collect(), ..default() };
			let mut search = Search {
				store: self, scene, foreign, children, all_requests: &requests, request: list.request, listed_groups: &FxHashSet::default(),
				needed: &mut visited, found: ListedNodes::default(), complete: true,
			};
			for &(id, ..) in taken.iter().filter(|(_, entry, _)| entry.parent.is_none()) { search.visit_node(id, None, &Transform::IDENTITY); }
			let (found, complete) = (search.found, search.complete);
			match &mut list.listed {
				Some(listed) if complete && !visited.nodes.iter().any(|&id| self.is_dirty(scene, id)) => listed.extend(found),
				_ => list.must_dirty = true, // it is not known what the previous owner has listed
			}
		}
		self.lists = lists;
	}

	/// The requesters keep the `children` that they have, and get the diffs from the store from now on.
	fn continue_children_list(&mut self, param_id: ParamId, id: SceneNodeId, children: &[SceneNodeId]) {
		let list = self.children_lists.get_or_insert_with(param_id, || ChildrenList {
			id, allowed_ticks: SmallVec::new(), unanswered: SmallVec::new(), listed: FxHashSet::default(), dirty_state: DirtyState::UpToDate,
		});
		if !list.allowed_ticks.contains(&DirtyState::UpToDate) { list.allowed_ticks.push(DirtyState::UpToDate); }
		list.listed = children.iter().copied().collect();
		list.dirty_state = DirtyState::UpToDate;
	}

	/// Stores the data that the previous owners have passed, so the nodes can be edited from now on. If a request `failed`, then
	/// the store keeps the data that it took the node with.
	pub(super) fn finish_taking(&mut self, scene: &SceneNodes, failed: &[SceneNodeId], allocator: &mut SceneNodeAllocator) {
		let passed = |id, awaited| scene.get(id).filter(|&(dirty_state, _)| dirty_state >= awaited).map(|(_, entry)| entry);
		for node in &mut self.lost {
			let entry = node.awaited.and_then(|awaited| passed(node.id, awaited));
			if entry.is_some() || failed.contains(&node.id) { node.awaited = None; }
			if let Some(entry) = entry { node.entry = entry; }
		}
		let taken: Vec<_> = self.awaited.iter()
			.map(|(&id, &awaited)| (id, passed(id, awaited)))
			.filter(|(id, entry)| entry.is_some() || failed.contains(id))
			.collect();
		for (id, entry) in taken {
			self.awaited.remove(&id);
			match entry {
				Some(Some(entry)) => self.insert(id, entry, allocator),
				Some(None) => self.delete_node(id, allocator),
				None => self.nodes.get_mut(&id).expect("It was awaited").passing_failed = true,
			}
		}
	}
}

// ============================ Losing ============================

pub(super) struct StoreOwnershipParams;

impl DynParam<OwnershipFulfillerParams<SceneNodeData>> for StoreOwnershipParams {
	type Param = ResMut<'static, SceneNodeAllocator>;
}

impl OwnershipFulfillerAPI<SceneNodeData> for SceneStore {
	fn lose_ownership(
		&mut self,
		ownership_params: &mut DynOwnershipFulfillerParams<SceneNodeData>,
		params: &[SceneNodeId],
		tick: DirtiedTick,
	) -> SmallVec<[ParamId; 4]> {
		let mut allocator = ownership_params.get::<StoreOwnershipParams>();
		let dirty_state = DirtyState::Dirty(tick);
		let mut requested = SmallVec::new();
		for &id in params {
			let Some(node) = self.nodes.remove(&id) else { continue };
			let awaited = self.awaited.remove(&id);
			if let Some(reader) = self.readers.remove(&id) {
				let param_id = reader.param_id;
				self.readers_by_param.remove(param_id);
				self.waiting.remove(&id);
				requested.push(param_id);
				if reader.waiting.iter().any(|allowed_tick| *allowed_tick <= dirty_state) {
					self.lost.push(LostNode { id, param_id, entry: node.entry, dirty_state, awaited });
				}
			}
			for (_, list) in self.children_lists.iter_mut().filter(|(_, list)| list.id == id) { list.dirty_state = dirty_state; }
			for (_, list) in self.lists.iter_mut() {
				if let Some(listed) = &mut list.listed {
					listed.retain(|_, root| *root != id);
					list.must_dirty |= self.groups.around(id).any(|key| listed.contains_key(&self.groups.group(key).id));
				}
				if !list.unanswered.is_empty() { list.lost = Some((id, dirty_state)); }
			}
			// Without the node the store does not need the places of its children. A stored parent still needs the place of the node
			// itself, and then the store still lists the node and its descendants. Without a parent the new source lists them.
			for child in self.groups.children(id) { self.groups.remove(child, &mut self.diffs, &mut allocator); }
			if self.groups.parent(id) == Some(None) { self.groups.remove(id, &mut self.diffs, &mut allocator); }
			self.changed = true;
		}
		requested
	}
}
