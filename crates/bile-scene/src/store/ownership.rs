use bevy::prelude::*;
use bile_data::{
	DirtyState, ParamId, StateTick,
	dyn_system_params::DynParam,
	simple::{
		api as simple_api,
		ownership::{DynOwnershipFulfillerParams, OwnershipFulfillerAPI, OwnershipFulfillerParams, OwnershipTaker},
	},
};
use rustc_hash::FxHashSet;
use smallvec::SmallVec;

use crate::{SceneNodeAllocator, SceneNodeData, SceneNodeId, SceneNodeRequest, SceneNodes, source::as_of_now};
use super::{ChildrenList, GivenNode, SceneStore, foreign::{ForeignChildren, ForeignNodes}, search::{ListedNodes, Needed, Search}};

// ============================ Taking ============================

/// Not in [`PropagateDirty`](bile_data::BileDataSystemSet::PropagateDirty), so that both sources dirtied the lists for the same requests.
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
	// From the previous owners, ForeignNodes gets the answers
	let now = as_of_now(&tick);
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
			(is_parent_stored && store.are_passed(&scene, id, node_children)).then_some((id, entry, node_children))
		}).collect();
		let Some(entries) = entries else { continue }; // was dirtied just now, the edit is still there to try it again
		store.continue_lists(&entries.iter().map(|&(id, entry, _)| (id, entry.parent)).collect::<Vec<_>>(), &scene, foreign, children);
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
	/// The other source has listed the nodes that are taken, here with their parents, and what is in them. The store lists the
	/// same from now on.
	fn continue_lists(&mut self, taken: &[(SceneNodeId, Option<SceneNodeId>)], scene: &SceneNodes, foreign: &ForeignNodes, children: &ForeignChildren) {
		let mut lists = std::mem::take(&mut self.lists);
		let requests: Vec<SceneNodeRequest> = lists.iter().map(|(_, list)| list.request).collect();
		for (_, list) in lists.iter_mut() {
			let mut visited = Needed { nodes: taken.iter().map(|&(id, _)| id).collect(), ..default() };
			let mut search = Search {
				store: self, scene, foreign, children, all_requests: &requests, request: list.request, listed_groups: &FxHashSet::default(),
				needed: &mut visited, found: ListedNodes::default(), complete: true,
			};
			for &(id, _) in taken.iter().filter(|(_, parent)| parent.is_none()) { search.visit_node(id, None, &Transform::IDENTITY); }
			let (found, complete) = (search.found, search.complete);
			match &mut list.listed {
				Some(listed) if complete && !visited.nodes.iter().any(|&id| self.is_dirty(scene, id)) => listed.extend(found),
				_ => list.outdated = true, // the other source can have listed something else, or passed the node already
			}
		}
		self.lists = lists;
	}

	/// Everything that reads the `children` keeps them, and gets the diffs from the store from now on.
	fn continue_children_list(&mut self, param_id: ParamId, id: SceneNodeId, children: &[SceneNodeId]) {
		let list = self.children_lists.get_or_insert_with(param_id, || ChildrenList {
			id, allowed_ticks: SmallVec::new(), unanswered: SmallVec::new(), listed: FxHashSet::default(), dirty_state: DirtyState::UpToDate,
		});
		if !list.allowed_ticks.contains(&DirtyState::UpToDate) { list.allowed_ticks.push(DirtyState::UpToDate); }
		list.listed = children.iter().copied().collect();
		list.dirty_state = DirtyState::UpToDate;
	}

	/// The nodes that the previous owners have passed can be edited from now on. If one `failed`, then what the store knew of
	/// the node when it took it is the newest that there is.
	pub(super) fn finish_taking(&mut self, scene: &SceneNodes, failed: &[SceneNodeId], allocator: &mut SceneNodeAllocator) {
		let passed = |id, awaited| scene.get(id).filter(|&(dirty_state, _)| dirty_state >= awaited).map(|(_, entry)| entry);
		for node in &mut self.given {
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
				None => self.nodes.get_mut(&id).expect("It was awaited").outdated = true,
			}
		}
	}
}

// ============================ Giving ============================

pub(super) struct StoreOwnershipParams;

impl DynParam<OwnershipFulfillerParams<SceneNodeData>> for StoreOwnershipParams {
	type Param = ResMut<'static, SceneNodeAllocator>;
}

impl OwnershipFulfillerAPI<SceneNodeData> for SceneStore {
	fn lose_ownership(
		&mut self,
		ownership_params: &mut DynOwnershipFulfillerParams<SceneNodeData>,
		params: &[SceneNodeId],
		earliest: u64,
	) -> SmallVec<[ParamId; 4]> {
		let mut allocator = ownership_params.get::<StoreOwnershipParams>();
		let dirty_state = DirtyState::Dirty { tick: earliest };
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
					self.given.push(GivenNode { id, param_id, entry: node.entry, dirty_state, awaited });
				}
			}
			for (_, list) in self.children_lists.iter_mut().filter(|(_, list)| list.id == id) { list.dirty_state = dirty_state; }
			for (_, list) in self.lists.iter_mut() {
				if let Some(listed) = &mut list.listed {
					listed.retain(|_, root| *root != id);
					list.outdated |= self.groups.around(id).any(|key| listed.contains_key(&self.groups.group(key).id));
				}
				if !list.unanswered.is_empty() { list.given = Some((id, dirty_state)); }
			}
			// The new source lists what is in it, and it too if it is not in a stored node
			for child in self.groups.children(id) { self.groups.remove(child, &mut self.diffs, &mut allocator); }
			if self.groups.parent(id) == Some(None) { self.groups.remove(id, &mut self.diffs, &mut allocator); }
			self.changed = true;
		}
		requested
	}
}
