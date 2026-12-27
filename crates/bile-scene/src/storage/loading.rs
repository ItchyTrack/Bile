use bevy::prelude::*;
use bile_data::{
	DirtyState, ParamId, StateTick,
	simple::api::{CancelArgs, DynStorageRequesterParams, StorageRequestArgs, StorageRequesterAPI},
};
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::{NodeBounds, SceneNodeData, SceneNodeEntry, SceneNodeId, UnloadedNode, loader::{LoaderNodes, LoaderWants}, source::as_of_now};
use super::{Entry, Location, NodeQuery, SceneStorage, read_node};

// ============================ Wanting ============================

impl SceneStorage {
	/// Has to be called when a loader wants other nodes.
	pub(crate) fn wants_changed(&mut self) {
		self.moved = true;
		self.unsatisfied = true;
	}

	/// What the loaders want, and what is in the world until it is unloaded. The ancestors of these are wanted too.
	fn wanted_nodes(&self, loaders: &Query<&LoaderWants>) -> Vec<SceneNodeId> {
		let in_world = self.entries.iter().filter(|(_, entry)| entry.node.is_some()).filter_map(|(param_id, _)| self.params.get(param_id).copied());
		loaders.iter().flat_map(LoaderWants::iter).chain(in_world).collect()
	}
}

pub(super) fn cancel_unwanted(
	mut storage: ResMut<SceneStorage>,
	mut storage_params: DynStorageRequesterParams<SceneNodeData>,
	loaders: Query<&LoaderWants>,
	nodes: NodeQuery,
) {
	if !storage.unsatisfied { return; }
	let storage = &mut *storage;
	let mut wanted = FxHashSet::default();
	for id in storage.wanted_nodes(&loaders) {
		let mut next = Some(id);
		while let Some(id) = next && wanted.insert(id) {
			next = storage.data(id, &nodes).flatten().and_then(|entry| entry.parent);
		}
	}
	let cancels: SmallVec<[CancelArgs; 8]> = storage.entries.iter()
		.filter(|&(param_id, entry)| entry.requesters.get(&storage.entity).is_some() && storage.params.get(param_id).is_some_and(|id| !wanted.contains(id)))
		.map(|(param_id, _)| CancelArgs { param_id, latest: DirtyState::UpToDate, oldest: None })
		.collect();
	if !cancels.is_empty() { storage.cancel(&mut storage_params, storage.entity, &cancels); }
}

pub(super) fn request_wanted(
	mut storage: ResMut<SceneStorage>,
	mut storage_params: DynStorageRequesterParams<SceneNodeData>,
	loaders: Query<&LoaderWants>,
	nodes: NodeQuery,
	tick: Res<StateTick>,
) {
	if !std::mem::take(&mut storage.unsatisfied) { return; }
	let storage = &mut *storage;
	let mut wanted = FxHashSet::default();
	let mut next = storage.wanted_nodes(&loaders);
	while !next.is_empty() {
		next.retain(|&id| wanted.insert(id));
		let missing: Vec<SceneNodeId> = next.iter().copied().filter(|&id| !storage.is_requested(id)).collect();
		let requests: Vec<_> = missing.iter().map(|id| StorageRequestArgs { params: id, allowed_tick: as_of_now(&tick) }).collect();
		if !requests.is_empty() {
			let answers = storage.request(&mut storage_params, storage.entity, &requests);
			storage.moved |= answers.iter().any(|(_, answer)| answer.is_some());
			storage.unsatisfied |= answers.iter().any(|&(_, answer)| answer.is_some_and(|(_, dirty_state)| dirty_state != DirtyState::UpToDate));
		}
		next = next.into_iter().filter_map(|id| storage.data(id, &nodes)??.parent).collect();
	}
}

impl SceneStorage {
	/// If the loaders have the newest data of the node, or wait for it.
	fn is_requested(&self, id: SceneNodeId) -> bool {
		let Some(entry) = self.entry(id) else { return false };
		let Some((waiting, _)) = entry.requesters.get(&self.entity) else { return false };
		!waiting.is_empty() || matches!(entry.stored_data, Some((_, DirtyState::UpToDate, _)))
	}
}

// ============================ Loading ============================

/// Moves nodes from the column into the world.
struct Loading<'a, 'w, 's> {
	storage: &'a mut SceneStorage,
	commands: Commands<'w, 's>,
	nodes: &'a NodeQuery<'w, 's>,
	/// What these do not cover anymore might not be loaded yet, so they only grow and stay unloaded. Nothing is known about
	/// the listed nodes that are not there yet, so any of them can be what is missing.
	incomplete: FxHashSet<SceneNodeId>,
	/// The entities, with what they show now. `None` if it can not be loaded yet.
	loaded: FxHashMap<SceneNodeId, Option<(Entity, SceneNodeEntry)>>,
}

impl Loading<'_, '_, '_> {
	/// Loads the node and its ancestors, the data of all of them has to be there.
	fn load(&mut self, id: SceneNodeId) -> Option<(Entity, SceneNodeEntry)> {
		if let Some(&loaded) = self.loaded.get(&id) { return loaded; }
		let loaded = self.load_node(id);
		self.loaded.insert(id, loaded);
		loaded
	}

	fn load_node(&mut self, id: SceneNodeId) -> Option<(Entity, SceneNodeEntry)> {
		let data = self.storage.data(id, self.nodes)??;
		let parent = match data.parent {
			// An unloaded node has no children
			Some(parent) => Some(self.load(parent).filter(|(_, parent)| !parent.unloaded)?.0),
			None => None,
		};
		let param_id = self.storage.params.id(&id)?;
		let Entry { node, stored_data: Some((location, ..)), .. } = self.storage.entries.get_mut(param_id)? else { return None };
		let Some(entity) = *node else {
			let mut entity = self.commands.spawn((id, data.transform, NodeBounds::new(data.bounds)));
			if let Some(parent) = parent { entity.insert(ChildOf(parent)); }
			if data.unloaded { entity.insert(UnloadedNode); }
			(*node, *location) = (Some(entity.id()), Location::Node);
			return Some((entity.id(), data));
		};
		if matches!(location, Location::Node) { return Some((entity, data)); }

		let previous = read_node(self.nodes, entity);
		let mut shown = data;
		if self.incomplete.contains(&id) {
			(shown.bounds, shown.unloaded) = (previous.bounds.union(data.bounds), previous.unloaded);
		}
		let mut commands = self.commands.entity(entity);
		if shown.parent != previous.parent {
			match parent {
				Some(parent) => commands.insert(ChildOf(parent)),
				None => commands.remove::<ChildOf>(),
			};
		}
		if shown.transform != previous.transform { commands.insert(shown.transform); }
		if shown.bounds != previous.bounds { commands.insert(NodeBounds::new(shown.bounds)); }
		if shown.unloaded != previous.unloaded {
			if shown.unloaded { commands.insert(UnloadedNode) } else { commands.remove::<UnloadedNode>() };
		}
		if shown == data { *location = Location::Node; }
		Some((entity, shown))
	}

	/// Adds the node if it is in the world. If it still is where it was before, then also what it is in there.
	fn keep(&self, id: SceneNodeId, kept: &mut FxHashSet<SceneNodeId>) {
		let Some(mut node) = self.storage.entry(id).and_then(|entry| entry.node) else { return };
		let mut next = id;
		while kept.insert(next) && self.loaded.get(&next).is_none_or(Option::is_none) {
			let Ok((.., Some(parent), _)) = self.nodes.get(node) else { return };
			node = parent.parent();
			next = *self.nodes.get(node).expect("Loaded nodes are only in loaded nodes").0;
		}
	}
}

/// Loads every node as soon as its data is there. Unloads only when everything that the loader wants is loaded, so
/// there is always something in place of a node that was split up.
pub(super) fn load_nodes(commands: Commands, mut storage: ResMut<SceneStorage>, nodes: NodeQuery, mut loaders: Query<(&LoaderWants, &mut LoaderNodes)>) {
	if !std::mem::take(&mut storage.moved) { return; }
	let mut loading = Loading { storage: &mut storage, commands, nodes: &nodes, incomplete: FxHashSet::default(), loaded: FxHashMap::default() };
	let mut found: Vec<FxHashSet<SceneNodeId>> = Vec::new(); // for each loader
	let mut loadable: FxHashSet<SceneNodeId> = FxHashSet::default();
	for (wants, loader_nodes) in &loaders {
		let mut found_nodes = FxHashSet::default();
		let mut is_complete = !wants.incomplete;
		let mut can_uncover = wants.incomplete;
		for id in wants.iter() {
			match loading.storage.with_ancestors(id, &nodes) {
				Some(Some(ids)) => found_nodes.extend(ids),
				Some(None) => {} // deleted
				None => {
					is_complete = false;
					can_uncover |= wants.listed.contains(&id);
				}
			}
		}
		loadable.extend(&found_nodes);
		if !is_complete {
			for id in loader_nodes.iter() {
				let is_covering = || loading.storage.entry(id).and_then(|entry| entry.node).is_some_and(|node| read_node(&nodes, node).unloaded);
				match loading.storage.with_ancestors(id, &nodes) {
					Some(Some(ids)) => {
						loadable.extend(&ids);
						found_nodes.extend(ids);
					}
					Some(None) if !is_covering() => {} // deleted
					_ => { found_nodes.insert(id); }
				}
			}
			if can_uncover { loading.incomplete.extend(&found_nodes); }
		}
		found.push(found_nodes);
	}
	for id in loadable { loading.load(id); }

	let mut kept_by_any = FxHashSet::default();
	for ((_, mut loader_nodes), found_nodes) in loaders.iter_mut().zip(found) {
		let mut kept = FxHashSet::default();
		for id in found_nodes { loading.keep(id, &mut kept); }
		kept_by_any.extend(&kept);
		loader_nodes.set_if_neq(LoaderNodes(kept));
	}
	let Loading { storage, mut commands, .. } = loading;
	storage.unload_except(&mut commands, &nodes, &kept_by_any);
}

impl SceneStorage {
	/// Moves the data back to the column, for what else requests it. What changed parents is already in the new one, so it
	/// is not despawned with the old one.
	fn unload_except(&mut self, commands: &mut Commands, nodes: &NodeQuery, kept: &FxHashSet<SceneNodeId>) {
		let unloaded: Vec<ParamId> = self.entries.iter()
			.filter(|(param_id, entry)| entry.node.is_some() && self.params.get(*param_id).is_some_and(|id| !kept.contains(id)))
			.map(|(param_id, _)| param_id)
			.collect();
		for param_id in unloaded {
			let entry = self.entries.get_mut(param_id).expect("It was just found");
			let Some(node) = entry.node.take() else { continue };
			if let Some((location @ Location::Node, ..)) = &mut entry.stored_data { *location = Location::Column(Some(read_node(nodes, node))); }
			commands.entity(node).try_despawn();
			self.unsatisfied = true; // the request for it is cancelled next
		}
	}
}
