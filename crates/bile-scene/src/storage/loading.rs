use bevy::prelude::*;
use bile_components::storage::CancelIo;
use bile_data::{
	DirtyState,
	ParamId,
	StateTick,
	cancel_range::CancelRange,
	simple::{diff, fulfiller_api::{CancelArgs, CostRequests}},
};
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use super::{NodeQuery, SceneStorage, read_node};
use crate::{
	NodeBounds,
	SceneNodeData,
	SceneNodeEntry,
	SceneNodeId,
	UnloadedNode,
	loader::{LoaderNodes, LoaderWants},
};

// ============================ Wanting ============================

impl SceneStorage {
	/// Must be called when the nodes that a loader wants change.
	pub(crate) fn wants_changed(&mut self) {
		self.needs_loading = true;
		self.needs_requests = true;
	}

	/// The nodes that the loaders want, and all loaded nodes. This does not add their ancestors, they have to be requested too.
	fn wanted_nodes(&self, loaders: &Query<&LoaderWants>) -> Vec<SceneNodeId> {
		let in_world =
			self.core.entries.iter().filter(|(_, entry)| entry.extra.is_some()).filter_map(|(param_id, _)| self.core.params.get(param_id).copied());
		loaders.iter().flat_map(LoaderWants::iter).chain(in_world).collect()
	}
}

pub(super) fn cancel_unwanted(mut storage: ResMut<SceneStorage>, mut io: CancelIo<SceneNodeData>, loaders: Query<&LoaderWants>, nodes: NodeQuery) {
	let storage = &mut *storage;
	let mut wanted = FxHashSet::default();
	for id in storage.wanted_nodes(&loaders) {
		let mut next = Some(id);
		while let Some(id) = next && wanted.insert(id) {
			next = storage.data(id, &nodes).flatten().and_then(|entry| entry.parent);
		}
	}
	let cancels: SmallVec<[CancelArgs; 8]> = storage
		.core
		.entries
		.iter()
		.filter(|&(param_id, entry)| entry.requested_by(storage.entity) && storage.core.params.get(param_id).is_some_and(|id| !wanted.contains(id)))
		.map(|(param_id, _)| CancelArgs { param_id, range: CancelRange::ALL })
		.collect();
	for cancel in cancels {
		storage.core.cancel(&mut io, storage.entity, cancel);
	}
}

pub(super) fn request_wanted(
	mut storage: ResMut<SceneStorage>, mut costs: ResMut<CostRequests<SceneNodeData>>, mut diff_costs: ResMut<diff::CostRequests<SceneNodeData>>,
	loaders: Query<&LoaderWants>, nodes: NodeQuery, tick: Res<StateTick>,
) {
	storage.needs_requests = false;
	let storage = &mut *storage;
	let mut wanted = FxHashSet::default();
	let mut next = storage.wanted_nodes(&loaders);
	while !next.is_empty() {
		next.retain(|&id| wanted.insert(id));
		let missing: Vec<SceneNodeId> = next.iter().copied().filter(|&id| !storage.is_requested(id)).collect();
		for id in &missing {
			let (param_id, _) = storage.core.params.allocate(id);
			storage.core.request_internal(&mut costs, &mut diff_costs, storage.entity, param_id, DirtyState::Dirty(tick.currently_clean_dirtied_tick()));
			if let Some(stored) = storage.entry(*id).and_then(|e| e.stored.as_ref()) {
				storage.needs_requests |= stored.dirty_state != DirtyState::UpToDate;
				storage.needs_loading = true;
			}
		}
		next = next.into_iter().filter_map(|id| storage.data(id, &nodes)??.parent).collect();
	}
}

impl SceneStorage {
	/// If the storage has requested the node for the loaders, and the data is up to date or on its way.
	fn is_requested(&self, id: SceneNodeId) -> bool {
		let Some(entry) = self.entry(id) else { return false };
		entry.waiting(self.entity) || entry.requested_by(self.entity) && entry.stored.as_ref().is_some_and(|s| s.dirty_state == DirtyState::UpToDate)
	}
}

// ============================ Loading ============================

/// Loads nodes into the world.
struct Loading<'a, 'w, 's> {
	storage: &'a mut SceneStorage,
	commands: Commands<'w, 's>,
	nodes: &'a NodeQuery<'w, 's>,
	/// Nodes that do not shrink and do not change if they are unloaded for now. Not all wanted nodes are known, and one that is
	/// missing could be a node that they were split into.
	incomplete: FxHashSet<SceneNodeId>,
	/// The entity of each node with the data that it shows now, `None` if the node can not be loaded yet.
	loaded: FxHashMap<SceneNodeId, Option<(Entity, SceneNodeEntry)>>,
}

impl Loading<'_, '_, '_> {
	/// Loads the node after its ancestors. `None` if the node or an ancestor can not be loaded.
	fn load(&mut self, id: SceneNodeId) -> Option<(Entity, SceneNodeEntry)> {
		if let Some(&loaded) = self.loaded.get(&id) { return loaded; }
		let loaded = self.load_node(id);
		self.loaded.insert(id, loaded);
		loaded
	}

	fn load_node(&mut self, id: SceneNodeId) -> Option<(Entity, SceneNodeEntry)> {
		let data = self.storage.data(id, self.nodes)??;
		let parent = match data.parent {
			// An unloaded node can not have children
			Some(parent) => Some(self.load(parent).filter(|(_, parent)| !parent.unloaded)?.0),
			None => None,
		};
		let param_id = self.storage.core.params.id(&id)?;
		let entry = self.storage.core.entries.get_mut(param_id)?;
		let node = &mut entry.extra;
		let location = &mut entry.stored.as_mut()?.data;
		let Some(entity) = *node else {
			let mut entity = self.commands.spawn((id, data.transform, NodeBounds::new(data.bounds)));
			if let Some(parent) = parent { entity.insert(ChildOf(parent)); }
			if data.unloaded { entity.insert(UnloadedNode); }
			(*node, *location) = (Some(entity.id()), None);
			return Some((entity.id(), data));
		};
		if location.is_none() {
			return Some((entity, data));
		}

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
		if shown == data {
			*location = None;
		}
		Some((entity, shown))
	}

	/// Adds the node if it is loaded. If its new data could not be loaded, then it still has its old parent, so adds that too.
	fn keep(&self, id: SceneNodeId, kept: &mut FxHashSet<SceneNodeId>) {
		let Some(mut node) = self.storage.entry(id).and_then(|entry| entry.extra) else { return };
		let mut next = id;
		while kept.insert(next) && self.loaded.get(&next).is_none_or(Option::is_none) {
			let Ok((.., Some(parent), _)) = self.nodes.get(node) else { return };
			node = parent.parent();
			next = *self.nodes.get(node).expect("Loaded nodes are only in loaded nodes").0;
		}
	}
}

/// Loads every node as soon as its data and that of its ancestors is there. Other nodes are only unloaded when all nodes that
/// the loader wants can be loaded, so that there is no hole when an unloaded node is split. Deleted nodes do not have to wait,
/// unless they are unloaded nodes.
pub(super) fn load_nodes(commands: Commands, mut storage: ResMut<SceneStorage>, nodes: NodeQuery, mut loaders: Query<(&LoaderWants, &mut LoaderNodes)>) {
	storage.needs_loading = false;
	let mut loading = Loading { storage: &mut storage, commands, nodes: &nodes, incomplete: FxHashSet::default(), loaded: FxHashMap::default() };
	let mut found: Vec<FxHashSet<SceneNodeId>> = Vec::new(); // for each loader, the nodes that it keeps loaded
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
				let is_covering = || loading.storage.entry(id).and_then(|entry| entry.extra).is_some_and(|node| read_node(&nodes, node).unloaded);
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
	/// Moves the data back to the column, in case there are other requesters. Nodes that changed parents were already moved to the
	/// new parent, so they are not despawned with the old one.
	fn unload_except(&mut self, commands: &mut Commands, nodes: &NodeQuery, kept: &FxHashSet<SceneNodeId>) {
		let unloaded: Vec<ParamId> = self
			.core
			.entries
			.iter()
			.filter(|(param_id, entry)| entry.extra.is_some() && self.core.params.get(*param_id).is_some_and(|id| !kept.contains(id)))
			.map(|(param_id, _)| param_id)
			.collect();
		for param_id in unloaded {
			let entry = self.core.entries.get_mut(param_id).expect("It was just found");
			let Some(node) = entry.extra.take() else { continue };
			if let Some(stored) = &mut entry.stored
				&& stored.data.is_none()
			{
				stored.data = Some(Some(read_node(nodes, node)));
			}
			commands.entity(node).try_despawn();
			self.needs_requests = true; // so that cancel_unwanted cancels the request for it
		}
	}
}
