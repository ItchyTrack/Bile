use bevy::prelude::*;
use bevy_trait_query::RegisterExt;
use bile_data::{
	BileDataSchedule, BileDataSystemSet, DirtyState,
	dyn_system_params::{DynParam, RegisterDynParam},
	simple::{
		api::{self as simple_api, SimpleFulfillerAPI},
		ownership::{
			api::{DataTransferer, DynOwnershipFulfillerParams, GainOwnershipArgs, OwnershipFulfillerAPI, OwnershipFulfillerParams, TransferArgs},
			storage::BileRegisterOwnershipFulfiller,
		},
	},
	streaming::{
		api as streaming_api,
		gather::{self, BileRegisterGather, ProducingNodeAPI},
	},
};
use bile_math::NonZeroRegion;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

mod foreign;
mod groups;

use crate::{
	NodeListings, NodeReaders, SceneChildrenData, SceneLoaderPlugin, SceneNodeAllocator, SceneNodeData, SceneNodeDiff, SceneNodeEntry, SceneNodeId,
	SceneNodeRequest, SceneNodes, SceneNodesData,
};
use self::foreign::{ForeignChildren, ForeignNodes, cancel_foreign_children, cancel_foreign_nodes, request_foreign_children, request_foreign_nodes};
use self::groups::{GroupKey, NodeGroups};

/// The source of the nodes that were edited. The nodes are only kept in memory.
///
/// An edit takes the ownership of the node from the source that had it, and of its ancestors because their bounds include
/// it. The nodes in a stored node stay with their source, the store only knows their ids and where they are.
///
/// Nodes are only transferred to the store by its edits, because it asks what is in them before.
#[derive(Component, Default)]
#[require(ForeignNodes, ForeignChildren)]
pub struct SceneStore {
	nodes: FxHashMap<SceneNodeId, StoredNode>,
	groups: NodeGroups, // the stored nodes and all their children, also those of other sources
	edits: Vec<(SceneNodeId, Edit)>, // those that change the same nodes are applied in order
	needed: Needed, // for the edits
	listings: NodeListings<SceneNodesData>,
	children: NodeListings<SceneChildrenData>,
	readers: NodeReaders,
	diffs: Diffs, // of the edits, and of the bounds and groups that changed with them
	given: FxHashMap<SceneNodeId, Option<SceneNodeEntry>>, // the new source still has to get the data
	changed: bool, // since the lists were updated
}

/// What the readers do not know yet. `None` if the node is gone.
type Diffs = Vec<(SceneNodeId, Option<SceneNodeDiff>)>;

struct StoredNode {
	entry: Option<SceneNodeEntry>, // None if it was deleted
	own_bounds: NonZeroRegion, // the ones it had when it was stored, the entry's also include where the children are now
	owned: bool, // false while waiting for ownership transfer from the other source
}

#[derive(Clone, Copy)]
enum Edit {
	Transform(Transform),
	Parent(Option<SceneNodeId>, Transform),
	Delete,
}

/// The nodes have to be in a source, and must not be unloaded.
impl SceneStore {
	/// The `transform` is relative to the parent. It can not have a scale.
	pub fn set_transform(&mut self, id: SceneNodeId, transform: Transform) {
		self.edits.push((id, Edit::Transform(transform)));
	}

	/// The `transform` is relative to the new parent, which must not be inside of the node.
	pub fn change_parent(&mut self, id: SceneNodeId, parent: Option<SceneNodeId>, transform: Transform) {
		self.edits.push((id, Edit::Parent(parent, transform)));
	}

	/// Also removes the children, except for those that changed parents before.
	pub fn delete(&mut self, id: SceneNodeId) {
		self.edits.push((id, Edit::Delete));
	}
}

// ============================ Nodes ============================

impl SceneStore {
	fn entry(&self, id: SceneNodeId) -> Option<SceneNodeEntry> {
		if let Some(node) = self.nodes.get(&id) { return node.entry; }
		let key = self.groups.key(id)?;
		Some(SceneNodeEntry { parent: key.parent, transform: Transform::IDENTITY, bounds: self.groups.group(key).bounds, unloaded: true })
	}

	/// Where a stored node is in the world, or what has no parent. `None` if it was deleted.
	fn world_transform(&self, id: Option<SceneNodeId>) -> Option<Transform> {
		let Some(id) = id else { return Some(Transform::IDENTITY) };
		let entry = self.nodes.get(&id)?.entry?;
		Some(self.world_transform(entry.parent)? * entry.transform)
	}

	/// Fits the bounds of the node and its ancestors to what is in them, and groups them by where they are.
	fn update_bounds(&mut self, id: Option<SceneNodeId>, allocator: &mut SceneNodeAllocator) {
		let mut next = id;
		while let Some(id) = next {
			let Some(StoredNode { entry: Some(entry), own_bounds, owned }) = self.nodes.get_mut(&id) else { return };
			let bounds = self.groups.bounds(id).map_or(*own_bounds, |children| own_bounds.union(children));
			if entry.bounds != bounds {
				entry.bounds = bounds;
				if *owned { self.diffs.push((id, Some(SceneNodeDiff::Bounds(bounds)))); }
			}
			self.groups.place(id, entry, &mut self.diffs, allocator);
			next = entry.parent;
		}
	}

	/// The `children` are all nodes that are directly in it, they stay with their source.
	fn store(&mut self, id: SceneNodeId, entry: SceneNodeEntry, children: impl IntoIterator<Item = (SceneNodeId, SceneNodeEntry)>, allocator: &mut SceneNodeAllocator) {
		for (child, child_entry) in children {
			let child_entry = self.nodes.get(&child).map_or(Some(child_entry), |node| node.entry);
			let Some(child_entry) = child_entry.filter(|entry| entry.parent == Some(id)) else { continue };
			self.groups.place(child, &child_entry, &mut self.diffs, allocator);
		}
		self.nodes.insert(id, StoredNode { entry: Some(entry), own_bounds: entry.bounds, owned: false });
		self.update_bounds(Some(id), allocator);
	}

	fn delete_node(&mut self, id: SceneNodeId, allocator: &mut SceneNodeAllocator) {
		self.groups.remove(id, &mut self.diffs, allocator);
		let Some(node) = self.nodes.get_mut(&id) else { return };
		node.entry = None;
		self.diffs.push((id, None));
		for child in self.groups.children(id) { self.delete_node(child, allocator); }
	}

	fn apply(&mut self, id: SceneNodeId, edit: Edit, allocator: &mut SceneNodeAllocator) {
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
	fn follow_children(&mut self, foreign: &ForeignNodes, scene: &SceneNodes, allocator: &mut SceneNodeAllocator) {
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

// ============================ Search ============================

/// What the store has to know from the other sources.
#[derive(Default)]
struct Needed {
	nodes: FxHashSet<SceneNodeId>,
	children: FxHashSet<SceneNodeId>,
}

/// Finds the nodes for a request, in the stored nodes and in what they have from other sources.
struct Search<'a> {
	store: &'a SceneStore,
	scene: &'a SceneNodes<'a, 'a>,
	foreign: &'a ForeignNodes,
	children: &'a ForeignChildren,
	all_requests: &'a [SceneNodeRequest],
	request: SceneNodeRequest,
	needed: &'a mut Needed,
	found: FxHashSet<SceneNodeId>,
	complete: bool, // false if something has to be known first
}

impl Search<'_> {
	/// If a request does not allow the unloaded node to be this large.
	fn is_split(&self, world_transform: &Transform, bounds: NonZeroRegion) -> bool {
		self.all_requests.iter().any(|request| request.max_size < bounds.size().max_element() && request.overlaps(world_transform, bounds))
	}

	/// What is in a stored node, or everything without a parent.
	fn visit_children(&mut self, parent: Option<SceneNodeId>, world_transform: &Transform) {
		let store = self.store;
		for key in store.groups.largest(parent) { self.visit_group(key, world_transform); }
	}

	fn visit_group(&mut self, key: GroupKey, world_transform: &Transform) {
		let store = self.store;
		let group = store.groups.group(key);
		if !self.request.overlaps(world_transform, group.bounds) { return; }
		if !self.is_split(world_transform, group.bounds) {
			match store.groups.only_unloaded(key) {
				Some(id) => self.visit_node(id, world_transform),
				None => { self.found.insert(group.id); }
			}
			return;
		}
		for &id in &group.nodes { self.visit_node(id, world_transform); }
		for key in store.groups.smaller(key) { self.visit_group(key, world_transform); }
	}

	fn visit_node(&mut self, id: SceneNodeId, parent_transform: &Transform) {
		if let Some(node) = self.store.nodes.get(&id) {
			let Some(entry) = node.entry else { return };
			let world_transform = *parent_transform * entry.transform;
			if !self.request.overlaps(&world_transform, entry.bounds) { return; }
			self.found.insert(id);
			// Those of other sources can have moved while nothing followed them
			for child in self.store.groups.children(id) {
				if self.store.nodes.contains_key(&child) { continue; }
				self.needed.nodes.insert(child);
				self.complete &= self.foreign.is_known(child);
			}
			self.visit_children(Some(id), &world_transform);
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
		if !is_split { self.found.insert(id); }
		if !is_split && entry.unloaded { return; }
		self.needed.children.insert(id);
		let Some(children) = self.children.get(id) else {
			self.complete = false;
			return;
		};
		// An unloaded node is replaced by what is in it, that has the same parent
		let children_transform = if entry.unloaded { parent_transform } else { &world_transform };
		for &child in children { self.visit_node(child, children_transform); }
	}
}

// ============================ Edits ============================

/// If the nodes that an edit changes are stored.
enum Preparation {
	Unknown, // which nodes it changes
	Waiting,
	Missing(Vec<(SceneNodeId, SceneNodeEntry)>),
	Done,
	Impossible(&'static str),
}

/// The parents that the nodes have after the edits that were not applied yet.
type ChangedParents = FxHashMap<SceneNodeId, Option<SceneNodeId>>;

impl SceneStore {
	fn prepare(
		&self,
		needed: &mut Needed,
		scene: &SceneNodes,
		foreign: &ForeignNodes,
		children: &ForeignChildren,
		changed_parents: &ChangedParents,
		changes: &mut FxHashSet<SceneNodeId>,
		(id, edit): (SceneNodeId, Edit),
	) -> Preparation {
		let mut waiting = false;
		let mut missing: Vec<(SceneNodeId, SceneNodeEntry)> = Vec::new();
		if let Edit::Transform(transform) | Edit::Parent(_, transform) = edit && !transform.scale.abs_diff_eq(Vec3::ONE, 1e-5) {
			return Preparation::Impossible("scene nodes are not scaled");
		}
		let new_parent = if let Edit::Parent(parent, _) = edit { parent } else { None };
		for (start, is_new_parent) in [(Some(id), false), (new_parent, true)] {
			let mut next = start;
			let mut visited = FxHashSet::default();
			while let Some(ancestor) = next {
				if !visited.insert(ancestor) || (is_new_parent && ancestor == id) { return Preparation::Impossible("it would be inside of itself"); }
				changes.insert(ancestor);
				let stored = self.nodes.get(&ancestor);
				if stored.is_none() { needed.nodes.insert(ancestor); }
				let entry = match stored {
					Some(node) => {
						waiting |= !node.owned;
						node.entry
					}
					None => match scene.data(ancestor) {
						Some(data) => data,
						None => return Preparation::Unknown,
					},
				};
				let Some(entry) = entry else { return Preparation::Impossible("it was deleted") };
				if entry.unloaded { return Preparation::Impossible("it is unloaded"); }
				if stored.is_none() && !missing.iter().any(|&(id, _)| id == ancestor) { missing.push((ancestor, entry)); }
				next = changed_parents.get(&ancestor).copied().unwrap_or(entry.parent);
			}
		}
		if missing.is_empty() { return if waiting { Preparation::Waiting } else { Preparation::Done }; }

		// Everything that the store lists from then on has to be known, or it would be missing for a moment
		for &(id, _) in &missing {
			needed.children.insert(id);
			let Some(children) = children.get(id) else {
				waiting = true;
				continue;
			};
			needed.nodes.extend(children);
			waiting |= children.iter().any(|&child| scene.data(child).is_none());
		}
		let requests: Vec<SceneNodeRequest> = self.listings.requests().copied().collect();
		for &(id, entry) in &missing {
			let Some(parent_transform) = self.world_transform(entry.parent) else { continue }; // found from the parent, which is missing too
			for &request in &requests {
				let mut search = Search {
					store: self, scene, foreign, children, all_requests: &requests, request, needed: &mut *needed, found: FxHashSet::default(), complete: true,
				};
				search.visit_node(id, &parent_transform);
				waiting |= !search.complete;
			}
		}
		if waiting { return Preparation::Waiting; }
		Preparation::Missing(missing)
	}
}

fn apply_edits(
	mut params: ParamSet<(
		(Single<(Entity, &mut SceneStore, &mut ForeignNodes, &mut ForeignChildren)>, SceneNodes, ResMut<SceneNodeAllocator>),
		DataTransferer<SceneNodeData>,
	)>,
) {
	let (store, scene, mut allocator) = params.p0();
	let (store_entity, mut store, mut foreign, mut children) = store.into_inner();
	let store = &mut *store;
	if std::mem::take(&mut foreign.changed) {
		store.follow_children(&foreign, &scene, &mut allocator);
		store.changed = true;
	}
	store.changed |= std::mem::take(&mut children.changed) | !store.edits.is_empty();

	let mut transfers = Vec::new();
	let mut needed = Needed::default();
	let mut changed_parents = ChangedParents::default();
	let mut waiting: Option<FxHashSet<SceneNodeId>> = Some(FxHashSet::default()); // what the edits that wait change, None if not known
	for (id, edit) in std::mem::take(&mut store.edits) {
		let mut changes = FxHashSet::default();
		let preparation = store.prepare(&mut needed, &scene, &foreign, &children, &changed_parents, &mut changes, (id, edit));
		let is_next = waiting.as_ref().is_some_and(|waiting| waiting.is_disjoint(&changes));
		match preparation {
			Preparation::Done if is_next => {
				store.apply(id, edit, &mut allocator);
				continue;
			}
			Preparation::Impossible(reason) if is_next => {
				warn!("{id:?} can not be edited, {reason}");
				continue;
			}
			Preparation::Unknown | Preparation::Impossible(_) => waiting = None,
			Preparation::Missing(missing) => {
				for (id, entry) in missing {
					let children = children.get(id).unwrap_or_default();
					store.store(id, entry, children.iter().filter_map(|&child| Some((child, scene.data(child)??))), &mut allocator);
					transfers.push(TransferArgs { to: store_entity, params: id });
				}
			}
			Preparation::Waiting | Preparation::Done => {}
		}
		if let Some(waiting) = &mut waiting { waiting.extend(changes); }
		if let Edit::Parent(parent, _) = edit { changed_parents.insert(id, parent); }
		store.edits.push((id, edit));
	}
	store.needed = needed;
	if !transfers.is_empty() { params.p1().transfer(&mut transfers); }
}

// ============================ Source ============================

impl ProducingNodeAPI<SceneNodesData> for SceneStore {
	fn request(&mut self, requests: &[streaming_api::RequestArgs<SceneNodesData>]) {
		self.listings.request(requests);
	}

	fn cancel(&mut self, cancels: &[streaming_api::CancelArgs]) {
		self.listings.cancel(cancels);
	}
}

impl ProducingNodeAPI<SceneChildrenData> for SceneStore {
	fn request(&mut self, requests: &[streaming_api::RequestArgs<SceneChildrenData>]) {
		self.children.request(requests);
	}

	fn cancel(&mut self, cancels: &[streaming_api::CancelArgs]) {
		self.children.cancel(cancels);
	}
}

impl SimpleFulfillerAPI<SceneNodeData> for SceneStore {
	fn cost(&self, requests: &[simple_api::CostArgs<'_, SceneNodeData>]) -> SmallVec<[Option<f32>; 4]> {
		let is_owned = |id: SceneNodeId| match self.nodes.get(&id) {
			Some(node) => node.owned,
			None => self.groups.key(id).is_some() || self.readers.contains(id), // of a group that is gone
		};
		requests.iter().map(|request| is_owned(*request.params).then_some(1.0)).collect()
	}

	fn request(&mut self, requests: &mut Vec<simple_api::RequestArgs<SceneNodeData>>) {
		self.readers.request(requests);
	}

	fn cancel(&mut self, cancels: &[simple_api::CancelArgs]) {
		self.readers.cancel(cancels);
	}
}

struct StoreOwnershipParams;

impl DynParam<OwnershipFulfillerParams<SceneNodeData>> for StoreOwnershipParams {
	type Param = ResMut<'static, SceneNodeAllocator>;
}

impl OwnershipFulfillerAPI<SceneNodeData> for SceneStore {
	fn lose_ownership(&mut self, ownership_params: &mut DynOwnershipFulfillerParams<SceneNodeData>, params: &[&SceneNodeId]) {
		let mut allocator = ownership_params.get::<StoreOwnershipParams>();
		self.readers.give(params);
		for &&id in params {
			let Some(node) = self.nodes.remove(&id) else { continue };
			self.given.insert(id, node.entry);
			// The new source lists what is in it, and it too if it is not in a stored node
			for child in self.groups.children(id) { self.groups.remove(child, &mut self.diffs, &mut allocator); }
			if self.groups.parent(id) == Some(None) { self.groups.remove(id, &mut self.diffs, &mut allocator); }
		}
		self.changed = true;
	}

	fn gain_ownership(&mut self, ownership_params: &mut DynOwnershipFulfillerParams<SceneNodeData>, gains: &mut Vec<GainOwnershipArgs<SceneNodeData>>) {
		let mut allocator = ownership_params.get::<StoreOwnershipParams>();
		for GainOwnershipArgs { param_id, params: id, data, .. } in gains.drain(..) {
			self.given.remove(&id);
			let node = self.nodes.get_mut(&id).expect("Nodes are only transferred to the store by its edits");
			node.owned = true;
			match data.flatten() {
				Some(entry) => {
					(node.entry, node.own_bounds) = (Some(entry), entry.bounds);
					self.update_bounds(Some(id), &mut allocator);
				}
				None => self.delete_node(id, &mut allocator),
			}
			if let Some(param_id) = param_id { self.readers.gain(id, param_id); }
		}
		self.changed = true;
	}
}

fn update_lists(
	store: Single<(&mut SceneStore, &mut ForeignNodes, &mut ForeignChildren)>,
	scene: SceneNodes,
	mut dirtier: gather::DataDirtier<SceneNodesData>,
) {
	let (mut store, mut foreign, mut children) = store.into_inner();
	if !store.changed && !store.listings.changed() { return; }

	let mut listings = std::mem::take(&mut store.listings);
	let mut needed = std::mem::take(&mut store.needed);
	let requests: Vec<SceneNodeRequest> = listings.requests().copied().collect();
	listings.update(&mut dirtier, |&request| {
		let mut search = Search {
			store: &store, scene: &scene, foreign: &foreign, children: &children, all_requests: &requests, request, needed: &mut needed,
			found: FxHashSet::default(), complete: true,
		};
		search.visit_children(None, &Transform::IDENTITY);
		search.complete.then_some(search.found)
	});
	store.listings = listings;
	(foreign.wanted, children.wanted) = (needed.nodes, needed.children);
}

fn update_children_lists(mut store: Single<&mut SceneStore>, mut dirtier: gather::DataDirtier<SceneChildrenData>) {
	if !store.changed && !store.children.changed() { return; }
	let mut listings = std::mem::take(&mut store.children);
	listings.update(&mut dirtier, |&id| Some(match store.groups.key(id) {
		Some(key) => store.groups.group(key).nodes.iter().copied()
			.chain(store.groups.smaller(key).map(|key| store.groups.group(key).id)).collect(),
		None if store.nodes.contains_key(&id) => store.groups.children(id).into_iter().collect(),
		None => FxHashSet::default(),
	}));
	store.children = listings;
}

fn dirty_nodes(mut store: Single<&mut SceneStore>, mut dirtier: simple_api::DataDirtier<SceneNodeData>) {
	store.changed = false;
	if store.diffs.is_empty() { return; }
	let diffs = std::mem::take(&mut store.diffs);
	let last_clean_tick = dirtier.current_tick();
	let dirtied: Vec<_> = diffs.iter()
		.filter_map(|(id, diff)| Some(simple_api::DirtyDataArgs { param_id: store.readers.param_id(*id)?, last_clean_tick, diff: diff.as_ref() }))
		.collect();
	if !dirtied.is_empty() { dirtier.mark_dirty(&dirtied); }
}

fn pass_stored(
	store: Single<(Entity, &mut SceneStore)>,
	mut lists: gather::DataPasser<SceneNodesData>,
	mut children_lists: gather::DataPasser<SceneChildrenData>,
	mut nodes: simple_api::DataPasser<SceneNodeData>,
) {
	let (entity, mut store) = store.into_inner();
	store.listings.answer(entity, &mut lists);
	store.children.answer(entity, &mut children_lists);
	let mut readers = std::mem::take(&mut store.readers);
	readers.answer(entity, &mut nodes, |id| {
		let data = store.given.remove(&id).unwrap_or_else(|| store.entry(id));
		Some((data, DirtyState::UpToDate))
	});
	store.readers = readers;
}

/// Adds a [`SceneStore`], so that nodes can be edited.
#[derive(Default)]
pub struct SceneStorePlugin;

impl Plugin for SceneStorePlugin {
	fn build(&self, app: &mut App) {
		if !app.is_plugin_added::<SceneLoaderPlugin>() {
			app.add_plugins(SceneLoaderPlugin);
		}
		app.register_producer_gather::<SceneNodesData, SceneStore>()
			.register_producer_gather::<SceneChildrenData, SceneStore>()
			.register_ownership_fulfiller::<SceneNodeData, SceneStore>()
			.register_dyn_param::<OwnershipFulfillerParams<SceneNodeData>, StoreOwnershipParams>()
			.register_component_as::<dyn streaming_api::RequesterAPI<SceneChildrenData>, ForeignChildren>()
			.register_component_as::<dyn simple_api::RequesterAPI<SceneNodeData>, ForeignNodes>()
			.add_systems(BileDataSchedule, (
				(apply_edits, update_lists, update_children_lists, dirty_nodes).chain().in_set(BileDataSystemSet::PropagateDirty),
				(cancel_foreign_nodes, cancel_foreign_children).in_set(BileDataSystemSet::Cancel),
				(request_foreign_nodes, request_foreign_children).in_set(BileDataSystemSet::Request),
				pass_stored.in_set(BileDataSystemSet::PassData),
			));
		app.world_mut().spawn((Name::new("SceneStore"), SceneStore::default()));
	}
}
