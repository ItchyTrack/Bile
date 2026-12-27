use bevy::prelude::*;
use bevy_trait_query::RegisterExt;
use bile_data::{
	BileDataSchedule, BileDataSystemSet, DirtyState, IdMap, ParamId, StateTick,
	cancel_range::in_cancel_range,
	dyn_system_params::{DynParam, RegisterDynParam},
	simple::{
		api::{self as simple_api, SimpleFulfillerAPI},
		ownership::{BileRegisterOwnershipFulfiller, DynOwnershipFulfillerParams, OwnershipFulfillerAPI, OwnershipFulfillerParams, OwnershipTaker},
	},
	streaming::{
		api::{self as streaming_api, StreamId},
		gather::{self, BileRegisterGather, ProducingNodeAPI},
	},
};
use bile_math::NonZeroRegion;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

mod foreign;
mod groups;

use crate::{
	SceneChildrenData, SceneLoaderPlugin, SceneNodeAllocator, SceneNodeData, SceneNodeDiff, SceneNodeEntry, SceneNodeId,
	SceneNodeRequest, SceneNodes, SceneNodesData, SceneNodesDiff, source::as_of_now,
};
use self::foreign::{ForeignChildren, ForeignNodes, cancel_foreign_children, cancel_foreign_nodes, request_foreign_children, request_foreign_nodes};
use self::groups::{GroupKey, NodeGroups};

/// The source of the nodes that were edited. The nodes are only kept in memory.
///
/// An edit takes the ownership of the node from the source that had it, and of its ancestors because their bounds include
/// it. The nodes in a stored node stay with their source, the store only knows their ids and where they are.
///
/// It asks what is in a node before it takes it, and applies the edits when the previous owner has passed the node.
#[derive(Component, Default)]
#[require(ForeignNodes, ForeignChildren)]
pub struct SceneStore {
	nodes: FxHashMap<SceneNodeId, StoredNode>,
	groups: NodeGroups, // the stored nodes and all their children, also those of other sources
	edits: Vec<(SceneNodeId, Edit)>, // those that change the same nodes are applied in order
	needed: Needed, // for the edits
	missing: Vec<Vec<SceneNodeId>>, // what has to be taken for each of the edits
	lists: IdMap<ParamId, NodesList>,
	children_lists: IdMap<ParamId, ChildrenList>,
	readers: FxHashMap<SceneNodeId, Reader>,
	readers_by_param: IdMap<ParamId, SceneNodeId>,
	waiting: FxHashSet<SceneNodeId>, // the nodes with readers that wait
	diffs: Diffs, // of the edits, and of the bounds and groups that changed with them
	awaited: FxHashMap<SceneNodeId, DirtyState>, // the stored nodes that the previous owner has to pass, at least this fresh
	given: Vec<GivenNode>,
	changed: bool, // since the lists were updated
	requests_changed: bool, // also since then, what one request splits is split for all of them
}

/// What the readers do not know yet. `None` if the node is gone.
type Diffs = Vec<(SceneNodeId, Option<SceneNodeDiff>)>;

struct StoredNode {
	entry: Option<SceneNodeEntry>, // None if it was deleted
	own_bounds: NonZeroRegion, // the ones it had when it was stored, the entry's also include where the children are now
	outdated: bool, // if the previous owner failed to pass it, the entry can be older than that of other nodes
}

/// A node that another source took, until it is passed for the requests from before that.
struct GivenNode {
	id: SceneNodeId,
	param_id: ParamId,
	entry: Option<SceneNodeEntry>,
	dirty_state: DirtyState, // since then it belongs to the other source
	awaited: Option<DirtyState>, // if it was taken again before the store got it
}

/// A request for [`SceneNodesData`].
struct NodesList {
	request: SceneNodeRequest,
	allowed_ticks: SmallVec<[DirtyState; 1]>, // what was not canceled
	unanswered: SmallVec<[StreamId; 1]>,
	listed: Option<ListedNodes>, // None if something has to be known first
	outdated: bool, // if it has to be requested again
	given: Option<(SceneNodeId, DirtyState)>, // to another source while a stream was not answered, it is passed as dirty
}

/// With the node that each of them is in, that has no parent.
type ListedNodes = FxHashMap<SceneNodeId, SceneNodeId>;

/// A request for [`SceneChildrenData`]. The ones for a node that is taken from another source are continued here.
struct ChildrenList {
	id: SceneNodeId,
	allowed_ticks: SmallVec<[DirtyState; 1]>, // what was not canceled
	unanswered: SmallVec<[StreamId; 1]>,
	listed: FxHashSet<SceneNodeId>,
	dirty_state: DirtyState, // of the answers, dirty since the node was given to another source
}

/// The requests for the [`SceneNodeData`] of a node.
struct Reader {
	param_id: ParamId,
	waiting: SmallVec<[DirtyState; 1]>,
	used: bool, // the data that was passed, until everything is canceled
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
			// Until all are passed they can be inside of each other, and it is done again after that
			if self.awaited.contains_key(&id) { return; }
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
	fn store(&mut self, id: SceneNodeId, entry: SceneNodeEntry, children: impl IntoIterator<Item = (SceneNodeId, SceneNodeEntry)>, allocator: &mut SceneNodeAllocator) {
		for (child, child_entry) in children {
			let child_entry = self.nodes.get(&child).map_or(Some(child_entry), |node| node.entry);
			let Some(child_entry) = child_entry.filter(|entry| entry.parent == Some(id)) else { continue };
			self.groups.place(child, &child_entry, &mut self.diffs, allocator);
		}
		self.nodes.insert(id, StoredNode { entry: Some(entry), own_bounds: entry.bounds, outdated: false });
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

	/// The nodes that the previous owners have passed can be edited from now on. If one `failed`, then what the store knew of
	/// the node when it took it is the newest that there is.
	fn finish_taking(&mut self, scene: &SceneNodes, failed: &[SceneNodeId], allocator: &mut SceneNodeAllocator) {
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
				Some(Some(entry)) => { self.nodes.insert(id, StoredNode { entry: Some(entry), own_bounds: entry.bounds, outdated: false }); }
				Some(None) => self.delete_node(id, allocator),
				None => self.nodes.get_mut(&id).expect("It was awaited").outdated = true,
			}
			if self.passed_ancestors(id).skip(1).any(|ancestor| ancestor == id) {
				// The parent of an outdated node was moved into it
				let outdated = self.passed_ancestors(id).skip(1).take_while(|&ancestor| ancestor != id).find(|id| self.nodes[id].outdated).unwrap_or(id);
				let transform = self.nodes[&outdated].entry.expect("It is a parent").transform;
				self.apply(outdated, Edit::Parent(None, transform), allocator);
			} else {
				self.update_bounds(Some(id), allocator);
			}
		}
	}

	/// From the node on, until one that the previous owner still has to pass.
	fn passed_ancestors(&self, id: SceneNodeId) -> impl Iterator<Item = SceneNodeId> {
		std::iter::successors(Some(id), |id| self.nodes.get(id)?.entry?.parent.filter(|parent| !self.awaited.contains_key(parent)))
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
	listed_groups: &'a FxHashSet<GroupKey>, // that have to stay split
	needed: &'a mut Needed,
	found: ListedNodes,
	complete: bool, // false if something has to be known first
}

impl Search<'_> {
	/// If a request does not allow the unloaded node to be this large.
	fn is_split(&self, world_transform: &Transform, bounds: NonZeroRegion) -> bool {
		self.all_requests.iter().any(|request| request.max_size < bounds.size().max_element() && request.overlaps(world_transform, bounds))
	}

	/// What is in a stored node, or everything without a parent. The `root` is the one without a parent around it.
	fn visit_children(&mut self, parent: Option<SceneNodeId>, root: Option<SceneNodeId>, world_transform: &Transform) {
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

	fn visit_node(&mut self, id: SceneNodeId, root: Option<SceneNodeId>, parent_transform: &Transform) {
		let root = root.unwrap_or(id);
		if let Some(node) = self.store.nodes.get(&id) {
			let Some(entry) = node.entry else { return };
			let world_transform = *parent_transform * entry.transform;
			if !self.request.overlaps(&world_transform, entry.bounds) { return; }
			self.found.insert(id, root);
			// Those of other sources can have moved while nothing followed them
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
		// An unloaded node is replaced by what is in it, that has the same parent
		let children_transform = if entry.unloaded { parent_transform } else { &world_transform };
		for &child in children {
			// A stored node is found in its parent, not in the unloaded node that it was taken from
			if !self.store.nodes.contains_key(&child) { self.visit_node(child, Some(root), children_transform); }
		}
	}
}

// ============================ Edits ============================

/// If the nodes that an edit changes are stored.
enum Preparation {
	Unknown, // which nodes it changes
	Waiting,
	Missing(Vec<SceneNodeId>),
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
				if !visited.insert(ancestor) || (is_new_parent && ancestor == id) {
					return if waiting { Preparation::Waiting } else { Preparation::Impossible("it would be inside of itself") };
				}
				changes.insert(ancestor);
				let stored = self.nodes.get(&ancestor);
				if stored.is_none() { needed.nodes.insert(ancestor); }
				let entry = match stored {
					Some(node) => {
						waiting |= self.awaited.contains_key(&ancestor);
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
		let requests: Vec<SceneNodeRequest> = self.lists.iter().map(|(_, list)| list.request).collect();
		for &(id, entry) in &missing {
			let Some(parent_transform) = self.world_transform(entry.parent) else { continue }; // found from the parent, which is missing too
			for &request in &requests {
				let mut search = Search {
					store: self, scene, foreign, children, all_requests: &requests, request, listed_groups: &FxHashSet::default(), needed: &mut *needed,
					found: ListedNodes::default(), complete: true,
				};
				search.visit_node(id, None, &parent_transform);
				waiting |= !search.complete;
			}
		}
		if waiting { return Preparation::Waiting; }
		Preparation::Missing(missing.into_iter().map(|(id, _)| id).collect())
	}
}

fn apply_edits(
	store: Single<(&mut SceneStore, &mut ForeignNodes, &mut ForeignChildren)>,
	scene: SceneNodes,
	mut allocator: ResMut<SceneNodeAllocator>,
) {
	let (mut store, mut foreign, mut children) = store.into_inner();
	let store = &mut *store;
	store.finish_taking(&scene, &std::mem::take(&mut foreign.failed), &mut allocator);
	if std::mem::take(&mut foreign.changed) {
		store.follow_children(&foreign, &scene, &mut allocator);
		store.changed = true;
	}
	store.changed |= std::mem::take(&mut children.changed) | !store.edits.is_empty();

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
			Preparation::Missing(missing) => store.missing.push(missing),
			Preparation::Waiting | Preparation::Done => {}
		}
		if let Some(waiting) = &mut waiting { waiting.extend(changes); }
		if let Edit::Parent(parent, _) = edit { changed_parents.insert(id, parent); }
		store.edits.push((id, edit));
	}
	store.needed = needed;
}

/// Not in [`PropagateDirty`](BileDataSystemSet::PropagateDirty), so that both sources dirtied the lists for the same requests.
fn take_nodes(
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
			let is_known = children.get(id)?.iter().all(|&child| scene.data(child).is_some());
			(is_parent_stored && is_known).then_some((id, entry))
		}).collect();
		let Some(entries) = entries else { continue }; // was dirtied just now, the edit is still there to try it again
		for (id, _) in entries.iter().filter(|(_, entry)| entry.parent.is_none()) { store.continue_lists(*id, &scene, foreign, children); }
		for (id, entry) in entries {
			let param_id = children.param_id(id);
			let children = children.get(id).unwrap_or_default();
			if let Some(param_id) = param_id { store.continue_children_list(param_id, id, children); }
			store.store(id, entry, children.iter().filter_map(|&child| Some((child, scene.data(child)??))), &mut allocator);
			store.awaited.insert(id, now);
			taken.push(id);
		}
	}
	if !taken.is_empty() { params.p2().take(store_entity, &taken); }
}

// ============================ Source ============================

impl ProducingNodeAPI<SceneNodesData> for SceneStore {
	fn request(&mut self, requests: &[streaming_api::RequestArgs<SceneNodesData>]) {
		self.requests_changed = true;
		for &streaming_api::RequestArgs { stream_id, param_id, params: request, allowed_tick } in requests {
			let list = self.lists.get_or_insert_with(param_id, || {
				NodesList { request, allowed_ticks: SmallVec::new(), unanswered: SmallVec::new(), listed: None, outdated: false, given: None }
			});
			if !list.allowed_ticks.contains(&allowed_tick) { list.allowed_ticks.push(allowed_tick); }
			list.unanswered.push(stream_id);
		}
	}

	fn cancel(&mut self, cancels: &[streaming_api::CancelArgs]) {
		for &streaming_api::CancelArgs { param_id, latest, oldest } in cancels {
			let Some(list) = self.lists.get_mut(param_id) else { continue };
			list.allowed_ticks.retain(|allowed_tick| !in_cancel_range(*allowed_tick, latest, oldest));
			if !list.allowed_ticks.is_empty() { continue; }
			self.lists.remove(param_id);
			self.requests_changed = true;
		}
	}
}

impl SceneStore {
	/// If the store is the source of the node, or of an unloaded node that it made.
	fn has(&self, id: SceneNodeId) -> bool {
		// An unloaded node can be gone while something still reads it
		self.nodes.contains_key(&id) || self.groups.key(id).is_some() || self.readers.contains_key(&id)
	}

	fn children(&self, id: SceneNodeId) -> FxHashSet<SceneNodeId> {
		let Some(key) = self.groups.key(id) else { return self.groups.children(id).into_iter().collect() };
		let smaller = self.groups.smaller(key).map(|key| self.groups.group(key).id);
		self.groups.group(key).nodes.iter().copied().chain(smaller).collect()
	}

	/// The other source has listed the node that is taken, and what is in it. The store lists the same from now on.
	fn continue_lists(&mut self, id: SceneNodeId, scene: &SceneNodes, foreign: &ForeignNodes, children: &ForeignChildren) {
		let mut lists = std::mem::take(&mut self.lists);
		let requests: Vec<SceneNodeRequest> = lists.iter().map(|(_, list)| list.request).collect();
		for (_, list) in lists.iter_mut() {
			let mut search = Search {
				store: self, scene, foreign, children, all_requests: &requests, request: list.request, listed_groups: &FxHashSet::default(),
				needed: &mut Needed::default(), found: ListedNodes::default(), complete: true,
			};
			search.visit_node(id, None, &Transform::IDENTITY);
			match &mut list.listed {
				Some(listed) if search.complete => listed.extend(search.found),
				_ => list.outdated = true, // the other source can have passed the node already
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

	fn reader(&mut self, id: SceneNodeId, param_id: ParamId) -> &mut Reader {
		let reader = self.readers.entry(id).or_insert_with(|| Reader { param_id, waiting: SmallVec::new(), used: false });
		if reader.param_id != param_id { self.readers_by_param.remove(reader.param_id); }
		reader.param_id = param_id;
		self.readers_by_param.insert(param_id, id);
		reader
	}
}

impl streaming_api::FulfillerAPI<SceneChildrenData> for SceneStore {
	fn cost(
		&self,
		_: &mut streaming_api::DynFulfillerParams<SceneChildrenData>,
		requests: &[streaming_api::CostArgs<'_, SceneChildrenData>],
	) -> SmallVec<[Option<f32>; 4]> {
		requests.iter().map(|request| self.has(*request.params).then_some(1.0)).collect()
	}

	fn request(&mut self, _: &mut streaming_api::DynFulfillerParams<SceneChildrenData>, requests: &mut Vec<streaming_api::RequestArgs<SceneChildrenData>>) {
		for streaming_api::RequestArgs { stream_id, param_id, params: id, allowed_tick } in requests.drain(..) {
			if !self.children_lists.contains(param_id) {
				let listed = self.children(id);
				self.children_lists.insert(param_id, ChildrenList {
					id, allowed_ticks: SmallVec::new(), unanswered: SmallVec::new(), listed, dirty_state: DirtyState::UpToDate,
				});
			}
			let list = &mut self.children_lists[param_id];
			if !list.allowed_ticks.contains(&allowed_tick) { list.allowed_ticks.push(allowed_tick); }
			list.unanswered.push(stream_id);
		}
	}

	fn cancel(&mut self, _: &mut streaming_api::DynFulfillerParams<SceneChildrenData>, cancels: &[streaming_api::CancelArgs]) {
		for &streaming_api::CancelArgs { param_id, latest, oldest } in cancels {
			let Some(list) = self.children_lists.get_mut(param_id) else { continue };
			list.allowed_ticks.retain(|allowed_tick| !in_cancel_range(*allowed_tick, latest, oldest));
			if list.allowed_ticks.is_empty() { self.children_lists.remove(param_id); }
		}
	}
}

impl SimpleFulfillerAPI<SceneNodeData> for SceneStore {
	fn cost(&self, requests: &[simple_api::CostArgs<'_, SceneNodeData>]) -> SmallVec<[Option<f32>; 4]> {
		requests.iter().map(|request| self.has(*request.params).then_some(1.0)).collect()
	}

	fn request(&mut self, requests: &mut Vec<simple_api::RequestArgs<SceneNodeData>>) {
		for simple_api::RequestArgs { param_id, params: id, allowed_tick } in requests.drain(..) {
			let reader = self.reader(id, param_id);
			if !reader.waiting.contains(&allowed_tick) { reader.waiting.push(allowed_tick); }
			self.waiting.insert(id);
		}
	}

	fn cancel(&mut self, cancels: &[simple_api::CancelArgs]) {
		for &simple_api::CancelArgs { param_id, latest, oldest } in cancels {
			let Some(&id) = self.readers_by_param.get(param_id) else { continue };
			let Some(reader) = self.readers.get_mut(&id) else { continue };
			reader.waiting.retain(|allowed_tick| !in_cancel_range(*allowed_tick, latest, oldest));
			if latest == DirtyState::UpToDate && oldest.is_none() { reader.used = false; }
			if !reader.waiting.is_empty() { continue; }
			self.waiting.remove(&id);
			if reader.used { continue; }
			self.readers.remove(&id);
			self.readers_by_param.remove(param_id);
		}
	}
}

struct StoreOwnershipParams;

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

fn update_lists(
	store: Single<(&mut SceneStore, &mut ForeignNodes, &mut ForeignChildren)>,
	scene: SceneNodes,
	mut dirtier: gather::DataDirtier<SceneNodesData>,
) {
	let (mut store, mut foreign, mut children) = store.into_inner();
	let requests_changed = std::mem::take(&mut store.requests_changed);
	if !requests_changed && !store.changed { return; }

	let mut lists = std::mem::take(&mut store.lists);
	// Nodes that are listed only become one unloaded node when the requests change, not because they were taken or edited
	let listed_groups: FxHashSet<GroupKey> = lists.iter()
		.filter(|_| !requests_changed)
		.flat_map(|(_, list)| list.listed.iter().flat_map(ListedNodes::keys))
		.flat_map(|&id| store.groups.around(id))
		.collect();
	let mut needed = std::mem::take(&mut store.needed);
	let requests: Vec<SceneNodeRequest> = lists.iter().map(|(_, list)| list.request).collect();
	let mut diffs: Vec<(ParamId, Option<SceneNodesDiff>)> = Vec::new();
	for (param_id, NodesList { request, listed, outdated, .. }) in lists.iter_mut() {
		let mut search = Search {
			store: &store, scene: &scene, foreign: &foreign, children: &children, all_requests: &requests, request: *request,
			listed_groups: &listed_groups, needed: &mut needed, found: ListedNodes::default(), complete: true,
		};
		search.visit_children(None, None, &Transform::IDENTITY);
		let found = search.complete.then_some(search.found);
		match (&*listed, &found) {
			_ if std::mem::take(outdated) => diffs.push((param_id, None)),
			(Some(listed), Some(found)) => {
				diffs.extend(found.keys().filter(|id| !listed.contains_key(id)).map(|&id| (param_id, Some(SceneNodesDiff::Added(id)))));
				diffs.extend(listed.keys().filter(|id| !found.contains_key(id)).map(|&id| (param_id, Some(SceneNodesDiff::Removed(id)))));
			}
			(Some(_), None) => diffs.push((param_id, None)), // is answered again when it is known
			(None, _) => {}
		}
		*listed = found;
	}
	store.lists = lists;
	needed.nodes.extend(store.awaited.keys().copied().chain(store.given.iter().filter(|node| node.awaited.is_some()).map(|node| node.id)));
	needed.children.extend(store.nodes.keys()); // to dirty them, also for those that requested them from the previous source
	(foreign.wanted, children.wanted) = (needed.nodes, needed.children);
	if diffs.is_empty() { return; }
	let dirtied_tick = dirtier.current_tick();
	let dirtied: Vec<_> = diffs.iter()
		.map(|(param_id, diff)| streaming_api::DirtyDataArgs { param_id: *param_id, dirtied_tick, diff: diff.as_ref() })
		.collect();
	dirtier.mark_dirty(&dirtied);
}

fn update_children_lists(mut store: Single<&mut SceneStore>, mut dirtier: streaming_api::DataDirtier<SceneChildrenData>) {
	if !store.changed || store.children_lists.is_empty() { return; }
	let mut lists = std::mem::take(&mut store.children_lists);
	let mut diffs: Vec<(ParamId, SceneNodesDiff)> = Vec::new();
	for (param_id, list) in lists.iter_mut() {
		if list.dirty_state != DirtyState::UpToDate { continue; } // the new source dirties it
		let children = store.children(list.id);
		diffs.extend(children.difference(&list.listed).map(|&id| (param_id, SceneNodesDiff::Added(id))));
		diffs.extend(list.listed.difference(&children).map(|&id| (param_id, SceneNodesDiff::Removed(id))));
		list.listed = children;
	}
	store.children_lists = lists;
	if diffs.is_empty() { return; }
	let dirtied_tick = dirtier.current_tick();
	let dirtied: Vec<_> = diffs.iter()
		.map(|(param_id, diff)| streaming_api::DirtyDataArgs { param_id: *param_id, dirtied_tick, diff: Some(diff) })
		.collect();
	dirtier.mark_dirty(&dirtied);
}

fn dirty_nodes(mut store: Single<&mut SceneStore>, mut dirtier: simple_api::DataDirtier<SceneNodeData>) {
	store.changed = false;
	if store.diffs.is_empty() { return; }
	let diffs = std::mem::take(&mut store.diffs);
	let dirtied_tick = dirtier.current_tick();
	let dirtied: Vec<_> = diffs.iter()
		.filter_map(|(id, diff)| Some(simple_api::DirtyDataArgs { param_id: store.readers.get(id)?.param_id, dirtied_tick, diff: diff.as_ref() }))
		.collect();
	if !dirtied.is_empty() { dirtier.mark_dirty(&dirtied); }
}

fn pass_lists(store: Single<(Entity, &mut SceneStore)>, mut passer: gather::DataPasser<SceneNodesData>) {
	let (entity, mut store) = store.into_inner();
	let mut pushes = Vec::new();
	let mut finishes = Vec::new();
	for (_, NodesList { unanswered, listed, given, .. }) in store.lists.iter_mut() {
		let Some(listed) = listed else { continue };
		let given = given.take();
		for stream_id in unanswered.drain(..) {
			pushes.extend(given.map(|(data, dirty_state)| streaming_api::StoragePushArgs { stream_id, dirty_state, data }));
			pushes.extend(listed.keys().map(|&data| streaming_api::StoragePushArgs { stream_id, dirty_state: DirtyState::UpToDate, data }));
			finishes.push(stream_id);
		}
	}
	if finishes.is_empty() { return; }
	passer.push(entity, &mut pushes);
	passer.finish(entity, &finishes);
}

fn pass_children_lists(mut store: Single<&mut SceneStore>, mut passer: streaming_api::DataPasser<SceneChildrenData>) {
	let mut pushes = Vec::new();
	let mut finishes = Vec::new();
	for (_, ChildrenList { unanswered, listed, dirty_state, .. }) in store.children_lists.iter_mut() {
		for stream_id in unanswered.drain(..) {
			pushes.extend(listed.iter().map(|&data| streaming_api::StoragePushArgs { stream_id, dirty_state: *dirty_state, data }));
			finishes.push(stream_id);
		}
	}
	if finishes.is_empty() { return; }
	passer.push(&mut pushes);
	passer.finish(&finishes);
}

fn pass_nodes(store: Single<(Entity, &mut SceneStore)>, mut passer: simple_api::DataPasser<SceneNodeData>) {
	let (entity, mut store) = store.into_inner();
	let SceneStore { waiting, awaited, given, .. } = &mut *store;
	let mut passes: Vec<_> = given.extract_if(.., |node| node.awaited.is_none())
		.map(|GivenNode { param_id, entry, dirty_state, .. }| simple_api::StoragePassDataArgs { param_id, dirty_state, data: entry })
		.collect();
	let ready: Vec<SceneNodeId> = waiting.extract_if(|id| !awaited.contains_key(id)).collect();
	for id in ready {
		let data = store.entry(id);
		let Some(reader) = store.readers.get_mut(&id) else { continue };
		reader.waiting.clear();
		reader.used = true;
		passes.push(simple_api::StoragePassDataArgs { param_id: reader.param_id, dirty_state: DirtyState::UpToDate, data });
	}
	if !passes.is_empty() { passer.pass_data(entity, &mut passes); }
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
			.register_component_as::<dyn streaming_api::FulfillerAPI<SceneChildrenData>, SceneStore>()
			.register_ownership_fulfiller::<SceneNodeData, SceneStore>()
			.register_dyn_param::<OwnershipFulfillerParams<SceneNodeData>, StoreOwnershipParams>()
			.register_component_as::<dyn streaming_api::RequesterAPI<SceneChildrenData>, ForeignChildren>()
			.register_component_as::<dyn simple_api::RequesterAPI<SceneNodeData>, ForeignNodes>()
			.add_systems(BileDataSchedule, (
				(apply_edits, update_lists, update_children_lists, dirty_nodes).chain().in_set(BileDataSystemSet::PropagateDirty),
				take_nodes.after(BileDataSystemSet::PropagateDirty).before(BileDataSystemSet::Cancel),
				(cancel_foreign_nodes, cancel_foreign_children).in_set(BileDataSystemSet::Cancel),
				(request_foreign_nodes, request_foreign_children).chain().in_set(BileDataSystemSet::Request),
				(pass_lists, pass_children_lists, pass_nodes).in_set(BileDataSystemSet::PassData),
			));
		app.world_mut().spawn((Name::new("SceneStore"), SceneStore::default()));
	}
}
