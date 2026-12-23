use bevy::prelude::*;
use bevy_trait_query::RegisterExt;
use bile_data::{
	BileDataSchedule, BileDataSystemSet, DirtyState, IdMap, ParamId,
	simple::{api as simple_api, ownership::storage::BileAddOwnershipStorage},
	streaming::{api as streaming_api, storage::BileAddStreamingStorage},
};
use bile_math::{NonZeroRegion, aabb_of_transformed_aabb};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{
	KeepChildren, NodeBounds, SceneNode, SceneNodeData, SceneNodeDiff, SceneNodeEntry, SceneNodeId, SceneNodePlugin, SceneNodeRequest, SceneNodesData,
	SceneNodesDiff, SceneQuery, UnloadedNode, invert_unit_transform,
};

/// A part of the world where no unloaded node larger than `max_size` should remain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SceneRegion {
	/// In world space. Every change is a new request to the sources, so move it in steps.
	pub region: NonZeroRegion,
	pub max_size: u32,
}

/// Keeps `root` loaded and what is inside of its unloaded nodes in the `regions`. The regions are shared, unloaded
/// nodes in them are split up no matter which loader has loaded the node.
#[derive(Component, Clone, Debug)]
pub struct SceneLoader {
	/// Not inside of the root of another loader.
	pub root: SceneNodeId,
	pub regions: Vec<SceneRegion>,
}

/// The nodes that are loaded for all the [`SceneLoader`]s, and their entities.
#[derive(Component, Default)]
struct LoadedNodes {
	nodes: FxHashMap<SceneNodeId, LoadedNode>,
	by_param: IdMap<ParamId, SceneNodeId>,
}

/// What is inside of the loaded nodes. Not in the same component as the nodes, so that a source can pass both at once.
#[derive(Component, Default)]
struct NodeLists {
	lists: FxHashMap<SceneNodeRequest, NodeList>,
	by_param: IdMap<ParamId, SceneNodeRequest>,
}

struct LoadedNode {
	param_id: ParamId,
	stale: bool,
	entry: Option<SceneNodeEntry>,
	diffs: Vec<SceneNodeDiff>, // the entity does not have them yet
	parent: Option<Entity>,
	entity: Option<Entity>, // None if there is no data, or other nodes are in its place
	group: Option<Entity>,  // added between the node and its parent to keep what came out of it together
	wanted: Vec<SceneNodeRequest>,
	shown: Vec<SceneNodeRequest>, // the last wanted requests that were all answered
}

struct NodeList {
	param_id: ParamId,
	stream_id: streaming_api::StreamId,
	nodes: FxHashSet<SceneNodeId>,
	incoming: FxHashSet<SceneNodeId>, // replaces the nodes when the stream is finished
	streaming: bool,
	stale: bool,
	answered: bool, // finished at least once
}

// ============================ From the storages ============================

impl simple_api::SimpleRequesterAPI<SceneNodeData> for LoadedNodes {
	fn pass_data(&mut self, passed: &[simple_api::PassDataArgs<'_, SceneNodeData>]) {
		for &simple_api::PassDataArgs { param_id, dirty_state, data } in passed {
			let Some(node) = self.by_param.get(param_id).and_then(|id| self.nodes.get_mut(id)) else { continue };
			node.pass(*data, dirty_state);
		}
	}

	fn dirty_data(&mut self, dirtied: &[simple_api::DirtyDataArgs<'_, SceneNodeData>]) {
		for &simple_api::DirtyDataArgs { param_id, diff, .. } in dirtied {
			let Some(node) = self.by_param.get(param_id).and_then(|id| self.nodes.get_mut(id)) else { continue };
			if let Some(&diff) = diff { node.push_diff(diff); }
			node.stale = true; // also with a diff, the storage keeps the diffs until it has new data
		}
	}
}

impl streaming_api::SimpleRequesterAPI<SceneNodesData> for NodeLists {
	fn push(&mut self, pushes: &mut Vec<streaming_api::PushArgs<SceneNodesData>>) {
		for streaming_api::PushArgs { stream_id, param_id, dirty_state, data: id } in pushes.drain(..) {
			let Some(list) = self.streaming(stream_id, param_id) else { continue };
			list.incoming.insert(id);
			list.stale |= dirty_state != DirtyState::UpToDate;
		}
	}

	fn finish(&mut self, finishes: &[streaming_api::FinishArgs]) {
		for &streaming_api::FinishArgs { stream_id, param_id } in finishes {
			let Some(list) = self.streaming(stream_id, param_id) else { continue };
			let nodes = std::mem::take(&mut list.incoming);
			list.streaming = false;
			if list.stale { continue; } // it is requested again, until then the last answer is better
			list.nodes = nodes;
			list.answered = true;
		}
	}

	fn dirty_data(&mut self, dirtied: &[streaming_api::DirtyDataArgs<'_, SceneNodesData>]) {
		for &streaming_api::DirtyDataArgs { param_id, diff, .. } in dirtied {
			let Some(list) = self.by_param.get(param_id).and_then(|request| self.lists.get_mut(request)) else { continue };
			match diff {
				Some(&SceneNodesDiff::Added(id)) => { list.nodes.insert(id); }
				Some(SceneNodesDiff::Removed(id)) => { list.nodes.remove(id); }
				None => list.stale = true,
			}
			list.stale |= list.streaming; // the stream can be from before or after the diff
		}
	}
}

// ============================ Requests ============================

impl LoadedNodes {
	fn request(&mut self, requester: &mut simple_api::Requester<SceneNodeData>, loader: Entity, id: SceneNodeId) {
		if self.nodes.get(&id).is_some_and(|node| !node.stale) { return; }
		let requests = [simple_api::StorageRequestArgs { params: &id, allowed_tick: DirtyState::UpToDate }];
		for (param_id, data) in requester.request(loader, &requests) {
			self.by_param.insert(param_id, id);
			let node = self.nodes.entry(id).or_insert_with(|| LoadedNode {
				param_id,
				stale: false,
				entry: None,
				diffs: Vec::new(),
				parent: None,
				entity: None,
				group: None,
				wanted: Vec::new(),
				shown: Vec::new(),
			});
			node.stale = false;
			if let Some((data, dirty_state)) = data {
				node.pass(data, dirty_state);
			}
		}
	}
}

impl NodeLists {
	fn streaming(&mut self, stream_id: streaming_api::StreamId, param_id: ParamId) -> Option<&mut NodeList> {
		self.lists.get_mut(self.by_param.get(param_id)?).filter(|list| list.streaming && list.stream_id == stream_id)
	}

	fn request(&mut self, requester: &mut streaming_api::Requester<SceneNodesData>, loader: Entity, request: SceneNodeRequest) {
		if let Some(list) = self.lists.get(&request) {
			if list.streaming || !list.stale { return; }
			requester.cancel(loader, &[streaming_api::CancelArgs { param_id: list.param_id, latest: DirtyState::UpToDate, oldest: None }]);
			self.by_param.remove(list.param_id);
		}
		let requests = [streaming_api::StorageRequestArgs { params: &request, allowed_tick: DirtyState::UpToDate }];
		for (stream_id, param_id) in requester.request(loader, &requests) {
			self.by_param.insert(param_id, request);
			let list = self.lists.entry(request).or_insert_with(|| NodeList {
				param_id,
				stream_id,
				nodes: FxHashSet::default(),
				incoming: FxHashSet::default(),
				streaming: true,
				stale: false,
				answered: false,
			});
			(list.param_id, list.stream_id, list.streaming, list.stale) = (param_id, stream_id, true, false);
		}
	}
}

// ============================ Entities ============================

impl SceneNodeEntry {
	fn apply(&mut self, diff: SceneNodeDiff) {
		match diff {
			SceneNodeDiff::Transform(transform) => self.transform = transform,
			SceneNodeDiff::Bounds(bounds) => self.bounds = bounds,
			SceneNodeDiff::Unloaded(unloaded) => self.unloaded = unloaded,
			SceneNodeDiff::KeepChildren(keep_children) => self.keep_children = keep_children,
		}
	}

	fn as_diffs(&self) -> [SceneNodeDiff; 4] {
		[
			SceneNodeDiff::Transform(self.transform),
			SceneNodeDiff::Bounds(self.bounds),
			SceneNodeDiff::Unloaded(self.unloaded),
			SceneNodeDiff::KeepChildren(self.keep_children),
		]
	}
}

impl LoadedNode {
	fn pass(&mut self, entry: Option<SceneNodeEntry>, dirty_state: DirtyState) {
		let known = self.entry.map(|entry| entry.as_diffs());
		self.diffs.extend(entry.iter().flat_map(SceneNodeEntry::as_diffs).filter(|diff| known.is_none_or(|known| !known.contains(diff))));
		self.entry = entry;
		self.stale = dirty_state != DirtyState::UpToDate;
	}

	fn push_diff(&mut self, diff: SceneNodeDiff) {
		let Some(entry) = &mut self.entry else { return };
		entry.apply(diff);
		self.diffs.push(diff);
	}

	/// The parent of the node and of what came out of it.
	fn frame(&self) -> Option<Entity> {
		self.group.or(self.parent)
	}

	fn world_transform(&self, scene: &SceneQuery) -> Option<Transform> {
		if let Some(entity) = self.group.or(self.entity) {
			return scene.world_transform(entity);
		}
		let parent = self.parent.map_or(Some(Transform::IDENTITY), |parent| scene.world_transform(parent))?;
		Some(parent * self.entry?.transform)
	}

	/// The requests for what is inside of this node. None if it is not known yet where the node is.
	fn wanted_requests(&self, id: SceneNodeId, regions: &[SceneRegion], scene: &SceneQuery) -> Option<Vec<SceneNodeRequest>> {
		let mut wanted = Vec::new();
		let Some(entry) = self.entry.filter(|entry| entry.unloaded) else { return Some(wanted) };
		let to_local = invert_unit_transform(&self.world_transform(scene)?)?;
		for &SceneRegion { region, max_size } in regions {
			if entry.bounds.size().max_element() <= max_size { continue; }
			let (min, max) = region.to_aabb();
			let (min, max) = aabb_of_transformed_aabb(&to_local, min, max);
			let Some(region) = entry.bounds.intersection(NonZeroRegion::from_aabb_enclosing(min, max)) else { continue };
			let request = SceneNodeRequest { node_id: id, region, max_size };
			if !wanted.contains(&request) { wanted.push(request); }
		}
		Some(wanted)
	}

	fn set_parent(&mut self, commands: &mut Commands, parent: Option<Entity>) {
		if self.parent == parent { return; }
		self.parent = parent;
		let Some(top) = self.group.or(self.entity) else { return };
		match parent {
			Some(parent) => commands.entity(top).try_insert(ChildOf(parent)),
			None => commands.entity(top).try_remove::<ChildOf>(),
		};
	}

	fn add_group(&mut self, commands: &mut Commands, transform: Transform) {
		let mut group = commands.spawn((SceneNode, transform));
		if let Some(parent) = self.parent { group.insert(ChildOf(parent)); }
		let group = group.id();
		self.group = Some(group);
		if let Some(entity) = self.entity {
			commands.entity(entity).try_insert((Transform::IDENTITY, ChildOf(group)));
		}
	}

	fn update_entity(&mut self, commands: &mut Commands, id: SceneNodeId, visible: bool) {
		for diff in std::mem::take(&mut self.diffs) {
			self.apply_diff(commands, diff);
		}
		match (self.entry.filter(|_| visible), self.entity) {
			(Some(entry), None) => self.entity = Some(self.spawn_entity(commands, id, entry)),
			(None, Some(entity)) => {
				commands.entity(entity).try_despawn();
				self.entity = None;
			}
			_ => {}
		}
	}

	fn spawn_entity(&self, commands: &mut Commands, id: SceneNodeId, entry: SceneNodeEntry) -> Entity {
		let transform = if self.group.is_some() { Transform::IDENTITY } else { entry.transform };
		let mut entity = commands.spawn((SceneNode, id, transform, NodeBounds::new(entry.bounds)));
		if let Some(frame) = self.frame() { entity.insert(ChildOf(frame)); }
		if entry.unloaded { entity.insert(UnloadedNode); }
		if entry.keep_children { entity.insert(KeepChildren); }
		entity.id()
	}

	fn apply_diff(&self, commands: &mut Commands, diff: SceneNodeDiff) {
		let moved = matches!(diff, SceneNodeDiff::Transform(_)); // The group has the transform of the node
		let Some(entity) = (if moved { self.group.or(self.entity) } else { self.entity }) else { return };
		let mut entity = commands.entity(entity);
		match diff {
			SceneNodeDiff::Transform(transform) => entity.try_insert(transform),
			SceneNodeDiff::Bounds(bounds) => entity.try_insert(NodeBounds::new(bounds)),
			SceneNodeDiff::Unloaded(true) => entity.try_insert(UnloadedNode),
			SceneNodeDiff::Unloaded(false) => entity.try_remove::<UnloadedNode>(),
			SceneNodeDiff::KeepChildren(true) => entity.try_insert(KeepChildren),
			SceneNodeDiff::KeepChildren(false) => entity.try_remove::<KeepChildren>(),
		};
	}
}

// ============================ Loading ============================

/// Visits everything that should be loaded, starting at the roots. What is not visited is unloaded.
fn load_scenes(
	mut commands: Commands,
	loader: Single<(Entity, &mut LoadedNodes, &mut NodeLists)>,
	loaders: Query<&SceneLoader>,
	scene: SceneQuery,
	transforms: Query<&Transform>,
	// Both can reach the same source
	mut requesters: ParamSet<(simple_api::Requester<SceneNodeData>, streaming_api::Requester<SceneNodesData>)>,
) {
	let (loader, mut loaded, mut lists) = loader.into_inner();
	let regions: Vec<SceneRegion> = loaders.iter().flat_map(|loader| loader.regions.iter().copied()).collect();
	let mut queue: Vec<(SceneNodeId, Option<Entity>)> = loaders.iter().map(|loader| (loader.root, None)).collect();
	let mut visited_nodes: FxHashSet<SceneNodeId> = FxHashSet::default();
	let mut visited_lists: FxHashSet<SceneNodeRequest> = FxHashSet::default();

	while let Some((id, parent)) = queue.pop() {
		if !visited_nodes.insert(id) { continue; }
		loaded.request(&mut requesters.p0(), loader, id);
		let wanted = loaded.nodes[&id].wanted_requests(id, &regions, &scene);
		for &request in wanted.iter().flatten() {
			lists.request(&mut requesters.p1(), loader, request);
		}

		let lists = &lists.lists;
		let node = loaded.nodes.get_mut(&id).expect("the node was just requested");
		node.set_parent(&mut commands, parent);
		if let Some(wanted) = wanted { node.wanted = wanted; }
		if node.wanted.iter().all(|request| lists[request].answered) {
			node.shown = node.wanted.clone();
		}
		if let Some(entry) = node.entry && entry.keep_children && node.group.is_none() && !node.shown.is_empty() {
			let transform = node.entity.and_then(|entity| transforms.get(entity).ok()).copied().unwrap_or(entry.transform);
			node.add_group(&mut commands, transform);
		}
		let visible = node.shown.iter().all(|request| lists[request].nodes.contains(&id));
		node.update_entity(&mut commands, id, visible);

		let frame = node.frame();
		queue.extend(node.shown.iter().flat_map(|request| &lists[request].nodes).map(|&id| (id, frame)));
		visited_lists.extend(node.wanted.iter().chain(&node.shown));
	}

	// What moved already has its new parent, so it is not despawned with the old one
	let LoadedNodes { nodes, by_param: node_by_param } = &mut *loaded;
	let NodeLists { lists, by_param: list_by_param } = &mut *lists;
	let mut list_cancels = Vec::new();
	lists.retain(|request, list| {
		if visited_lists.contains(request) { return true; }
		list_by_param.remove(list.param_id);
		list_cancels.push(streaming_api::CancelArgs { param_id: list.param_id, latest: DirtyState::UpToDate, oldest: None });
		false
	});
	let mut node_cancels = Vec::new();
	nodes.retain(|id, node| {
		if visited_nodes.contains(id) {
			if node.entry.is_none() && let Some(group) = node.group.take() { commands.entity(group).try_despawn(); }
			return true;
		}
		node_by_param.remove(node.param_id);
		node_cancels.push(simple_api::CancelArgs { param_id: node.param_id, latest: DirtyState::UpToDate, oldest: None });
		if let Some(entity) = node.group.or(node.entity) { commands.entity(entity).try_despawn(); }
		false
	});
	if !list_cancels.is_empty() { requesters.p1().cancel(loader, &list_cancels); }
	if !node_cancels.is_empty() { requesters.p0().cancel(loader, &node_cancels); }
}

/// Loads the scenes of the [`SceneLoader`]s. The app has to register the sources of [`SceneNodesData`] and [`SceneNodeData`].
#[derive(Default)]
pub struct SceneLoaderPlugin;

impl Plugin for SceneLoaderPlugin {
	fn build(&self, app: &mut App) {
		if !app.is_plugin_added::<SceneNodePlugin>() {
			app.add_plugins(SceneNodePlugin);
		}
		app.add_streaming_storage::<SceneNodesData>()
			.add_ownership_storage::<SceneNodeData>()
			.register_component_as::<dyn streaming_api::RequesterAPI<SceneNodesData>, NodeLists>()
			.register_component_as::<dyn simple_api::RequesterAPI<SceneNodeData>, LoadedNodes>()
			.add_systems(BileDataSchedule, load_scenes.in_set(BileDataSystemSet::Request));
		app.world_mut().spawn((Name::new("SceneNodeLoader"), LoadedNodes::default(), NodeLists::default()));
	}
}
