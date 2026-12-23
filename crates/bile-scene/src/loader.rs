use bevy::prelude::*;
use bevy_trait_query::RegisterExt;
use bile_data::{
	BileDataSchedule, BileDataSystemSet, DirtyState, IdMap, ParamId,
	simple::{api as simple_api, ownership::storage::BileAddOwnershipStorage},
	streaming::{
		api::{CancelArgs, DirtyDataArgs, FinishArgs, PushArgs, Requester, RequesterAPI, SimpleRequesterAPI, StorageRequestArgs, StreamId},
		storage::BileAddStreamingStorage,
	},
};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{
	NodeBounds, SceneNode, SceneNodeData, SceneNodeEntry, SceneNodeId, SceneNodePlugin, SceneNodeRequest, SceneNodesData, SceneNodesDiff, UnloadedNode,
	held::{HeldNodes, request_held_nodes},
};

/// Keeps the nodes of the `requests` loaded, and their ancestors. All the loaders together load each node once.
#[derive(Component, Clone, Debug, Default)]
pub struct SceneLoader {
	pub requests: Vec<SceneNodeRequest>,
}

// ============================ Lists ============================

/// The nodes that the sources list for the requests of the loaders.
#[derive(Component, Default)]
struct NodeLists {
	lists: FxHashMap<SceneNodeRequest, NodeList>,
	by_param: IdMap<ParamId, SceneNodeRequest>,
	used: Vec<SceneNodeRequest>,
	next: Vec<SceneNodeRequest>, // replace the used ones when they are answered, only then the loaders are looked at again
}

struct NodeList {
	param_id: ParamId,
	stream_id: StreamId,
	nodes: Vec<SceneNodeId>, // twice if it is listed by two sources, while one gives it to the other
	incoming: Vec<SceneNodeId>, // replaces the nodes when the stream is finished
	streaming: bool,
	stale: bool,
	answered: bool, // finished at least once
}

impl SimpleRequesterAPI<SceneNodesData> for NodeLists {
	fn push(&mut self, pushes: &mut Vec<PushArgs<SceneNodesData>>) {
		for PushArgs { stream_id, param_id, dirty_state, data: id } in pushes.drain(..) {
			let Some(list) = self.streaming(stream_id, param_id) else { continue };
			list.incoming.push(id);
			list.stale |= dirty_state != DirtyState::UpToDate;
		}
	}

	fn finish(&mut self, finishes: &[FinishArgs]) {
		for &FinishArgs { stream_id, param_id } in finishes {
			let Some(list) = self.streaming(stream_id, param_id) else { continue };
			let nodes = std::mem::take(&mut list.incoming);
			list.streaming = false;
			if list.stale { continue; } // it is requested again, until then the last answer is better
			list.nodes = nodes;
			list.answered = true;
		}
	}

	fn dirty_data(&mut self, dirtied: &[DirtyDataArgs<'_, SceneNodesData>]) {
		for &DirtyDataArgs { param_id, diff, .. } in dirtied {
			let Some(list) = self.by_param.get(param_id).and_then(|request| self.lists.get_mut(request)) else { continue };
			match diff {
				Some(&SceneNodesDiff::Added(id)) => list.nodes.push(id),
				Some(&SceneNodesDiff::Removed(id)) => {
					if let Some(index) = list.nodes.iter().position(|&listed| listed == id) { list.nodes.swap_remove(index); }
				}
				None => list.stale = true,
			}
			list.stale |= list.streaming; // the stream can be from before or after the diff
		}
	}
}

impl NodeLists {
	fn streaming(&mut self, stream_id: StreamId, param_id: ParamId) -> Option<&mut NodeList> {
		self.lists.get_mut(self.by_param.get(param_id)?).filter(|list| list.streaming && list.stream_id == stream_id)
	}

	fn listed(&self) -> impl Iterator<Item = SceneNodeId> {
		self.used.iter().flat_map(|request| &self.lists[request].nodes).copied()
	}

	/// If everything that is listed is loaded, or known to be deleted.
	fn is_complete(&self, held: &HeldNodes) -> bool {
		self.listed().all(|id| held.world_transform(id).is_some())
	}

	fn request(&mut self, requester: &mut Requester<SceneNodesData>, loader: Entity, request: SceneNodeRequest) {
		if let Some(list) = self.lists.get(&request) {
			if list.streaming || !list.stale { return; }
			requester.cancel(loader, &[CancelArgs { param_id: list.param_id, latest: DirtyState::UpToDate, oldest: None }]);
			self.by_param.remove(list.param_id);
		}
		for (stream_id, param_id) in requester.request(loader, &[StorageRequestArgs { params: &request, allowed_tick: DirtyState::UpToDate }]) {
			self.by_param.insert(param_id, request);
			let list = self.lists.entry(request).or_insert_with(|| NodeList {
				param_id,
				stream_id,
				nodes: Vec::new(),
				incoming: Vec::new(),
				streaming: true,
				stale: false,
				answered: false,
			});
			(list.param_id, list.stream_id, list.streaming, list.stale) = (param_id, stream_id, true, false);
		}
	}
}

fn request_lists(lists: Single<(Entity, &mut NodeLists, &HeldNodes)>, loaders: Query<&SceneLoader>, mut requester: Requester<SceneNodesData>) {
	let (loader, mut lists, held) = lists.into_inner();
	if lists.next.iter().all(|request| lists.lists[request].answered) && lists.is_complete(held) {
		let requests: FxHashSet<SceneNodeRequest> = loaders.iter().flat_map(|loader| loader.requests.iter().copied()).collect();
		lists.used = std::mem::replace(&mut lists.next, requests.into_iter().collect());
	}
	for request in [lists.used.clone(), lists.next.clone()].concat() {
		lists.request(&mut requester, loader, request);
	}

	let NodeLists { lists, by_param, used, next } = &mut *lists;
	let mut cancels = Vec::new();
	lists.retain(|request, list| {
		if used.contains(request) || next.contains(request) { return true; }
		by_param.remove(list.param_id);
		cancels.push(CancelArgs { param_id: list.param_id, latest: DirtyState::UpToDate, oldest: None });
		false
	});
	if !cancels.is_empty() { requester.cancel(loader, &cancels); }
}

// ============================ Entities ============================

/// The entities of the loaded nodes, with the data they have now.
#[derive(Component, Default)]
struct LoadedNodes(FxHashMap<SceneNodeId, (Entity, SceneNodeEntry)>);

impl LoadedNodes {
	/// Adds or updates the entity of a node and of its ancestors, the data of all of them has to be there.
	fn load(&mut self, commands: &mut Commands, held: &HeldNodes, id: SceneNodeId, complete: bool) -> Entity {
		let mut entry = held.entry(id).expect("the data is there");
		let parent = entry.parent.map(|parent| self.load(commands, held, parent, complete));
		let Some((entity, loaded)) = self.0.get_mut(&id) else {
			let mut entity = commands.spawn((SceneNode, id, entry.transform, NodeBounds::new(entry.bounds)));
			if let Some(parent) = parent { entity.insert(ChildOf(parent)); }
			if entry.unloaded { entity.insert(UnloadedNode); }
			self.0.insert(id, (entity.id(), entry));
			return entity.id();
		};
		// What an unloaded node does not cover anymore might not be loaded yet
		if !complete { (entry.bounds, entry.unloaded) = (loaded.bounds, loaded.unloaded); }
		if entry != *loaded {
			let mut entity = commands.entity(*entity);
			if entry.parent != loaded.parent {
				match parent {
					Some(parent) => entity.insert(ChildOf(parent)),
					None => entity.remove::<ChildOf>(),
				};
			}
			if entry.transform != loaded.transform { entity.insert(entry.transform); }
			if entry.bounds != loaded.bounds { entity.insert(NodeBounds::new(entry.bounds)); }
			if entry.unloaded != loaded.unloaded {
				if entry.unloaded { entity.insert(UnloadedNode) } else { entity.remove::<UnloadedNode>() };
			}
			*loaded = entry;
		}
		*entity
	}
}

fn hold_listed_nodes(loader: Single<(&NodeLists, &LoadedNodes, &mut HeldNodes)>) {
	let (lists, loaded, mut held) = loader.into_inner();
	held.wanted = lists.listed().chain(loaded.0.keys().copied()).collect();
}

/// Loads every node as soon as its data is there. Unloads only when everything that is listed is loaded, so there is
/// always something in place of a node that was split up.
fn load_nodes(mut commands: Commands, loader: Single<(&NodeLists, &HeldNodes, &mut LoadedNodes)>) {
	let (lists, held, mut loaded) = loader.into_inner();
	let complete = lists.is_complete(held);
	let mut keep = FxHashSet::default();
	for id in lists.listed().filter(|&id| matches!(held.world_transform(id), Some(Some(_)))) {
		loaded.load(&mut commands, held, id, complete);
		let mut next = Some(id);
		while let Some(id) = next && keep.insert(id) {
			next = held.entry(id).and_then(|entry| entry.parent);
		}
	}
	if !complete { return; }
	// What changed parents already has the new one, so it is not despawned with the old one
	loaded.0.retain(|id, (entity, _)| {
		if !keep.contains(id) { commands.entity(*entity).try_despawn(); }
		keep.contains(id)
	});
}

/// Loads the nodes of the [`SceneLoader`]s. The app has to register the sources of [`SceneNodesData`] and [`SceneNodeData`].
#[derive(Default)]
pub struct SceneLoaderPlugin;

impl Plugin for SceneLoaderPlugin {
	fn build(&self, app: &mut App) {
		if !app.is_plugin_added::<SceneNodePlugin>() {
			app.add_plugins(SceneNodePlugin);
		}
		app.add_streaming_storage::<SceneNodesData>()
			.add_ownership_storage::<SceneNodeData>()
			.register_component_as::<dyn RequesterAPI<SceneNodesData>, NodeLists>()
			.register_component_as::<dyn simple_api::RequesterAPI<SceneNodeData>, HeldNodes>()
			.add_systems(BileDataSchedule, (request_lists, hold_listed_nodes, request_held_nodes, load_nodes).chain().in_set(BileDataSystemSet::Request));
		app.world_mut().spawn((Name::new("SceneNodeLoader"), NodeLists::default(), HeldNodes::default(), LoadedNodes::default()));
	}
}
