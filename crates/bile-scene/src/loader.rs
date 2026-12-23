use bevy::prelude::*;
use bevy_trait_query::RegisterExt;
use bile_data::{
	BileDataSchedule, BileDataSystemSet,
	simple::{
		api as simple_api,
		diff::{self as diff_api, BileRegisterDiff, DiffApplyArgs, DiffApplyingNode},
		ownership::storage::BileAddOwnershipStorage,
	},
	streaming::{api::RequesterAPI, storage::BileAddStreamingStorage},
};
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::{
	NodeBounds, SceneChildrenData, SceneNode, SceneNodeData, SceneNodeEntry, SceneNodeId, SceneNodePlugin, SceneNodeRequest, SceneNodesData, UnloadedNode,
	held::{HeldLists, HeldNodes, cancel_held_lists, cancel_held_nodes, request_held_lists, request_held_nodes},
};

/// Keeps the nodes of the `requests` loaded, and their ancestors. All the loaders together load each node once.
#[derive(Component, Clone, Debug, Default)]
#[require(LoaderNodes)]
pub struct SceneLoader {
	pub requests: Vec<SceneNodeRequest>,
}

/// The nodes that are loaded for a [`SceneLoader`]. What else the nodes need, like meshes, is wanted for these.
#[derive(Component, Clone, Debug, Default, PartialEq)]
pub struct LoaderNodes(FxHashSet<SceneNodeId>);

impl LoaderNodes {
	pub fn contains(&self, id: SceneNodeId) -> bool {
		self.0.contains(&id)
	}

	pub fn iter(&self) -> impl Iterator<Item = SceneNodeId> {
		self.0.iter().copied()
	}
}

// ============================ Requests ============================

/// The requests of the loaders that the loaded nodes are for.
#[derive(Component, Default)]
struct UsedRequests {
	loaders: FxHashMap<Entity, LoaderRequests>,
	changed: bool, // if others are used since the nodes were loaded
}

/// A loader that moves has other requests all the time, so it only gets new ones when the ones before are answered.
#[derive(Default)]
struct LoaderRequests {
	used: Vec<SceneNodeRequest>,
	next: Vec<SceneNodeRequest>, // replace the used ones when they are answered
}

impl LoaderRequests {
	fn listed(&self, lists: &HeldLists<SceneNodesData>) -> impl Iterator<Item = SceneNodeId> {
		self.used.iter().flat_map(|request| lists.nodes(request).unwrap_or_default()).copied()
	}

	/// If the data of everything that is listed is there.
	fn is_complete(&self, lists: &HeldLists<SceneNodesData>, held: &HeldNodes) -> bool {
		self.listed(lists).all(|id| held.with_ancestors(id).is_some())
	}
}

/// If the loader is somewhere else now, so nothing has to wait for the requests anymore.
fn is_abandoned(requests: &[SceneNodeRequest], loader: &SceneLoader) -> bool {
	!requests.iter().any(|request| loader.requests.iter().any(|wanted| wanted.region.intersects(request.region)))
}

fn choose_requests(node_loader: Single<(&mut UsedRequests, &mut HeldLists<SceneNodesData>, &HeldNodes)>, loaders: Query<(Entity, &SceneLoader)>) {
	let (mut requests, mut lists, held) = node_loader.into_inner();
	let UsedRequests { loaders: used_requests, changed } = &mut *requests;
	let previous_count = used_requests.len();
	used_requests.retain(|&loader, _| loaders.contains(loader));
	*changed |= used_requests.len() != previous_count;
	for (entity, loader) in &loaders {
		let requests = used_requests.entry(entity).or_default();
		if is_abandoned(&requests.next, loader) { requests.next.clone_from(&loader.requests); }
		let is_answered = requests.next.iter().all(|request| lists.nodes(request).is_some());
		if is_answered && (requests.is_complete(&lists, held) || is_abandoned(&requests.used, loader)) {
			*changed |= requests.used != requests.next;
			requests.used = std::mem::replace(&mut requests.next, loader.requests.clone());
		}
	}
	lists.wanted = used_requests.values().flat_map(|requests| requests.used.iter().chain(&requests.next)).copied().collect();
}

fn hold_listed_nodes(node_loader: Single<(&UsedRequests, &HeldLists<SceneNodesData>, &LoadedNodes, &mut HeldNodes)>) {
	let (requests, lists, loaded, mut held) = node_loader.into_inner();
	held.wanted = requests.loaders.values().flat_map(|requests| requests.listed(lists)).chain(loaded.0.keys().copied()).collect();
}

// ============================ Entities ============================

/// The entities of the loaded nodes, with the data they have now.
#[derive(Component, Default)]
struct LoadedNodes(FxHashMap<SceneNodeId, (Entity, SceneNodeEntry)>);

impl LoadedNodes {
	/// Adds or updates the entity of a node and of its ancestors, the data of all of them has to be there. What unloaded
	/// nodes do not cover anymore might not be loaded until it is `complete`, so they only grow and stay without children.
	fn load(&mut self, commands: &mut Commands, held: &HeldNodes, id: SceneNodeId, complete: bool) -> Option<Entity> {
		let mut entry = held.entry(id)?;
		let parent = match entry.parent {
			Some(parent) => Some(self.load(commands, held, parent, complete).filter(|_| !self.0[&parent].1.unloaded)?),
			None => None,
		};
		let Some((entity, loaded)) = self.0.get_mut(&id) else {
			let mut entity = commands.spawn((SceneNode, id, entry.transform, NodeBounds::new(entry.bounds)));
			if let Some(parent) = parent { entity.insert(ChildOf(parent)); }
			if entry.unloaded { entity.insert(UnloadedNode); }
			self.0.insert(id, (entity.id(), entry));
			return Some(entity.id());
		};
		if !complete { (entry.bounds, entry.unloaded) = (NodeBounds::union_region(loaded.bounds, entry.bounds), loaded.unloaded); }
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
		Some(*entity)
	}
}

/// Loads every node as soon as its data is there. Unloads only when everything that is listed for the loader is loaded, so
/// there is always something in place of a node that was split up.
fn load_nodes(
	mut commands: Commands,
	node_loader: Single<(&mut UsedRequests, &mut HeldLists<SceneNodesData>, &mut HeldNodes, &mut LoadedNodes)>,
	mut loaders: Query<(Entity, &mut LoaderNodes)>,
) {
	let (mut requests, mut lists, mut held, mut loaded) = node_loader.into_inner();
	let changed = [&mut requests.changed, &mut lists.changed, &mut held.changed].map(std::mem::take);
	if !changed.contains(&true) { return; }
	let all_complete = requests.loaders.values().all(|requests| requests.is_complete(&lists, &held));
	let mut keep: FxHashSet<SceneNodeId> = FxHashSet::default();
	for (loader, mut loader_nodes) in &mut loaders {
		let mut nodes = FxHashSet::default();
		let mut complete = true;
		for id in requests.loaders.get(&loader).into_iter().flat_map(|requests| requests.listed(&lists)) {
			if nodes.contains(&id) { continue; }
			match held.with_ancestors(id) {
				Some(Some(ids)) if loaded.load(&mut commands, &held, id, all_complete).is_some() => nodes.extend(ids),
				Some(None) => {} // deleted
				_ => complete = false,
			}
		}
		if !complete {
			for &id in &loader_nodes.0 {
				match held.with_ancestors(id) {
					Some(Some(ids)) if loaded.load(&mut commands, &held, id, false).is_some() => nodes.extend(ids),
					Some(None) if loaded.0.get(&id).is_none_or(|(_, entry)| !entry.unloaded) => {} // deleted
					_ => { nodes.insert(id); }
				}
			}
		}
		keep.extend(&nodes);
		loader_nodes.set_if_neq(LoaderNodes(nodes));
	}
	// What changed parents already has the new one, so it is not despawned with the old one
	loaded.0.retain(|id, (entity, _)| {
		if !keep.contains(id) { commands.entity(*entity).try_despawn(); }
		keep.contains(id)
	});
}

// ============================ Diffs ============================

#[derive(Component, Default)]
struct SceneNodeDiffApplier {
	passes: Vec<diff_api::StorageDiffPassDataArgs<SceneNodeData>>,
}

impl DiffApplyingNode<SceneNodeData> for SceneNodeDiffApplier {
	fn diff_cost(&self, requests: &[diff_api::CostArgs<'_, SceneNodeData>]) -> SmallVec<[Option<f32>; 4]> {
		smallvec::smallvec![Some(0.5); requests.len()]
	}

	fn apply(&mut self, requests: &mut Vec<DiffApplyArgs<SceneNodeData>>) {
		for DiffApplyArgs { param_id, mut data, diffs, last_applied_tick, .. } in requests.drain(..) {
			if let Some(entry) = &mut data {
				for diff in diffs { entry.apply(diff); }
			}
			self.passes.push(diff_api::StorageDiffPassDataArgs { param_id, last_applied_tick, data });
		}
	}
}

fn pass_applied_diffs(mut applier: Single<&mut SceneNodeDiffApplier>, mut passer: diff_api::DataPasser<SceneNodeData>) {
	if !applier.passes.is_empty() { passer.pass_data(&mut applier.passes); }
}

/// Loads the nodes of the [`SceneLoader`]s. The app has to register the sources of [`SceneNodesData`],
/// [`SceneChildrenData`] and [`SceneNodeData`].
#[derive(Default)]
pub struct SceneLoaderPlugin;

impl Plugin for SceneLoaderPlugin {
	fn build(&self, app: &mut App) {
		if !app.is_plugin_added::<SceneNodePlugin>() {
			app.add_plugins(SceneNodePlugin);
		}
		app.add_streaming_storage::<SceneNodesData>()
			.add_streaming_storage::<SceneChildrenData>()
			.add_ownership_storage::<SceneNodeData>()
			.register_diff_applier::<SceneNodeData, SceneNodeDiffApplier>()
			.register_component_as::<dyn RequesterAPI<SceneNodesData>, HeldLists<SceneNodesData>>()
			.register_component_as::<dyn simple_api::RequesterAPI<SceneNodeData>, HeldNodes>()
			.add_systems(BileDataSchedule, (
				(
					(choose_requests, cancel_held_lists::<SceneNodesData>, hold_listed_nodes).chain().before(cancel_held_nodes),
					cancel_held_nodes,
				).in_set(BileDataSystemSet::Cancel),
				(request_held_lists::<SceneNodesData>, request_held_nodes).chain().in_set(BileDataSystemSet::Request),
				pass_applied_diffs.in_set(BileDataSystemSet::PassData),
				load_nodes.in_set(BileDataSystemSet::Store),
			));
		app.world_mut().spawn((
			Name::new("SceneNodeLoader"),
			UsedRequests::default(),
			HeldLists::<SceneNodesData>::default(),
			HeldNodes::default(),
			LoadedNodes::default(),
		));
		app.world_mut().spawn((Name::new("SceneNodeDiffApplier"), SceneNodeDiffApplier::default()));
	}
}
