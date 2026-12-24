use bevy::prelude::*;
use bevy_trait_query::RegisterExt;
use bile_data::{
	BileDataSchedule, BileDataSystemSet,
	streaming::{api::RequesterAPI, storage::BileAddStreamingStorage},
};
use rustc_hash::FxHashSet;

use crate::{
	SceneChildrenData, SceneNodeId, SceneNodePlugin, SceneNodeRequest, SceneNodesData, SceneStorage,
	lists::{HeldLists, cancel_held_lists, cancel_removed_lists, request_held_lists},
	storage::{AddSceneStorage, NodeQuery},
};

/// Keeps nodes loaded in the world, and their ancestors. All the loaders together load each node once.
#[derive(Component, Clone, Debug, Default)]
#[require(LoaderRequests, LoaderWants, LoaderNodes, HeldLists<SceneNodesData>)]
pub struct SceneLoader {
	/// Loads what is there.
	pub requests: Vec<SceneNodeRequest>,
	/// Loads these wherever they are. They have to be in a source.
	pub nodes: Vec<SceneNodeId>,
}

/// The nodes that are loaded for a [`SceneLoader`]. What else the nodes need, like meshes, is wanted for these.
#[derive(Component, Clone, Debug, Default, PartialEq)]
pub struct LoaderNodes(pub(crate) FxHashSet<SceneNodeId>);

impl LoaderNodes {
	pub fn contains(&self, id: SceneNodeId) -> bool {
		self.0.contains(&id)
	}

	pub fn iter(&self) -> impl Iterator<Item = SceneNodeId> {
		self.0.iter().copied()
	}
}

/// The nodes that the [`SceneStorage`] loads for a [`SceneLoader`] now, without their ancestors.
#[derive(Component, Default)]
pub(crate) struct LoaderWants {
	pub listed: FxHashSet<SceneNodeId>, // for the requests
	pub nodes: Vec<SceneNodeId>, // wherever they are
	pub incomplete: bool, // if a list is not known now, so other nodes can be listed too
}

impl LoaderWants {
	pub fn iter(&self) -> impl Iterator<Item = SceneNodeId> {
		self.listed.iter().chain(&self.nodes).copied()
	}
}

/// A loader that moves has other requests all the time, so it only gets new ones when the ones before are answered.
#[derive(Component, Default)]
pub(crate) struct LoaderRequests {
	used: Vec<SceneNodeRequest>,
	next: Vec<SceneNodeRequest>, // replace the used ones when they are answered
}

fn listed_nodes(requests: &[SceneNodeRequest], lists: &HeldLists<SceneNodesData>) -> impl Iterator<Item = SceneNodeId> {
	requests.iter().flat_map(|request| lists.nodes(request).unwrap_or_default()).copied()
}

fn is_known(requests: &[SceneNodeRequest], lists: &HeldLists<SceneNodesData>) -> bool {
	requests.iter().all(|request| lists.nodes(request).is_some())
}

/// If the loader is somewhere else now, so nothing has to wait for the requests anymore.
fn is_abandoned(requests: &[SceneNodeRequest], loader: &SceneLoader) -> bool {
	!requests.iter().any(|request| loader.requests.iter().any(|wanted| wanted.region.intersects(request.region)))
}

pub(crate) fn update_wants(
	mut storage: ResMut<SceneStorage>,
	nodes: NodeQuery,
	mut loaders: Query<(Ref<SceneLoader>, &mut LoaderRequests, &mut HeldLists<SceneNodesData>, &mut LoaderWants)>,
) {
	for (loader, mut requests, mut lists, mut wants) in &mut loaders {
		let mut changed = std::mem::take(&mut lists.changed) | loader.is_changed();
		let LoaderRequests { used, next } = &mut *requests;
		if *used != *next || *next != loader.requests {
			if is_abandoned(next, &loader) { next.clone_from(&loader.requests); }
			let is_loaded = || is_known(used, &lists) && listed_nodes(used, &lists).all(|id| storage.with_ancestors(id, &nodes).is_some());
			if is_known(next, &lists) && (is_abandoned(used, &loader) || is_loaded()) {
				changed |= *used != *next;
				*used = std::mem::replace(next, loader.requests.clone());
			}
			lists.wanted = used.iter().chain(&*next).copied().collect();
		}
		if !changed { continue; }
		let LoaderWants { listed, nodes, incomplete } = &mut *wants;
		*incomplete = !is_known(used, &lists);
		// What was listed before is still wanted then, but only what a source is known to have
		listed.retain(|&id| *incomplete && storage.is_wanted(id));
		listed.extend(listed_nodes(used, &lists));
		nodes.clone_from(&loader.nodes);
		storage.wants_changed();
	}
}

fn unload_removed(remove: On<Remove<SceneLoader>>, mut commands: Commands, mut storage: ResMut<SceneStorage>) {
	storage.wants_changed();
	commands.entity(remove.entity).try_remove::<(LoaderRequests, LoaderWants, LoaderNodes, HeldLists<SceneNodesData>)>();
}

/// Loads the nodes of the [`SceneLoader`]s. The app has to register the sources of [`SceneNodesData`],
/// [`SceneChildrenData`] and [`SceneNodeData`](crate::SceneNodeData).
#[derive(Default)]
pub struct SceneLoaderPlugin;

impl Plugin for SceneLoaderPlugin {
	fn build(&self, app: &mut App) {
		if !app.is_plugin_added::<SceneNodePlugin>() {
			app.add_plugins(SceneNodePlugin);
		}
		app.add_streaming_storage::<SceneNodesData>()
			.add_streaming_storage::<SceneChildrenData>()
			.add_scene_storage()
			.register_component_as::<dyn RequesterAPI<SceneNodesData>, HeldLists<SceneNodesData>>()
			.add_observer(cancel_removed_lists::<SceneNodesData>)
			.add_observer(unload_removed)
			.add_systems(BileDataSchedule, (
				(update_wants, cancel_held_lists::<SceneNodesData>).chain().in_set(BileDataSystemSet::Cancel),
				request_held_lists::<SceneNodesData>.in_set(BileDataSystemSet::Request),
			));
	}
}
