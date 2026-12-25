use bevy::prelude::*;
use bevy_trait_query::RegisterExt;
use bile_data::{
	BileDataSchedule, BileDataSystemSet, DirtyState, IdMap, ParamId,
	streaming::{
		api::{CancelArgs, DirtyDataArgs, FinishArgs, PushArgs, Requester, RequesterAPI, SimpleRequesterAPI, StorageRequestArgs, StreamId},
		storage::BileAddStreamingStorage,
	},
};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{
	SceneChildrenData, SceneNodeId, SceneNodePlugin, SceneNodeRequest, SceneNodesData, SceneNodesDiff, SceneStorage,
	storage::{AddSceneStorage, NodeQuery},
};

/// Keeps nodes loaded in the world, and their ancestors. All the loaders together load each node once.
#[derive(Component, Clone, Debug, Default)]
#[require(LoaderRequests, LoaderWants, LoaderNodes)]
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

/// The requests of a [`SceneLoader`] to all the sources.
///
/// A loader that moves has other requests all the time, so it only gets new ones when the ones before are answered.
#[derive(Component, Default)]
pub(crate) struct LoaderRequests {
	used: Vec<SceneNodeRequest>,
	next: Vec<SceneNodeRequest>, // replace the used ones when they are answered
	requested: FxHashMap<SceneNodeRequest, RequestedNodes>, // the used and next ones
	by_param: IdMap<ParamId, SceneNodeRequest>,
	changed: bool, // if other nodes are listed
}

struct RequestedNodes {
	param_id: ParamId,
	stream_id: StreamId,
	listed: Option<Vec<SceneNodeId>>, // twice if two sources list it, while one gives it to the other. None if it is not known
	incoming: Vec<SceneNodeId>, // are listed when the stream is finished
	streaming: bool,
	stale: bool,
}

impl LoaderRequests {
	fn streaming(&mut self, stream_id: StreamId, param_id: ParamId) -> Option<&mut RequestedNodes> {
		self.requested.get_mut(self.by_param.get(param_id)?).filter(|nodes| nodes.streaming && nodes.stream_id == stream_id)
	}

	/// `None` if it was not answered yet, or has to be answered again.
	fn listed(&self, request: &SceneNodeRequest) -> Option<&[SceneNodeId]> {
		self.requested.get(request)?.listed.as_deref()
	}

	fn listed_for_used(&self) -> impl Iterator<Item = SceneNodeId> {
		self.used.iter().flat_map(|request| self.listed(request).unwrap_or_default()).copied()
	}

	fn is_known(&self, requests: &[SceneNodeRequest]) -> bool {
		requests.iter().all(|request| self.listed(request).is_some())
	}
}

impl SimpleRequesterAPI<SceneNodesData> for LoaderRequests {
	fn push(&mut self, pushes: &mut Vec<PushArgs<SceneNodesData>>) {
		for PushArgs { stream_id, param_id, dirty_state, data: id } in pushes.drain(..) {
			let Some(nodes) = self.streaming(stream_id, param_id) else { continue };
			nodes.incoming.push(id);
			nodes.stale |= dirty_state != DirtyState::UpToDate;
		}
	}

	fn finish(&mut self, finishes: &[FinishArgs]) {
		for &FinishArgs { stream_id, param_id } in finishes {
			let Some(nodes) = self.streaming(stream_id, param_id) else { continue };
			nodes.streaming = false;
			let incoming = std::mem::take(&mut nodes.incoming);
			if nodes.stale { continue; } // is requested again, until then it has the old ones with the diffs
			nodes.listed = Some(incoming);
			self.changed = true;
		}
	}

	fn dirty_data(&mut self, dirtied: &[DirtyDataArgs<'_, SceneNodesData>]) {
		for &DirtyDataArgs { param_id, diff, .. } in dirtied {
			let Some(nodes) = self.by_param.get(param_id).and_then(|request| self.requested.get_mut(request)) else { continue };
			nodes.stale |= nodes.streaming || diff.is_none(); // the stream can be from before or after the diff
			let Some(listed) = &mut nodes.listed else { continue };
			match diff {
				Some(&SceneNodesDiff::Added(id)) => listed.push(id),
				Some(&SceneNodesDiff::Removed(id)) => {
					if let Some(index) = listed.iter().position(|&listed| listed == id) { listed.swap_remove(index); }
				}
				None => nodes.listed = None, // some of them might not be in any source anymore
			}
			self.changed = true;
		}
	}
}

/// If the loader is somewhere else now, so nothing has to wait for the requests anymore.
fn is_abandoned(requests: &[SceneNodeRequest], loader: &SceneLoader) -> bool {
	!requests.iter().any(|request| loader.requests.iter().any(|wanted| wanted.region.intersects(request.region)))
}

pub(crate) fn update_wants(
	mut storage: ResMut<SceneStorage>,
	nodes: NodeQuery,
	mut loaders: Query<(Ref<SceneLoader>, &mut LoaderRequests, &mut LoaderWants)>,
) {
	for (loader, mut requests, mut wants) in &mut loaders {
		let mut changed = std::mem::take(&mut requests.changed) | loader.is_changed();
		if requests.used != requests.next || requests.next != loader.requests {
			if is_abandoned(&requests.next, &loader) { requests.next.clone_from(&loader.requests); }
			let is_loaded = || {
				requests.is_known(&requests.used) && requests.listed_for_used().all(|id| storage.with_ancestors(id, &nodes).is_some())
			};
			if requests.is_known(&requests.next) && (is_abandoned(&requests.used, &loader) || is_loaded()) {
				changed |= requests.used != requests.next;
				requests.used = std::mem::replace(&mut requests.next, loader.requests.clone());
			}
		}
		if !changed { continue; }
		let LoaderWants { listed, nodes, incomplete } = &mut *wants;
		*incomplete = !requests.is_known(&requests.used);
		// What was listed before is still wanted then, but only what a source is known to have
		listed.retain(|&id| *incomplete && storage.is_wanted(id));
		listed.extend(requests.listed_for_used());
		nodes.clone_from(&loader.nodes);
		storage.wants_changed();
	}
}

fn cancel_lists(mut loaders: Query<(Entity, &mut LoaderRequests)>, mut requester: Requester<SceneNodesData>) {
	for (loader, mut requests) in &mut loaders {
		let LoaderRequests { used, next, requested, by_param, .. } = &mut *requests;
		let mut cancels = Vec::new();
		requested.retain(|request, nodes| {
			let is_wanted = used.contains(request) || next.contains(request);
			// A stale one is requested again
			if !is_wanted || (nodes.stale && !nodes.streaming) {
				by_param.remove(nodes.param_id);
				cancels.push(CancelArgs { param_id: nodes.param_id, latest: DirtyState::UpToDate, oldest: None });
			}
			is_wanted
		});
		if !cancels.is_empty() { requester.cancel(loader, &cancels); }
	}
}

fn request_lists(mut loaders: Query<(Entity, &mut LoaderRequests)>, mut requester: Requester<SceneNodesData>) {
	for (loader, mut requests) in &mut loaders {
		let LoaderRequests { used, next, requested, by_param, .. } = &mut *requests;
		let missing: FxHashSet<SceneNodeRequest> = used.iter().chain(&*next)
			.filter(|request| requested.get(request).is_none_or(|nodes| nodes.stale && !nodes.streaming))
			.copied().collect();
		if missing.is_empty() { continue; }
		let args: Vec<_> = missing.iter().map(|params| StorageRequestArgs { params, allowed_tick: DirtyState::UpToDate }).collect();
		let streams = requester.request(loader, &args);
		for (request, (stream_id, param_id)) in missing.into_iter().zip(streams) {
			by_param.insert(param_id, request);
			let listed = requested.remove(&request).and_then(|nodes| nodes.listed);
			requested.insert(request, RequestedNodes { param_id, stream_id, listed, incoming: Vec::new(), streaming: true, stale: false });
		}
	}
}

fn unload_removed(remove: On<Remove<SceneLoader>>, mut commands: Commands, mut storage: ResMut<SceneStorage>, loaders: Query<&LoaderRequests>) {
	storage.wants_changed();
	if let Ok(requests) = loaders.get(remove.entity) {
		let cancels: Vec<_> = requests.requested.values()
			.map(|nodes| CancelArgs { param_id: nodes.param_id, latest: DirtyState::UpToDate, oldest: None })
			.collect();
		if !cancels.is_empty() { commands.run_system_cached_with(cancel_removed, (remove.entity, cancels)); }
	}
	commands.entity(remove.entity).try_remove::<(LoaderRequests, LoaderWants, LoaderNodes)>();
}

// An observer can not have a requester itself, all the sources have to be registered before it is used
fn cancel_removed(In((loader, cancels)): In<(Entity, Vec<CancelArgs>)>, mut requester: Requester<SceneNodesData>) {
	requester.cancel(loader, &cancels);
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
			.register_component_as::<dyn RequesterAPI<SceneNodesData>, LoaderRequests>()
			.add_observer(unload_removed)
			.add_systems(BileDataSchedule, (
				(update_wants, cancel_lists).chain().in_set(BileDataSystemSet::Cancel),
				request_lists.in_set(BileDataSystemSet::Request),
			));
	}
}
