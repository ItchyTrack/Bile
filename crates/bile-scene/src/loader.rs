use bevy::prelude::*;
use bile_data::{
	BileDataSchedule, BileDataSystemSet, DirtyState, IdAllocator, IdMap, cancel_range::CancelRange,
	streaming::{
		api::{self as streaming_api, FinishArgs, PushArgs, RequesterCancelArgs, RequesterDirtyDataArgs, RequesterParamId, RequesterStreamId, StorageRequestArgs},
		storage::BileAddStreamingStorage,
	},
};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{
	SceneChildrenData, SceneNodeId, SceneNodePlugin, SceneNodeRequest, SceneNodesData, SceneNodesDiff, SceneStorage,
	storage::{AddSceneStorage, NodeQuery},
};

/// Keeps nodes and their ancestors loaded in the world. A node that several loaders want is only loaded once.
#[derive(Component, Clone, Debug, Default)]
#[require(LoaderRequests, LoaderWants, LoaderNodes)]
pub struct SceneLoader {
	/// Loads the nodes that the sources list for these requests.
	pub requests: Vec<SceneNodeRequest>,
	/// Loads these nodes wherever they are. A source has to own them.
	pub nodes: Vec<SceneNodeId>,
}

/// The nodes that are loaded for a [`SceneLoader`]. Use this to load other data that the nodes need, like meshes.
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

/// The nodes that a [`SceneLoader`] currently wants from the [`SceneStorage`]. The storage also loads their ancestors.
#[derive(Component, Default)]
pub(crate) struct LoaderWants {
	pub listed: FxHashSet<SceneNodeId>, // for SceneLoader::requests
	pub nodes: Vec<SceneNodeId>, // from SceneLoader::nodes
	pub incomplete: bool, // if a list is not known, so nodes can be missing in `listed`
}

impl LoaderWants {
	pub fn iter(&self) -> impl Iterator<Item = SceneNodeId> {
		self.listed.iter().chain(&self.nodes).copied()
	}
}

/// The [`SceneNodesData`] requests of a [`SceneLoader`].
///
/// The requests of a moving loader change all the time. So that some of them get answered, the `next` requests only change after
/// they were answered and became the `used` ones, or if the loader moved away from them.
#[derive(Component, Default)]
pub(crate) struct LoaderRequests {
	used: Vec<SceneNodeRequest>,
	next: Vec<SceneNodeRequest>, // replace `used` when they are answered, and the nodes for `used` can be loaded or the loader moved away from them
	ids: IdAllocator<RequesterParamId>,
	stream_ids: IdAllocator<RequesterStreamId>,
	requested: FxHashMap<SceneNodeRequest, RequestedNodes>, // for `used` and `next`
	by_param: IdMap<RequesterParamId, SceneNodeRequest>,
	changed: bool, // if the listed nodes changed since the last update_wants
}

struct RequestedNodes {
	param_id: RequesterParamId,
	stream_id: RequesterStreamId,
	listed: Option<FxHashSet<SceneNodeId>>, // None if it is not known
	incoming: FxHashSet<SceneNodeId>, // from the stream, replace `listed` when it is finished and not stale
	streaming: bool,
	stale: bool, // if it has to be requested again after the stream is finished
}

impl LoaderRequests {
	fn streaming(&mut self, stream_id: RequesterStreamId, param_id: RequesterParamId) -> Option<&mut RequestedNodes> {
		self.requested.get_mut(self.by_param.get(param_id)?).filter(|nodes| nodes.streaming && nodes.stream_id == stream_id)
	}

	/// `None` if the nodes are not known, because there was no clean answer yet or they were dirtied without a diff.
	fn listed(&self, request: &SceneNodeRequest) -> Option<&FxHashSet<SceneNodeId>> {
		self.requested.get(request)?.listed.as_ref()
	}

	fn listed_for_used(&self) -> impl Iterator<Item = SceneNodeId> {
		self.used.iter().filter_map(|request| self.listed(request)).flatten().copied()
	}

	fn is_known(&self, requests: &[SceneNodeRequest]) -> bool {
		requests.iter().all(|request| self.listed(request).is_some())
	}
}

impl LoaderRequests {
	fn push(&mut self, pushes: &mut Vec<PushArgs<SceneNodesData>>) {
		for PushArgs { stream_id, param_id, dirty_state, data: id } in pushes.drain(..) {
			let Some(nodes) = self.streaming(stream_id, param_id) else { continue };
			nodes.incoming.insert(id);
			nodes.stale |= dirty_state != DirtyState::UpToDate;
		}
	}

	fn finish(&mut self, finishes: &[FinishArgs]) {
		for &FinishArgs { stream_id, param_id } in finishes {
			self.stream_ids.free(stream_id);
			let Some(nodes) = self.streaming(stream_id, param_id) else { continue };
			nodes.streaming = false;
			let incoming = std::mem::take(&mut nodes.incoming);
			if nodes.stale { continue; } // It is requested again, until then `listed` stays as it is
			nodes.listed = Some(incoming);
			self.changed = true;
		}
	}

	fn dirty_data(&mut self, dirtied: &[RequesterDirtyDataArgs<SceneNodesData>]) {
		for &RequesterDirtyDataArgs { param_id, diff, .. } in dirtied {
			let Some(nodes) = self.by_param.get(param_id).and_then(|request| self.requested.get_mut(request)) else { continue };
			nodes.stale |= nodes.streaming || diff.is_none(); // it is not known if the stream already includes the diff
			let Some(listed) = &mut nodes.listed else { continue };
			match diff {
				Some(SceneNodesDiff::Added(id)) => {
					listed.insert(id);
				}
				Some(SceneNodesDiff::Removed(id)) => {
					listed.remove(&id);
				}
				None => nodes.listed = None, // some of the listed nodes might not have a source anymore
			}
			self.changed = true;
		}
	}
}

/// If the loader moved so far that none of the regions overlap anymore, so it does not have to wait for these requests.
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
			if is_abandoned(&requests.next, &loader) {
				requests.next.clone_from(&loader.requests);
			}
			let is_loaded = || requests.is_known(&requests.used) && requests.listed_for_used().all(|id| storage.with_ancestors(id, &nodes).is_some());
			if requests.is_known(&requests.next) && (is_abandoned(&requests.used, &loader) || is_loaded()) {
				changed |= requests.used != requests.next;
				requests.used = std::mem::replace(&mut requests.next, loader.requests.clone());
			}
		}
		if !changed { continue; }
		let LoaderWants { listed, nodes, incomplete } = &mut *wants;
		*incomplete = !requests.is_known(&requests.used);
		// While a list is not known, the nodes from before are still wanted. Only those that are already requested, others might
		// not have a source anymore.
		listed.retain(|&id| *incomplete && storage.is_wanted(id));
		listed.extend(requests.listed_for_used());
		nodes.clone_from(&loader.nodes);
		storage.wants_changed();
	}
}

fn cancel_lists(mut loaders: Query<(&mut LoaderRequests, &mut streaming_api::Cancels<SceneNodesData>)>) {
	for (mut requests, mut output) in &mut loaders {
		let LoaderRequests { used, next, ids, stream_ids, requested, by_param, .. } = &mut *requests;
		requested.retain(|request, nodes| {
			let is_wanted = used.contains(request) || next.contains(request);
			// Stale ones are requested again in request_lists
			if !is_wanted || (nodes.stale && !nodes.streaming) {
				by_param.remove(nodes.param_id);
				ids.free(nodes.param_id);
				if nodes.streaming {
					stream_ids.free(nodes.stream_id);
				}
				output.cancels.push(RequesterCancelArgs { param_id: nodes.param_id, range: CancelRange::ALL });
			}
			is_wanted
		});
	}
}

fn request_lists(mut loaders: Query<(&mut LoaderRequests, &mut streaming_api::Requests<SceneNodesData>)>) {
	for (mut requests, mut column) in &mut loaders {
		let LoaderRequests { used, next, ids, stream_ids, requested, by_param, .. } = &mut *requests;
		let missing: FxHashSet<SceneNodeRequest> = used.iter().chain(&*next)
			.filter(|request| requested.get(request).is_none_or(|nodes| nodes.stale && !nodes.streaming))
			.copied().collect();
		if missing.is_empty() { continue; }
		for request in missing {
			let param_id = ids.alloc();
			let stream_id = stream_ids.alloc();
			column.requests.push(StorageRequestArgs { stream_id, param_id, params: request, allowed_tick: DirtyState::UpToDate });
			by_param.insert(param_id, request);
			let listed = requested.remove(&request).and_then(|nodes| nodes.listed);
			requested.insert(request, RequestedNodes { param_id, stream_id, listed, incoming: FxHashSet::default(), streaming: true, stale: false });
		}
	}
}

fn unload_removed(remove: On<Remove<SceneLoader>>, mut commands: Commands, mut storage: ResMut<SceneStorage>) {
	storage.wants_changed();
	commands.entity(remove.entity).try_remove::<(
		LoaderRequests,
		LoaderWants,
		LoaderNodes,
		streaming_api::Requests<SceneNodesData>,
		streaming_api::Cancels<SceneNodesData>,
		streaming_api::Pushed<SceneNodesData>,
		streaming_api::Finished<SceneNodesData>,
		streaming_api::Dirtied<SceneNodesData>,
	)>();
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
		app.register_required_components::<LoaderRequests, streaming_api::Requests<SceneNodesData>>()
			.register_required_components::<LoaderRequests, streaming_api::Cancels<SceneNodesData>>()
			.register_required_components::<LoaderRequests, streaming_api::Dirtied<SceneNodesData>>()
			.register_required_components::<LoaderRequests, streaming_api::Pushed<SceneNodesData>>()
			.register_required_components::<LoaderRequests, streaming_api::Finished<SceneNodesData>>()
			.add_systems(
				bile_data::PassDataSchedule,
				(|mut nodes: Query<(&mut LoaderRequests, &mut streaming_api::Pushed<SceneNodesData>, &mut streaming_api::Finished<SceneNodesData>)>| {
					for (mut node, mut data, mut end) in &mut nodes {
						if !data.pushes.is_empty() {
							node.push(&mut data.pushes);
						}
						if !end.finishes.is_empty() {
							node.finish(&end.finishes);
							end.finishes.clear();
						}
					}
				})
				.after(bile_data::streaming::DataSet::<SceneNodesData>::PassData)
				.run_if(|nodes: Query<(&streaming_api::Pushed<SceneNodesData>, &streaming_api::Finished<SceneNodesData>), With<LoaderRequests>>| {
					nodes.iter().any(|(a, b)| !a.pushes.is_empty() || !b.finishes.is_empty())
				}),
			)
			.add_systems(
				bile_data::PropagateDirtySchedule,
				(|mut nodes: Query<(&mut LoaderRequests, &mut streaming_api::Dirtied<SceneNodesData>)>| {
					for (mut node, mut data) in &mut nodes {
						if !data.dirtied.is_empty() {
							node.dirty_data(&data.dirtied);
							data.dirtied.clear();
						}
					}
				})
				.after(bile_data::streaming::DataSet::<SceneNodesData>::PropagateDirty)
				.run_if(|nodes: Query<&streaming_api::Dirtied<SceneNodesData>, With<LoaderRequests>>| {
					nodes.iter().any(|r| !r.dirtied.is_empty())
				}),
			)
			.add_streaming_storage::<SceneNodesData>()
			.add_streaming_storage::<SceneChildrenData>()
			.add_scene_storage()
			.add_observer(unload_removed)
			.add_systems(BileDataSchedule, (
				(update_wants, cancel_lists).chain().in_set(BileDataSystemSet::Cancel).before(bile_data::setup::cancel),
				request_lists.in_set(BileDataSystemSet::Request).before(bile_data::setup::request),
			));
	}
}
