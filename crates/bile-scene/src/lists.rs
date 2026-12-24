use bevy::prelude::*;
use bile_data::{
	DirtyState, IdMap, ParamId,
	streaming::api::{self as streaming_api, FinishArgs, PushArgs, StreamId},
};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{SceneNodeId, SceneNodeList, SceneNodesDiff};

/// Requests lists of nodes from all the sources.
#[derive(Component)]
pub(crate) struct HeldLists<T: SceneNodeList> {
	pub wanted: FxHashSet<T::Params>,
	pub changed: bool, // if a list is different, set back by what uses it
	lists: FxHashMap<T::Params, HeldList>,
	by_param: IdMap<ParamId, T::Params>,
}

struct HeldList {
	param_id: ParamId,
	stream_id: StreamId,
	nodes: Option<Vec<SceneNodeId>>, // twice if two sources list it, while one gives it to the other. None if it is not known
	incoming: Vec<SceneNodeId>, // replaces the nodes when the stream is finished
	streaming: bool,
	stale: bool,
}

impl<T: SceneNodeList> Default for HeldLists<T> {
	fn default() -> Self {
		Self { wanted: FxHashSet::default(), changed: false, lists: FxHashMap::default(), by_param: IdMap::default() }
	}
}

impl<T: SceneNodeList> streaming_api::SimpleRequesterAPI<T> for HeldLists<T> {
	fn push(&mut self, pushes: &mut Vec<PushArgs<T>>) {
		for PushArgs { stream_id, param_id, dirty_state, data: id } in pushes.drain(..) {
			let Some(list) = self.streaming(stream_id, param_id) else { continue };
			list.incoming.push(id);
			list.stale |= dirty_state != DirtyState::UpToDate;
		}
	}

	fn finish(&mut self, finishes: &[FinishArgs]) {
		for &FinishArgs { stream_id, param_id } in finishes {
			let Some(list) = self.streaming(stream_id, param_id) else { continue };
			list.streaming = false;
			let nodes = std::mem::take(&mut list.incoming);
			if list.stale { continue; } // is requested again, until then it has the old ones with the diffs
			list.nodes = Some(nodes);
			self.changed = true;
		}
	}

	fn dirty_data(&mut self, dirtied: &[streaming_api::DirtyDataArgs<'_, T>]) {
		for &streaming_api::DirtyDataArgs { param_id, diff, .. } in dirtied {
			let Some(list) = self.by_param.get(param_id).and_then(|params| self.lists.get_mut(params)) else { continue };
			list.stale |= list.streaming || diff.is_none(); // the stream can be from before or after the diff
			let Some(nodes) = &mut list.nodes else { continue };
			match diff {
				Some(&SceneNodesDiff::Added(id)) => nodes.push(id),
				Some(&SceneNodesDiff::Removed(id)) => {
					if let Some(index) = nodes.iter().position(|&listed| listed == id) { nodes.swap_remove(index); }
				}
				None => list.nodes = None, // some of them might not be in any source anymore
			}
			self.changed = true;
		}
	}
}

impl<T: SceneNodeList> HeldLists<T> {
	fn streaming(&mut self, stream_id: StreamId, param_id: ParamId) -> Option<&mut HeldList> {
		self.lists.get_mut(self.by_param.get(param_id)?).filter(|list| list.streaming && list.stream_id == stream_id)
	}

	/// `None` if it was not answered yet, or has to be answered again.
	pub fn nodes(&self, params: &T::Params) -> Option<&[SceneNodeId]> {
		self.lists.get(params)?.nodes.as_deref()
	}
}

pub(crate) fn cancel_held_lists<T: SceneNodeList>(mut holders: Query<(Entity, &mut HeldLists<T>)>, mut requester: streaming_api::Requester<T>) {
	for (holder, mut held) in &mut holders {
		let HeldLists { wanted, lists, by_param, .. } = &mut *held;
		let mut cancels = Vec::new();
		lists.retain(|params, list| {
			let wanted = wanted.contains(params);
			// A stale one is requested again
			if !wanted || (list.stale && !list.streaming) {
				by_param.remove(list.param_id);
				cancels.push(streaming_api::CancelArgs { param_id: list.param_id, latest: DirtyState::UpToDate, oldest: None });
			}
			wanted
		});
		if !cancels.is_empty() { requester.cancel(holder, &cancels); }
	}
}

pub(crate) fn request_held_lists<T: SceneNodeList>(mut holders: Query<(Entity, &mut HeldLists<T>)>, mut requester: streaming_api::Requester<T>) {
	for (holder, mut held) in &mut holders {
		let HeldLists { wanted, lists, by_param, .. } = &mut *held;
		let missing: Vec<T::Params> = wanted.iter()
			.filter(|&params| lists.get(params).is_none_or(|list| list.stale && !list.streaming))
			.cloned().collect();
		if missing.is_empty() { continue; }
		let requests: Vec<_> = missing.iter().map(|params| streaming_api::StorageRequestArgs { params, allowed_tick: DirtyState::UpToDate }).collect();
		let streams = requester.request(holder, &requests);
		for (params, (stream_id, param_id)) in missing.into_iter().zip(streams) {
			by_param.insert(param_id, params.clone());
			let nodes = lists.remove(&params).and_then(|list| list.nodes);
			lists.insert(params, HeldList { param_id, stream_id, nodes, incoming: Vec::new(), streaming: true, stale: false });
		}
	}
}

pub(crate) fn cancel_removed_lists<T: SceneNodeList>(remove: On<Remove<HeldLists<T>>>, mut commands: Commands, holders: Query<&HeldLists<T>>) {
	let Ok(held) = holders.get(remove.entity) else { return };
	let cancels: Vec<_> = held.lists.values()
		.map(|list| streaming_api::CancelArgs { param_id: list.param_id, latest: DirtyState::UpToDate, oldest: None })
		.collect();
	if !cancels.is_empty() { commands.run_system_cached_with(cancel_removed::<T>, (remove.entity, cancels)); }
}

// An observer can not have a requester itself, all the sources have to be registered before it is used
fn cancel_removed<T: SceneNodeList>(In((holder, cancels)): In<(Entity, Vec<streaming_api::CancelArgs>)>, mut requester: streaming_api::Requester<T>) {
	requester.cancel(holder, &cancels);
}
