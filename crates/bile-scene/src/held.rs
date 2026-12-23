use bevy::prelude::*;
use bile_data::{
	DirtyState, IdMap, ParamId, StateTick,
	simple::api::{self as simple_api, PassDataArgs},
	streaming::api::{self as streaming_api, FinishArgs, PushArgs, StreamId},
};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{SceneNodeData, SceneNodeEntry, SceneNodeId, SceneNodeList, SceneNodesDiff, source::as_of_now};

// ============================ Nodes ============================

/// Requests the data of nodes and of all their ancestors, from the sources that own them.
#[derive(Component, Default)]
pub(crate) struct HeldNodes {
	pub wanted: FxHashSet<SceneNodeId>, // without the ancestors
	pub changed: bool, // if the data of a node is different, set back by what uses it
	nodes: FxHashMap<SceneNodeId, HeldNode>,
	by_param: IdMap<ParamId, SceneNodeId>,
}

struct HeldNode {
	param_id: ParamId,
	data: Option<Option<SceneNodeEntry>>, // None until it was passed
	requested: bool,
	stale: bool,
}

impl simple_api::SimpleRequesterAPI<SceneNodeData> for HeldNodes {
	fn pass_data(&mut self, passed: &[PassDataArgs<'_, SceneNodeData>]) {
		for &PassDataArgs { param_id, dirty_state, data } in passed {
			let Some(&id) = self.by_param.get(param_id) else { continue };
			self.pass(id, *data, dirty_state);
		}
	}

	fn dirty_data(&mut self, dirtied: &[simple_api::DirtyDataArgs<'_, SceneNodeData>]) {
		for &simple_api::DirtyDataArgs { param_id, diff, .. } in dirtied {
			let Some(node) = self.by_param.get(param_id).and_then(|id| self.nodes.get_mut(id)) else { continue };
			// All the changes of a tick have to be seen at once, the storage only has them when it is asked again
			if let (Some(&diff), Some(Some(entry))) = (diff, &mut node.data) {
				entry.apply(diff);
				self.changed = true;
			}
			node.stale = true;
		}
	}
}

impl HeldNodes {
	/// The data of a wanted node or an ancestor. `Some(None)` if it was deleted, `None` if it is not known yet.
	pub fn data(&self, id: SceneNodeId) -> Option<Option<SceneNodeEntry>> {
		self.nodes.get(&id)?.data
	}

	pub fn entry(&self, id: SceneNodeId) -> Option<SceneNodeEntry> {
		self.data(id)?
	}

	pub fn iter(&self) -> impl Iterator<Item = (SceneNodeId, Option<SceneNodeEntry>)> {
		self.nodes.iter().filter_map(|(&id, node)| Some((id, node.data?)))
	}

	/// The node and its ancestors. `Some(None)` if one of them was deleted, `None` if one is not known yet.
	pub fn with_ancestors(&self, id: SceneNodeId) -> Option<Option<Vec<SceneNodeId>>> {
		let mut found = Vec::new();
		let mut next = Some(id);
		while let Some(id) = next {
			// Changes from different sources can make a loop for a moment
			if found.contains(&id) { return None; }
			found.push(id);
			let Some(entry) = self.data(id)? else { return Some(None) };
			next = entry.parent;
		}
		Some(Some(found))
	}

	/// Asks again for the data, also if it did not change.
	pub fn refresh(&mut self, id: SceneNodeId) {
		if let Some(node) = self.nodes.get_mut(&id) { (node.requested, node.stale) = (false, true); }
	}

	fn pass(&mut self, id: SceneNodeId, data: Option<SceneNodeEntry>, dirty_state: DirtyState) {
		let Some(node) = self.nodes.get_mut(&id) else { return };
		self.changed |= node.data != Some(data);
		*node = HeldNode { param_id: node.param_id, data: Some(data), requested: false, stale: dirty_state != DirtyState::UpToDate };
	}

	fn used(&self) -> FxHashSet<SceneNodeId> {
		let mut used = FxHashSet::default();
		for &id in &self.wanted {
			let mut next = Some(id);
			while let Some(id) = next && used.insert(id) {
				next = self.entry(id).and_then(|entry| entry.parent);
			}
		}
		used
	}
}

pub(crate) fn cancel_held_nodes(mut holders: Query<(Entity, &mut HeldNodes)>, mut requester: simple_api::Requester<SceneNodeData>) {
	for (holder, mut held) in &mut holders {
		let used = held.used();
		let HeldNodes { nodes, by_param, .. } = &mut *held;
		let mut cancels = Vec::new();
		nodes.retain(|id, node| {
			if used.contains(id) { return true; }
			by_param.remove(node.param_id);
			cancels.push(simple_api::CancelArgs { param_id: node.param_id, latest: DirtyState::UpToDate, oldest: None });
			false
		});
		if !cancels.is_empty() { requester.cancel(holder, &cancels); }
	}
}

pub(crate) fn request_held_nodes(mut holders: Query<(Entity, &mut HeldNodes)>, mut requester: simple_api::Requester<SceneNodeData>, tick: Res<StateTick>) {
	for (holder, mut held) in &mut holders {
		let mut next: Vec<SceneNodeId> = held.used().into_iter().collect();
		while !next.is_empty() {
			next.retain(|id| held.nodes.get(id).is_none_or(|node| node.stale && !node.requested));
			let requests: Vec<_> = next.iter().map(|id| simple_api::StorageRequestArgs { params: id, allowed_tick: as_of_now(&tick) }).collect();
			if requests.is_empty() { break; }
			let answers = requester.request(holder, &requests);
			let mut parents = Vec::new();
			for (id, (param_id, answer)) in next.into_iter().zip(answers) {
				held.by_param.insert(param_id, id);
				let node = held.nodes.entry(id).or_insert(HeldNode { param_id, data: None, requested: false, stale: false });
				(node.param_id, node.requested, node.stale) = (param_id, true, false);
				let Some((data, dirty_state)) = answer else { continue };
				held.pass(id, data, dirty_state);
				parents.extend(data.and_then(|entry| entry.parent).filter(|parent| !held.nodes.contains_key(parent)));
			}
			parents.sort_by_key(|id| id.0);
			parents.dedup();
			next = parents;
		}
	}
}

// ============================ Lists ============================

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
	nodes: Option<Vec<SceneNodeId>>, // twice if two sources list it, while one gives it to the other. None until the first answer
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
				None => {}
			}
			self.changed = true;
		}
	}
}

impl<T: SceneNodeList> HeldLists<T> {
	fn streaming(&mut self, stream_id: StreamId, param_id: ParamId) -> Option<&mut HeldList> {
		self.lists.get_mut(self.by_param.get(param_id)?).filter(|list| list.streaming && list.stream_id == stream_id)
	}

	/// `None` if it was not answered yet.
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
