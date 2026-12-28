use bevy::prelude::*;
use bile_data::{
	DirtyState, IdMap, ParamId, StateTick, cancel_range::CancelRange,
	simple::api::{CancelArgs, DirtyDataArgs, FailArgs, PassDataArgs, Requester, StorageRequestArgs},
	streaming::api::{self as streaming_api, StreamId},
};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{SceneChildrenData, SceneNodeData, SceneNodeId, SceneNodesDiff};

// ============================ Nodes ============================

/// The requests of the store for nodes of other sources. The data is not kept here, [`SceneNodes`](crate::SceneNodes) reads it from
/// the storage.
#[derive(Component, Default)]
pub(super) struct ForeignNodes {
	pub wanted: FxHashSet<SceneNodeId>,
	pub changed: bool, // if new data was passed, reset by apply_edits
	pub failed: Vec<SceneNodeId>, // the requests for these nodes failed, cleared by apply_edits
	requested: FxHashMap<SceneNodeId, ForeignNode>,
	by_param: IdMap<ParamId, SceneNodeId>,
}

struct ForeignNode {
	param_id: ParamId,
	known: bool, // if data was passed
	waiting: bool,
	stale: bool, // if it has to be requested again, once it is not waiting
}

impl ForeignNodes {
	/// If the data was passed, so the store gets notified when it is dirtied.
	pub fn is_known(&self, id: SceneNodeId) -> bool {
		self.requested.get(&id).is_some_and(|node| node.known)
	}

	pub fn iter_known(&self) -> impl Iterator<Item = SceneNodeId> {
		self.requested.iter().filter(|(_, node)| node.known).map(|(&id, _)| id)
	}

	fn get_mut(&mut self, param_id: ParamId) -> Option<&mut ForeignNode> {
		self.requested.get_mut(self.by_param.get(param_id)?)
	}
}

impl ForeignNodes {
	pub(super) fn receive(&mut self, replies: &mut bile_data::simple::api::Replies<SceneNodeData>) {
		self.pass_data(&replies.passed);
		replies.passed.clear();
		if !replies.failed.is_empty() {
			self.fail(&replies.failed);
		}
		replies.failed.clear();
		self.dirty_data(&replies.dirtied);
		replies.dirtied.clear();
	}

	fn pass_data(&mut self, passed: &[PassDataArgs<SceneNodeData>]) {
		for &PassDataArgs { param_id, dirty_state, .. } in passed {
			let Some(node) = self.get_mut(param_id) else { continue };
			*node = ForeignNode { param_id, known: true, waiting: false, stale: dirty_state != DirtyState::UpToDate };
			self.changed = true;
		}
	}

	fn dirty_data(&mut self, dirtied: &[DirtyDataArgs<SceneNodeData>]) {
		for &DirtyDataArgs { param_id, .. } in dirtied {
			if let Some(node) = self.get_mut(param_id) { node.stale = true; }
		}
	}

	fn fail(&mut self, fails: &[FailArgs]) {
		for &FailArgs { param_id, .. } in fails {
			let Some(&id) = self.by_param.get(param_id) else { continue };
			let Some(node) = self.requested.get_mut(&id) else { continue };
			(node.waiting, node.stale) = (false, true);
			self.failed.push(id);
		}
	}
}

pub(super) fn cancel_foreign_nodes(store: Single<(Entity, &mut ForeignNodes)>, mut requester: Requester<SceneNodeData>) {
	let (store, mut foreign) = store.into_inner();
	let ForeignNodes { wanted, requested, by_param, .. } = &mut *foreign;
	let cancels: Vec<CancelArgs> = requested.extract_if(|id, _| !wanted.contains(id))
		.map(|(_, node)| CancelArgs { param_id: node.param_id, range: CancelRange::ALL })
		.collect();
	for cancel in &cancels { by_param.remove(cancel.param_id); }
	if !cancels.is_empty() { requester.cancel(store, &cancels); }
}

pub(super) fn request_foreign_nodes(store: Single<(Entity, &mut ForeignNodes)>, mut requester: Requester<SceneNodeData>, tick: Res<StateTick>) {
	let (store, mut foreign) = store.into_inner();
	let ForeignNodes { wanted, requested, by_param, .. } = &mut *foreign;
	let missing: Vec<SceneNodeId> = wanted.iter().copied().filter(|id| requested.get(id).is_none_or(|node| node.stale && !node.waiting)).collect();
	if missing.is_empty() { return; }
	let requests: Vec<_> = missing.iter().map(|id| StorageRequestArgs { params: id, allowed_tick: DirtyState::Dirty(tick.currently_clean_dirtied_tick()) }).collect();
	let answers = requester.request(store, &requests);
	for (id, param_id) in missing.into_iter().zip(answers) {
		by_param.insert(param_id, id);
		let was_known = requested.get(&id).is_some_and(|node| node.known);
		requested.insert(id, ForeignNode { param_id, known: was_known, waiting: true, stale: false });
	}
}

// ============================ Children ============================

/// The requests of the store for the children of nodes. After it took a node, it still needs the request to dirty the children.
#[derive(Component, Default)]
pub(super) struct ForeignChildren {
	pub wanted: FxHashSet<SceneNodeId>,
	pub changed: bool, // if the children of a node changed, reset by apply_edits
	requested: FxHashMap<SceneNodeId, RequestedChildren>,
	by_param: IdMap<ParamId, SceneNodeId>,
}

struct RequestedChildren {
	param_id: ParamId,
	stream_id: StreamId,
	children: Option<Vec<SceneNodeId>>, // None if it is not known
	incoming: Vec<SceneNodeId>, // from the stream, replace `children` when it is finished and not stale
	streaming: bool,
	stale: bool, // if it has to be requested again after the stream is finished
}

impl ForeignChildren {
	/// `None` if the children are not known, because there was no clean answer yet or they were dirtied without a diff.
	pub fn get(&self, id: SceneNodeId) -> Option<&[SceneNodeId]> {
		self.requested.get(&id)?.children.as_deref()
	}


	fn streaming(&mut self, stream_id: StreamId, param_id: ParamId) -> Option<&mut RequestedChildren> {
		self.requested.get_mut(self.by_param.get(param_id)?).filter(|node| node.streaming && node.stream_id == stream_id)
	}
}

impl ForeignChildren {
	pub(super) fn receive(&mut self, replies: &mut bile_data::streaming::api::Replies<SceneChildrenData>) {
		self.push(&mut replies.pushes);
		self.finish(&replies.finishes);
		replies.finishes.clear();
		self.dirty_data(&replies.dirtied);
		replies.dirtied.clear();
	}

	fn push(&mut self, pushes: &mut Vec<streaming_api::PushArgs<SceneChildrenData>>) {
		for streaming_api::PushArgs { stream_id, param_id, dirty_state, data: child } in pushes.drain(..) {
			let Some(node) = self.streaming(stream_id, param_id) else { continue };
			node.incoming.push(child);
			node.stale |= dirty_state != DirtyState::UpToDate;
		}
	}

	fn finish(&mut self, finishes: &[streaming_api::FinishArgs]) {
		for &streaming_api::FinishArgs { stream_id, param_id } in finishes {
			let Some(node) = self.streaming(stream_id, param_id) else { continue };
			node.streaming = false;
			let incoming = std::mem::take(&mut node.incoming);
			if node.stale { continue; }
			node.children = Some(incoming);
			self.changed = true;
		}
	}

	fn dirty_data(&mut self, dirtied: &[streaming_api::DirtyDataArgs<SceneChildrenData>]) {
		for &streaming_api::DirtyDataArgs { param_id, diff, .. } in dirtied {
			let Some(node) = self.by_param.get(param_id).and_then(|id| self.requested.get_mut(id)) else { continue };
			node.stale |= node.streaming || diff.is_none(); // it is not known if the stream already includes the diff
			let Some(children) = &mut node.children else { continue };
			match diff {
				Some(SceneNodesDiff::Added(id)) => children.push(id),
				Some(SceneNodesDiff::Removed(id)) => {
					if let Some(index) = children.iter().position(|&child| child == id) { children.swap_remove(index); }
				}
				None => node.children = None,
			}
			self.changed = true;
		}
	}
}

pub(super) fn cancel_foreign_children(store: Single<(Entity, &mut ForeignChildren)>, mut requester: streaming_api::Requester<SceneChildrenData>) {
	let (store, mut foreign) = store.into_inner();
	let ForeignChildren { wanted, requested, by_param, .. } = &mut *foreign;
	let mut cancels = Vec::new();
	requested.retain(|id, node| {
		let is_wanted = wanted.contains(id);
		// Stale ones are requested again in request_foreign_children
		if !is_wanted || (node.stale && !node.streaming) {
			by_param.remove(node.param_id);
			cancels.push(streaming_api::CancelArgs { param_id: node.param_id, range: CancelRange::ALL });
		}
		is_wanted
	});
	if !cancels.is_empty() { requester.cancel(store, &cancels); }
}

pub(super) fn request_foreign_children(store: Single<(Entity, &mut ForeignChildren)>, mut requester: streaming_api::Requester<SceneChildrenData>) {
	let (store, mut foreign) = store.into_inner();
	let ForeignChildren { wanted, requested, by_param, .. } = &mut *foreign;
	let missing: Vec<SceneNodeId> = wanted.iter().copied().filter(|id| requested.get(id).is_none_or(|node| node.stale && !node.streaming)).collect();
	if missing.is_empty() { return; }
	let requests: Vec<_> = missing.iter().map(|id| streaming_api::StorageRequestArgs { params: id, allowed_tick: DirtyState::UpToDate }).collect();
	let streams = requester.request(store, &requests);
	for (id, (stream_id, param_id)) in missing.into_iter().zip(streams) {
		by_param.insert(param_id, id);
		let children = requested.remove(&id).and_then(|node| node.children);
		requested.insert(id, RequestedChildren { param_id, stream_id, children, incoming: Vec::new(), streaming: true, stale: false });
	}
}
