use bevy::prelude::*;
use bile_data::{
	BileNotifier, DirtyState, IdAllocator, IdMap, StateTick, cancel_range::CancelRange,
	simple::requester_api::{CancelArgs, Cancels, DirtyDataArgs, FailArgs, PassDataArgs, RequestArgs, RequesterParamId, Requests},
	streaming::requester_api::{self as streaming_api, RequesterStreamId},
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
	ids: IdAllocator<RequesterParamId>,
	requested: FxHashMap<SceneNodeId, ForeignNode>,
	by_param: IdMap<RequesterParamId, SceneNodeId>,
}

struct ForeignNode {
	param_id: RequesterParamId,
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

	fn get_mut(&mut self, param_id: RequesterParamId) -> Option<&mut ForeignNode> {
		self.requested.get_mut(self.by_param.get(param_id)?)
	}
}

impl ForeignNodes {
	pub(super) fn pass_data(&mut self, passed: &[PassDataArgs<SceneNodeData>]) {
		for &PassDataArgs { param_id, dirty_state, .. } in passed {
			let Some(node) = self.get_mut(param_id) else { continue };
			*node = ForeignNode { param_id, known: true, waiting: false, stale: dirty_state != DirtyState::UpToDate };
			self.changed = true;
		}
	}

	pub(super) fn dirty_data(&mut self, dirtied: &[DirtyDataArgs<SceneNodeData>]) {
		for &DirtyDataArgs { param_id, .. } in dirtied {
			if let Some(node) = self.get_mut(param_id) { node.stale = true; }
		}
	}

	pub(super) fn fail(&mut self, fails: &[FailArgs]) {
		for &FailArgs { param_id, .. } in fails {
			let Some(&id) = self.by_param.get(param_id) else { continue };
			let Some(node) = self.requested.get_mut(&id) else { continue };
			(node.waiting, node.stale) = (false, true);
			self.failed.push(id);
		}
	}
}

pub(super) fn cancel_foreign_nodes(
	store: Single<(&mut ForeignNodes, &mut Cancels<SceneNodeData>)>, mut bile_work: BileNotifier,
) {
	let (mut foreign, mut output) = store.into_inner();
	let ForeignNodes { wanted, ids, requested, by_param, .. } = &mut *foreign;
	for (_, node) in requested.extract_if(|id, _| !wanted.contains(id)) {
		by_param.remove(node.param_id);
		ids.free(node.param_id);
		output.push(CancelArgs { param_id: node.param_id, range: CancelRange::ALL });
		bile_work.notify();
	}
}

pub(super) fn request_foreign_nodes(
	store: Single<(&super::SceneStore, &mut ForeignNodes, &mut Requests<SceneNodeData>)>, tick: Res<StateTick>,
	mut bile_work: BileNotifier,
) {
	let (store, mut foreign, mut requests) = store.into_inner();
	let ForeignNodes { wanted, ids, requested, by_param, .. } = &mut *foreign;
	let now = DirtyState::Dirty(tick.dirtied_tick());
	for &id in wanted.iter() {
		// A handoff needs the previous owner's snapshot. Queue it only if the store still awaits it after cancellation.
		let allowed_tick = if let Some(&awaited) = store.awaited.get(&id) {
			if awaited != now { continue; }
			awaited
		} else {
			if requested.get(&id).is_some_and(|node| node.waiting || !node.stale) { continue; }
			DirtyState::Dirty(tick.currently_clean_dirtied_tick())
		};
		let node = requested.entry(id).or_insert_with(|| {
			let param_id = ids.alloc();
			by_param.insert(param_id, id);
			ForeignNode { param_id, known: false, waiting: false, stale: false }
		});
		node.waiting = true;
		node.stale = false;
		requests.push(RequestArgs { param_id: node.param_id, params: id, allowed_tick });
		bile_work.notify();
	}
}

// ============================ Children ============================

/// The requests of the store for the children of nodes. After it took a node, it still needs the request to dirty the children.
#[derive(Component, Default)]
pub(super) struct ForeignChildren {
	pub wanted: FxHashSet<SceneNodeId>,
	pub changed: bool, // if the children of a node changed, reset by apply_edits
	ids: IdAllocator<streaming_api::RequesterParamId>,
	stream_ids: IdAllocator<RequesterStreamId>,
	requested: FxHashMap<SceneNodeId, RequestedChildren>,
	by_param: IdMap<streaming_api::RequesterParamId, SceneNodeId>,
}

struct RequestedChildren {
	param_id: streaming_api::RequesterParamId,
	stream_id: RequesterStreamId,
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

	fn streaming(&mut self, stream_id: RequesterStreamId, param_id: streaming_api::RequesterParamId) -> Option<&mut RequestedChildren> {
		self.requested.get_mut(self.by_param.get(param_id)?).filter(|node| node.streaming && node.stream_id == stream_id)
	}
}

impl ForeignChildren {
	pub(super) fn push(&mut self, pushes: &mut Vec<streaming_api::PushArgs<SceneChildrenData>>) {
		for streaming_api::PushArgs { stream_id, param_id, dirty_state, data: child } in pushes.drain(..) {
			let Some(node) = self.streaming(stream_id, param_id) else { continue };
			node.incoming.push(child);
			node.stale |= dirty_state != DirtyState::UpToDate;
		}
	}

	pub(super) fn finish(&mut self, finishes: &[streaming_api::FinishArgs]) {
		for &streaming_api::FinishArgs { stream_id, param_id } in finishes {
			self.stream_ids.free(stream_id);
			let Some(node) = self.streaming(stream_id, param_id) else { continue };
			node.streaming = false;
			let incoming = std::mem::take(&mut node.incoming);
			if node.stale { continue; }
			node.children = Some(incoming);
			self.changed = true;
		}
	}

	pub(super) fn dirty_data(&mut self, dirtied: &[streaming_api::DirtyDataArgs<SceneChildrenData>]) {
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

pub(super) fn cancel_foreign_children(
	store: Single<(&mut ForeignChildren, &mut streaming_api::Cancels<SceneChildrenData>)>, mut bile_work: BileNotifier,
) {
	let (mut foreign, mut output) = store.into_inner();
	let ForeignChildren { wanted, ids, stream_ids, requested, by_param, .. } = &mut *foreign;
	requested.retain(|id, node| {
		let is_wanted = wanted.contains(id);
		// Stale ones are requested again in request_foreign_children
		if !is_wanted || (node.stale && !node.streaming) {
			by_param.remove(node.param_id);
			ids.free(node.param_id);
			if node.streaming {
				stream_ids.free(node.stream_id);
			}
			output.push(streaming_api::CancelArgs { param_id: node.param_id, range: CancelRange::ALL });
			bile_work.notify();
		}
		is_wanted
	});
}

pub(super) fn request_foreign_children(
	store: Single<(&mut ForeignChildren, &mut streaming_api::Requests<SceneChildrenData>)>, mut bile_work: BileNotifier,
) {
	let (mut foreign, mut requests) = store.into_inner();
	let ForeignChildren { wanted, ids, stream_ids, requested, by_param, .. } = &mut *foreign;
	let missing: Vec<SceneNodeId> = wanted.iter().copied().filter(|id| requested.get(id).is_none_or(|node| node.stale && !node.streaming)).collect();
	if missing.is_empty() { return; }
	for id in missing {
		let param_id = ids.alloc();
		let stream_id = stream_ids.alloc();
		requests.push(streaming_api::RequestArgs { stream_id, param_id, params: id, allowed_tick: DirtyState::UpToDate });
		by_param.insert(param_id, id);
		let children = requested.remove(&id).and_then(|node| node.children);
		requested.insert(id, RequestedChildren { param_id, stream_id, children, incoming: Vec::new(), streaming: true, stale: false });
	}
	bile_work.notify();
}
