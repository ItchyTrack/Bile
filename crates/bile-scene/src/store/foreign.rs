use bevy::prelude::*;
use bile_data::{
	DirtyState, IdMap, ParamId, StateTick,
	simple::api::{CancelArgs, DirtyDataArgs, PassDataArgs, Requester, SimpleRequesterAPI, StorageRequestArgs},
};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{SceneNodeData, SceneNodeId, source::as_of_now};

/// The requests of the store for nodes of other sources. The data is only in the [`SceneStorage`](crate::SceneStorage).
#[derive(Component, Default)]
pub(super) struct ForeignNodes {
	pub wanted: FxHashSet<SceneNodeId>,
	pub changed: bool, // if the data of a node is different, set back by the store
	requested: FxHashMap<SceneNodeId, ForeignNode>,
	by_param: IdMap<ParamId, SceneNodeId>,
}

struct ForeignNode {
	param_id: ParamId,
	known: bool, // if it was passed
	waiting: bool,
	stale: bool,
}

impl ForeignNodes {
	/// If the storage has the data, and the store is told when it changes.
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

impl SimpleRequesterAPI<SceneNodeData> for ForeignNodes {
	fn pass_data(&mut self, passed: &[PassDataArgs<'_, SceneNodeData>]) {
		for &PassDataArgs { param_id, dirty_state, .. } in passed {
			let Some(node) = self.get_mut(param_id) else { continue };
			*node = ForeignNode { param_id, known: true, waiting: false, stale: dirty_state != DirtyState::UpToDate };
			self.changed = true;
		}
	}

	fn dirty_data(&mut self, dirtied: &[DirtyDataArgs<'_, SceneNodeData>]) {
		for &DirtyDataArgs { param_id, .. } in dirtied {
			if let Some(node) = self.get_mut(param_id) { node.stale = true; }
		}
	}
}

pub(super) fn cancel_foreign_nodes(store: Single<(Entity, &mut ForeignNodes)>, mut requester: Requester<SceneNodeData>) {
	let (store, mut foreign) = store.into_inner();
	let ForeignNodes { wanted, requested, by_param, .. } = &mut *foreign;
	let cancels: Vec<CancelArgs> = requested.extract_if(|id, _| !wanted.contains(id))
		.map(|(_, node)| CancelArgs { param_id: node.param_id, latest: DirtyState::UpToDate, oldest: None })
		.collect();
	for cancel in &cancels { by_param.remove(cancel.param_id); }
	if !cancels.is_empty() { requester.cancel(store, &cancels); }
}

pub(super) fn request_foreign_nodes(store: Single<(Entity, &mut ForeignNodes)>, mut requester: Requester<SceneNodeData>, tick: Res<StateTick>) {
	let (store, mut foreign) = store.into_inner();
	let ForeignNodes { wanted, changed, requested, by_param } = &mut *foreign;
	let missing: Vec<SceneNodeId> = wanted.iter().copied().filter(|id| requested.get(id).is_none_or(|node| node.stale && !node.waiting)).collect();
	if missing.is_empty() { return; }
	let requests: Vec<_> = missing.iter().map(|id| StorageRequestArgs { params: id, allowed_tick: as_of_now(&tick) }).collect();
	let answers = requester.request(store, &requests);
	for (id, (param_id, answer)) in missing.into_iter().zip(answers) {
		by_param.insert(param_id, id);
		let was_known = requested.get(&id).is_some_and(|node| node.known);
		let stale = answer.is_some_and(|(_, dirty_state)| dirty_state != DirtyState::UpToDate);
		requested.insert(id, ForeignNode { param_id, known: was_known || answer.is_some(), waiting: answer.is_none(), stale });
		*changed |= answer.is_some();
	}
}
