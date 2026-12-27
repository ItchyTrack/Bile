use bevy::prelude::*;
use bile_data::{
	DirtyState, ParamId,
	cancel_range::in_cancel_range,
	simple::api::{self as simple_api, SimpleFulfillerAPI},
	streaming::{
		api as streaming_api,
		gather::{self, ProducingNodeAPI},
	},
};
use rustc_hash::FxHashSet;
use smallvec::SmallVec;

use crate::{SceneChildrenData, SceneNodeData, SceneNodeId, SceneNodeRequest, SceneNodes, SceneNodesData, SceneNodesDiff};
use super::{
	ChildrenList, GivenNode, NodesList, Reader, SceneStore,
	foreign::{ForeignChildren, ForeignNodes},
	groups::GroupKey,
	search::{ListedNodes, Search},
};

// ============================ Requests ============================

impl ProducingNodeAPI<SceneNodesData> for SceneStore {
	fn request(&mut self, requests: &[streaming_api::RequestArgs<SceneNodesData>]) {
		self.requests_changed = true;
		for &streaming_api::RequestArgs { stream_id, param_id, params: request, allowed_tick } in requests {
			let list = self.lists.get_or_insert_with(param_id, || {
				NodesList { request, allowed_ticks: SmallVec::new(), unanswered: SmallVec::new(), listed: None, outdated: false, given: None }
			});
			if !list.allowed_ticks.contains(&allowed_tick) { list.allowed_ticks.push(allowed_tick); }
			list.unanswered.push(stream_id);
		}
	}

	fn cancel(&mut self, cancels: &[streaming_api::CancelArgs]) {
		for &streaming_api::CancelArgs { param_id, latest, oldest } in cancels {
			let Some(list) = self.lists.get_mut(param_id) else { continue };
			list.allowed_ticks.retain(|allowed_tick| !in_cancel_range(*allowed_tick, latest, oldest));
			if !list.allowed_ticks.is_empty() { continue; }
			self.lists.remove(param_id);
			self.requests_changed = true;
		}
	}
}

impl SceneStore {
	/// If the store is the source of the node, or of an unloaded node that it made.
	fn has(&self, id: SceneNodeId) -> bool {
		// An unloaded node can be gone while something still reads it
		self.nodes.contains_key(&id) || self.groups.key(id).is_some() || self.readers.contains_key(&id)
	}

	fn children(&self, id: SceneNodeId) -> FxHashSet<SceneNodeId> {
		let Some(key) = self.groups.key(id) else { return self.groups.children(id).into_iter().collect() };
		let smaller = self.groups.smaller(key).map(|key| self.groups.group(key).id);
		self.groups.group(key).nodes.iter().copied().chain(smaller).collect()
	}

	fn reader(&mut self, id: SceneNodeId, param_id: ParamId) -> &mut Reader {
		let reader = self.readers.entry(id).or_insert_with(|| Reader { param_id, waiting: SmallVec::new(), used: false });
		if reader.param_id != param_id { self.readers_by_param.remove(reader.param_id); }
		reader.param_id = param_id;
		self.readers_by_param.insert(param_id, id);
		reader
	}
}

impl streaming_api::FulfillerAPI<SceneChildrenData> for SceneStore {
	fn cost(
		&self,
		_: &mut streaming_api::DynFulfillerParams<SceneChildrenData>,
		requests: &[streaming_api::CostArgs<'_, SceneChildrenData>],
	) -> SmallVec<[Option<f32>; 4]> {
		requests.iter().map(|request| self.has(*request.params).then_some(1.0)).collect()
	}

	fn request(&mut self, _: &mut streaming_api::DynFulfillerParams<SceneChildrenData>, requests: &mut Vec<streaming_api::RequestArgs<SceneChildrenData>>) {
		for streaming_api::RequestArgs { stream_id, param_id, params: id, allowed_tick } in requests.drain(..) {
			if !self.children_lists.contains(param_id) {
				let listed = self.children(id);
				self.children_lists.insert(param_id, ChildrenList {
					id, allowed_ticks: SmallVec::new(), unanswered: SmallVec::new(), listed, dirty_state: DirtyState::UpToDate,
				});
			}
			let list = &mut self.children_lists[param_id];
			if !list.allowed_ticks.contains(&allowed_tick) { list.allowed_ticks.push(allowed_tick); }
			list.unanswered.push(stream_id);
		}
	}

	fn cancel(&mut self, _: &mut streaming_api::DynFulfillerParams<SceneChildrenData>, cancels: &[streaming_api::CancelArgs]) {
		for &streaming_api::CancelArgs { param_id, latest, oldest } in cancels {
			let Some(list) = self.children_lists.get_mut(param_id) else { continue };
			list.allowed_ticks.retain(|allowed_tick| !in_cancel_range(*allowed_tick, latest, oldest));
			if list.allowed_ticks.is_empty() { self.children_lists.remove(param_id); }
		}
	}
}

impl SimpleFulfillerAPI<SceneNodeData> for SceneStore {
	fn cost(&self, requests: &[simple_api::CostArgs<'_, SceneNodeData>]) -> SmallVec<[Option<f32>; 4]> {
		requests.iter().map(|request| self.has(*request.params).then_some(1.0)).collect()
	}

	fn request(&mut self, requests: &mut Vec<simple_api::RequestArgs<SceneNodeData>>) {
		for simple_api::RequestArgs { param_id, params: id, allowed_tick } in requests.drain(..) {
			let reader = self.reader(id, param_id);
			if !reader.waiting.contains(&allowed_tick) { reader.waiting.push(allowed_tick); }
			self.waiting.insert(id);
		}
	}

	fn cancel(&mut self, cancels: &[simple_api::CancelArgs]) {
		for &simple_api::CancelArgs { param_id, latest, oldest } in cancels {
			let Some(&id) = self.readers_by_param.get(param_id) else { continue };
			let Some(reader) = self.readers.get_mut(&id) else { continue };
			reader.waiting.retain(|allowed_tick| !in_cancel_range(*allowed_tick, latest, oldest));
			if latest == DirtyState::UpToDate && oldest.is_none() { reader.used = false; }
			if !reader.waiting.is_empty() { continue; }
			self.waiting.remove(&id);
			if reader.used { continue; }
			self.readers.remove(&id);
			self.readers_by_param.remove(param_id);
		}
	}
}

// ============================ Dirtying ============================

pub(super) fn update_lists(
	store: Single<(&mut SceneStore, &mut ForeignNodes, &mut ForeignChildren)>,
	scene: SceneNodes,
	mut dirtier: gather::DataDirtier<SceneNodesData>,
) {
	let (mut store, mut foreign, mut children) = store.into_inner();
	let requests_changed = std::mem::take(&mut store.requests_changed);
	if !requests_changed && !store.changed { return; }

	let mut lists = std::mem::take(&mut store.lists);
	// Nodes that are listed only become one unloaded node when the requests change, not because they were taken or edited
	let listed_groups: FxHashSet<GroupKey> = lists.iter()
		.filter(|_| !requests_changed)
		.flat_map(|(_, list)| list.listed.iter().flat_map(ListedNodes::keys))
		.flat_map(|&id| store.groups.around(id))
		.collect();
	let mut needed = std::mem::take(&mut store.needed);
	let requests: Vec<SceneNodeRequest> = lists.iter().map(|(_, list)| list.request).collect();
	let mut diffs: Vec<(ParamId, Option<SceneNodesDiff>)> = Vec::new();
	for (param_id, NodesList { request, listed, outdated, .. }) in lists.iter_mut() {
		let mut search = Search {
			store: &store, scene: &scene, foreign: &foreign, children: &children, all_requests: &requests, request: *request,
			listed_groups: &listed_groups, needed: &mut needed, found: ListedNodes::default(), complete: true,
		};
		search.visit_children(None, None, &Transform::IDENTITY);
		let found = search.complete.then_some(search.found);
		match (&*listed, &found) {
			_ if std::mem::take(outdated) => diffs.push((param_id, None)),
			(Some(listed), Some(found)) => {
				diffs.extend(found.keys().filter(|id| !listed.contains_key(id)).map(|&id| (param_id, Some(SceneNodesDiff::Added(id)))));
				diffs.extend(listed.keys().filter(|id| !found.contains_key(id)).map(|&id| (param_id, Some(SceneNodesDiff::Removed(id)))));
			}
			(Some(_), None) => diffs.push((param_id, None)), // is answered again when it is known
			(None, _) => {}
		}
		*listed = found;
	}
	store.lists = lists;
	needed.nodes.extend(store.awaited.keys().copied().chain(store.given.iter().filter(|node| node.awaited.is_some()).map(|node| node.id)));
	needed.children.extend(store.nodes.keys()); // to dirty them, also for those that requested them from the previous source
	(foreign.wanted, children.wanted) = (needed.nodes, needed.children);
	if diffs.is_empty() { return; }
	let dirtied_tick = dirtier.current_tick();
	let dirtied: Vec<_> = diffs.iter()
		.map(|(param_id, diff)| streaming_api::DirtyDataArgs { param_id: *param_id, dirtied_tick, diff: diff.as_ref() })
		.collect();
	dirtier.mark_dirty(&dirtied);
}

pub(super) fn update_children_lists(mut store: Single<&mut SceneStore>, scene: SceneNodes, mut dirtier: streaming_api::DataDirtier<SceneChildrenData>) {
	if !store.changed || store.children_lists.is_empty() { return; }
	let mut lists = std::mem::take(&mut store.children_lists);
	let mut diffs: Vec<(ParamId, SceneNodesDiff)> = Vec::new();
	for (param_id, list) in lists.iter_mut() {
		if list.dirty_state != DirtyState::UpToDate { continue; } // the new source dirties it
		let mut children = store.children(list.id);
		if store.nodes.get(&list.id).is_some_and(|node| node.entry.is_some()) {
			// The previous owner has listed what is in it, also those whose new parent was not passed yet
			children.retain(|&id| list.listed.contains(&id) || !store.is_dirty(&scene, id));
			children.extend(list.listed.iter().filter(|&&id| store.is_dirty(&scene, id)));
		}
		diffs.extend(children.difference(&list.listed).map(|&id| (param_id, SceneNodesDiff::Added(id))));
		diffs.extend(list.listed.difference(&children).map(|&id| (param_id, SceneNodesDiff::Removed(id))));
		list.listed = children;
	}
	store.children_lists = lists;
	if diffs.is_empty() { return; }
	let dirtied_tick = dirtier.current_tick();
	let dirtied: Vec<_> = diffs.iter()
		.map(|(param_id, diff)| streaming_api::DirtyDataArgs { param_id: *param_id, dirtied_tick, diff: Some(diff) })
		.collect();
	dirtier.mark_dirty(&dirtied);
}

pub(super) fn dirty_nodes(mut store: Single<&mut SceneStore>, mut dirtier: simple_api::DataDirtier<SceneNodeData>) {
	store.changed = false;
	if store.diffs.is_empty() { return; }
	let diffs = std::mem::take(&mut store.diffs);
	let dirtied_tick = dirtier.current_tick();
	let dirtied: Vec<_> = diffs.iter()
		.filter_map(|(id, diff)| Some(simple_api::DirtyDataArgs { param_id: store.readers.get(id)?.param_id, dirtied_tick, diff: diff.as_ref() }))
		.collect();
	if !dirtied.is_empty() { dirtier.mark_dirty(&dirtied); }
}

// ============================ Passing ============================

pub(super) fn pass_lists(store: Single<(Entity, &mut SceneStore)>, mut passer: gather::DataPasser<SceneNodesData>) {
	let (entity, mut store) = store.into_inner();
	let mut pushes = Vec::new();
	let mut finishes = Vec::new();
	for (_, NodesList { unanswered, listed, given, .. }) in store.lists.iter_mut() {
		let Some(listed) = listed else { continue };
		let given = given.take();
		for stream_id in unanswered.drain(..) {
			pushes.extend(given.map(|(data, dirty_state)| streaming_api::StoragePushArgs { stream_id, dirty_state, data }));
			pushes.extend(listed.keys().map(|&data| streaming_api::StoragePushArgs { stream_id, dirty_state: DirtyState::UpToDate, data }));
			finishes.push(stream_id);
		}
	}
	if finishes.is_empty() { return; }
	passer.push(entity, &mut pushes);
	passer.finish(entity, &finishes);
}

pub(super) fn pass_children_lists(mut store: Single<&mut SceneStore>, mut passer: streaming_api::DataPasser<SceneChildrenData>) {
	let mut pushes = Vec::new();
	let mut finishes = Vec::new();
	for (_, ChildrenList { unanswered, listed, dirty_state, .. }) in store.children_lists.iter_mut() {
		for stream_id in unanswered.drain(..) {
			pushes.extend(listed.iter().map(|&data| streaming_api::StoragePushArgs { stream_id, dirty_state: *dirty_state, data }));
			finishes.push(stream_id);
		}
	}
	if finishes.is_empty() { return; }
	passer.push(&mut pushes);
	passer.finish(&finishes);
}

pub(super) fn pass_nodes(store: Single<(Entity, &mut SceneStore)>, mut passer: simple_api::DataPasser<SceneNodeData>) {
	let (entity, mut store) = store.into_inner();
	let SceneStore { waiting, awaited, given, .. } = &mut *store;
	let mut passes: Vec<_> = given.extract_if(.., |node| node.awaited.is_none())
		.map(|GivenNode { param_id, entry, dirty_state, .. }| simple_api::StoragePassDataArgs { param_id, dirty_state, data: entry })
		.collect();
	let ready: Vec<SceneNodeId> = waiting.extract_if(|id| !awaited.contains_key(id)).collect();
	for id in ready {
		let data = store.entry(id);
		let Some(reader) = store.readers.get_mut(&id) else { continue };
		reader.waiting.clear();
		reader.used = true;
		passes.push(simple_api::StoragePassDataArgs { param_id: reader.param_id, dirty_state: DirtyState::UpToDate, data });
	}
	if !passes.is_empty() { passer.pass_data(entity, &mut passes); }
}
