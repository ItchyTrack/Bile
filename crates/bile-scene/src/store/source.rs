use crate::{SceneCosts, register_scene_source};
use bevy::prelude::*;
use bile_data::{
	BileNotifier,
	DirtyState,
	ParamId,
	StateTick,
	simple::{fulfiller_api as simple_api, ownership::Take},
	streaming::{fulfiller_api as streaming_api, gather},
};
use rustc_hash::FxHashSet;
use smallvec::SmallVec;

use super::{
	ChildrenList, LostNode, NodesList, Reader, SceneStore,
	foreign::{ForeignChildren, ForeignNodes},
	groups::GroupKey,
	search::{ListedNodes, Search},
};
use crate::{SceneChildrenData, SceneNodeData, SceneNodeId, SceneNodeRequest, SceneNodes, SceneNodesData, SceneNodesDiff};

// ============================ Requests ============================

impl SceneStore {
	fn request_lists(&mut self, requests: &[streaming_api::RequestArgs<SceneNodesData>]) {
		self.requests_changed = true;
		for &streaming_api::RequestArgs { stream_id, param_id, params: request, allowed_tick } in requests {
			let list = self.lists.get_or_insert_with(param_id, || NodesList {
				request,
				allowed_ticks: SmallVec::new(),
				unanswered: SmallVec::new(),
				listed: None,
				must_dirty: false,
				lost: None,
			});
			if !list.allowed_ticks.contains(&allowed_tick) { list.allowed_ticks.push(allowed_tick); }
			list.unanswered.push(stream_id);
		}
	}

	fn cancel_lists(&mut self, cancels: &[streaming_api::CancelArgs]) {
		for &streaming_api::CancelArgs { param_id, range } in cancels {
			let Some(list) = self.lists.get_mut(param_id) else { continue };
			list.allowed_ticks.retain(|&mut allowed_tick| !range.contains(allowed_tick));
			if !list.allowed_ticks.is_empty() { continue; }
			self.lists.remove(param_id);
			self.requests_changed = true;
		}
	}
}

impl SceneStore {
	/// If the store owns the node. The unloaded nodes of its groups are also its own.
	fn has(&self, id: SceneNodeId) -> bool {
		// The group of an unloaded node can be removed while the node is still requested
		self.nodes.contains_key(&id) || self.groups.key(id).is_some() || self.readers.contains_key(&id)
	}

	fn owns(&self, id: SceneNodeId, allowed_tick: DirtyState, now: DirtyState) -> bool {
		if let Some(&awaited) = self.awaited.get(&id) {
			return allowed_tick > awaited;
		}
		if self.has(id) {
			return true;
		}
		if let Some(&(_, lost_at, _)) = self.handoff.get(&id) {
			return lost_at == now && allowed_tick <= lost_at;
		}
		self.lost.iter().any(|node| node.id == id && node.dirty_state == now && allowed_tick <= node.dirty_state)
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

impl SceneStore {
	fn request_children(&mut self, requests: &mut Vec<streaming_api::RequestArgs<SceneChildrenData>>) {
		for streaming_api::RequestArgs { stream_id, param_id, params: id, allowed_tick } in requests.drain(..) {
			if !self.children_lists.contains(param_id) {
				let listed = self.children(id);
				let dirty_state = self.handoff.get(&id).map(|h| h.1)
					.or_else(|| self.lost.iter().find(|l| l.id == id).map(|l| l.dirty_state))
					.unwrap_or(DirtyState::UpToDate);
				self.children_lists.insert(param_id, ChildrenList {
					id, allowed_ticks: SmallVec::new(), unanswered: SmallVec::new(), listed, dirty_state,
				});
			}
			let list = &mut self.children_lists[param_id];
			if !list.allowed_ticks.contains(&allowed_tick) { list.allowed_ticks.push(allowed_tick); }
			list.unanswered.push(stream_id);
		}
	}

	fn cancel_children(&mut self, cancels: &[streaming_api::CancelArgs]) {
		for &streaming_api::CancelArgs { param_id, range } in cancels {
			let Some(list) = self.children_lists.get_mut(param_id) else { continue };
			list.allowed_ticks.retain(|&mut allowed_tick| !range.contains(allowed_tick));
			if list.allowed_ticks.is_empty() { self.children_lists.remove(param_id); }
		}
	}
}

impl SceneStore {
	fn request_nodes(&mut self, requests: &mut Vec<simple_api::RequestArgs<SceneNodeData>>) {
		for simple_api::RequestArgs { param_id, params: id, allowed_tick } in requests.drain(..) {
			if let Some((entry, dirty_state, awaited)) = self.handoff.remove(&id) {
				self.lost.push(LostNode { id, param_id, entry, dirty_state, awaited });
				continue;
			}
			if let Some(lost) = self.lost.iter().find(|node| node.id == id && allowed_tick <= node.dirty_state) {
				debug_assert_eq!(lost.param_id, param_id);
				continue;
			}
			let reader = self.reader(id, param_id);
			if !reader.waiting.contains(&allowed_tick) { reader.waiting.push(allowed_tick); }
			self.waiting.insert(id);
		}
	}

	fn cancel_nodes(&mut self, cancels: &[simple_api::CancelArgs]) {
		for &simple_api::CancelArgs { param_id, range } in cancels {
			let Some(&id) = self.readers_by_param.get(param_id) else { continue };
			let Some(reader) = self.readers.get_mut(&id) else { continue };
			reader.waiting.retain(|&mut allowed_tick| !range.contains(allowed_tick));
			if range.is_all() { reader.used = false; }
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
	store: Single<(&mut SceneStore, &mut ForeignNodes, &mut ForeignChildren)>, scene: SceneNodes,
	mut dirtier: Single<&mut gather::ProducerDirties<SceneNodesData>, With<SceneStore>>,
	mut bile_work: BileNotifier,
) {
	let (mut store, mut foreign, mut children) = store.into_inner();
	let requests_changed = std::mem::take(&mut store.requests_changed);
	if !requests_changed && !store.changed { return; }

	let mut lists = std::mem::take(&mut store.lists);
	// Groups with listed nodes in them stay split unless the requests changed, so that an edit does not hide the nodes in a group
	let listed_groups: FxHashSet<GroupKey> = lists.iter()
		.filter(|_| !requests_changed)
		.flat_map(|(_, list)| list.listed.iter().flat_map(ListedNodes::keys))
		.flat_map(|&id| store.groups.around(id))
		.collect();
	let mut needed = std::mem::take(&mut store.needed);
	let requests: Vec<SceneNodeRequest> = lists.iter().map(|(_, list)| list.request).collect();
	let mut diffs: Vec<(ParamId, Option<SceneNodesDiff>)> = Vec::new();
	for (param_id, NodesList { request, listed, must_dirty, .. }) in lists.iter_mut() {
		let mut search = Search {
			store: &store, scene: &scene, foreign: &foreign, children: &children, all_requests: &requests, request: *request,
			listed_groups: &listed_groups, needed: &mut needed, found: ListedNodes::default(), complete: true,
		};
		search.visit_children(None, None, &Transform::IDENTITY);
		let found = search.complete.then_some(search.found);
		match (&*listed, &found) {
			_ if std::mem::take(must_dirty) => diffs.push((param_id, None)),
			(Some(listed), Some(found)) => {
				diffs.extend(found.keys().filter(|id| !listed.contains_key(id)).map(|&id| (param_id, Some(SceneNodesDiff::Added(id)))));
				diffs.extend(listed.keys().filter(|id| !found.contains_key(id)).map(|&id| (param_id, Some(SceneNodesDiff::Removed(id)))));
			}
			(Some(_), None) => diffs.push((param_id, None)), // the changes are not known, so the requesters have to request it again
			(None, _) => {}
		}
		*listed = found;
	}
	store.lists = lists;
	needed.nodes.extend(
		store
			.awaited
			.keys()
			.copied()
			.chain(store.lost.iter().filter(|node| node.awaited.is_some()).map(|node| node.id))
			.chain(store.handoff.iter().filter(|(_, (_, _, awaited))| awaited.is_some()).map(|(&id, _)| id)),
	);
	needed.children.extend(store.nodes.keys()); // keeps the requests that the children lists continue
	(foreign.wanted, children.wanted) = (needed.nodes, needed.children);
	if diffs.is_empty() { return; }
	dirtier.extend(diffs.into_iter().map(|(param_id, diff)| streaming_api::DirtyDataArgs { param_id, diff }));
	bile_work.notify();
}

pub(super) fn update_children_lists(
	mut store: Single<&mut SceneStore>, scene: SceneNodes, mut dirtier: Single<&mut streaming_api::Dirties<SceneChildrenData>, With<SceneStore>>,
	mut bile_work: BileNotifier,
) {
	if !store.changed || store.children_lists.is_empty() {
		return;
	}
	let mut lists = std::mem::take(&mut store.children_lists);
	let mut diffs: Vec<(ParamId, SceneNodesDiff)> = Vec::new();
	for (param_id, list) in lists.iter_mut() {
		if list.dirty_state != DirtyState::UpToDate { continue; } // the node was lost, the new source dirties the children
		let mut children = store.children(list.id);
		if store.nodes.contains_key(&list.id) {
			// A child that was not listed and is still dirty might have been moved out of the node, so its data has to be passed first
			children.retain(|&id| list.listed.contains(&id) || !store.is_dirty(&scene, id));
		}
		diffs.extend(children.difference(&list.listed).map(|&id| (param_id, SceneNodesDiff::Added(id))));
		diffs.extend(list.listed.difference(&children).map(|&id| (param_id, SceneNodesDiff::Removed(id))));
		list.listed = children;
	}
	store.children_lists = lists;
	if diffs.is_empty() { return; }
	dirtier.extend(diffs.into_iter().map(|(param_id, diff)| streaming_api::DirtyDataArgs { param_id, diff: Some(diff) }));
	bile_work.notify();
}

pub(super) fn dirty_nodes(
	mut store: Single<&mut SceneStore>, mut dirtier: Single<&mut simple_api::Dirties<SceneNodeData>, With<SceneStore>>,
	mut bile_work: BileNotifier,
) {
	store.changed = false;
	if store.diffs.is_empty() { return; }
	let diffs = std::mem::take(&mut store.diffs);
	let before = dirtier.len();
	dirtier.extend(diffs.iter().filter_map(|(id, diff)| Some(simple_api::DirtyDataArgs { param_id: store.readers.get(id)?.param_id, diff: *diff })));
	if dirtier.len() != before {
		bile_work.notify();
	}
}

// ============================ Passing ============================

pub(super) fn pass_lists(
	mut store: Single<&mut SceneStore>, mut passer: Single<&mut gather::ProducerPushes<SceneNodesData>, With<SceneStore>>,
	mut passer_ends: Single<&mut gather::ProducerFinishes<SceneNodesData>, With<SceneStore>>,
	mut bile_work: BileNotifier,
) {
	let store = &mut **store;
	for (_, NodesList { unanswered, listed, lost, .. }) in store.lists.iter_mut() {
		let Some(listed) = listed else { continue };
		let lost = lost.take();
		for stream_id in unanswered.drain(..) {
			passer.extend(lost.map(|(data, dirty_state)| streaming_api::PushArgs { stream_id, dirty_state, data }));
			passer.extend(listed.keys().map(|&data| streaming_api::PushArgs { stream_id, dirty_state: DirtyState::UpToDate, data }));
			passer_ends.push(stream_id);
			bile_work.notify();
		}
	}
}

pub(super) fn pass_children_lists(
	mut store: Single<&mut SceneStore>, mut passer: Single<&mut streaming_api::Pushes<SceneChildrenData>, With<SceneStore>>,
	mut passer_ends: Single<&mut streaming_api::Finishes<SceneChildrenData>, With<SceneStore>>,
	mut bile_work: BileNotifier,
) {
	for (_, ChildrenList { unanswered, listed, dirty_state, .. }) in store.children_lists.iter_mut() {
		for stream_id in unanswered.drain(..) {
			passer.extend(listed.iter().map(|&data| streaming_api::PushArgs { stream_id, dirty_state: *dirty_state, data }));
			passer_ends.push(stream_id);
			bile_work.notify();
		}
	}
}

pub(super) fn pass_nodes(
	mut store: Single<&mut SceneStore>, mut passer: Single<&mut simple_api::Passes<SceneNodeData>, With<SceneStore>>,
	mut bile_work: BileNotifier,
) {
	let store = &mut **store;
	let SceneStore { waiting, awaited, lost, handoff, .. } = &mut *store;
	handoff.clear();
	let before = passer.len();
	passer.extend(
		lost.extract_if(.., |node| node.awaited.is_none()).map(|LostNode { param_id, entry, dirty_state, .. }| simple_api::PassDataArgs {
			param_id,
			dirty_state,
			data: entry,
		}),
	);
	let ready: Vec<SceneNodeId> = waiting.extract_if(|id| !awaited.contains_key(id)).collect();
	for id in ready {
		let data = store.entry(id);
		let Some(reader) = store.readers.get_mut(&id) else { continue };
		reader.waiting.clear();
		reader.used = true;
		passer.push(simple_api::PassDataArgs { param_id: reader.param_id, dirty_state: DirtyState::UpToDate, data });
	}
	if passer.len() != before {
		bile_work.notify();
	}
}

impl SceneStore {
	pub(super) fn register(app: &mut App) { register_scene_source::<Self, _, _, _, _>(app, Self::cost, Self::cancel, Self::handle, Self::transfer); }

	fn cost(mut costs: SceneCosts<Self>, tick: Res<StateTick>) {
		let now = DirtyState::Dirty(tick.dirtied_tick());
		costs.bid(|source, id, allowed_tick| source.owns(id, allowed_tick, now));
	}

	fn cancel(
		lists: Res<gather::GatherCancels<SceneNodesData>>,
		sources: Query<(
			&mut Self,
			&mut streaming_api::Cancels<SceneChildrenData>,
			&mut simple_api::Cancels<SceneNodeData>,
		)>,
	) {
		for (mut source, mut children, mut nodes) in sources {
			source.cancel_lists(&lists);
			source.cancel_children(&children);
			children.clear();
			source.cancel_nodes(&nodes);
			nodes.clear();
		}
	}

	fn handle(
		lists: Res<gather::GatherRequests<SceneNodesData>>,
		sources: Query<(
			&mut Self,
			&mut streaming_api::Requests<SceneChildrenData>,
			&mut simple_api::Requests<SceneNodeData>,
		)>,
	) {
		for (mut source, mut children, mut nodes) in sources {
			if !lists.is_empty() {
				source.request_lists(&lists);
			}
			source.request_children(&mut children);
			source.request_nodes(&mut nodes);
		}
	}

	fn transfer(
		sources: Query<(&mut Self, &mut Take<SceneNodeData>, &mut simple_api::Failures<SceneNodeData>)>,
		mut allocator: ResMut<crate::SceneNodeAllocator>,
		mut bile_work: BileNotifier,
	) {
		for (mut source, mut changes, mut output) in sources {
			let mut by_tick: rustc_hash::FxHashMap<bile_data::setup::DirtiedTick, Vec<SceneNodeId>> = default();
			for (id, tick) in changes.entries.drain(..) {
				by_tick.entry(tick).or_default().push(id);
			}
			for (tick, lost) in by_tick {
				let failed = source.lose_ownership(&mut allocator, &lost, tick);
				if !failed.is_empty() {
					output.extend(failed.into_iter().map(|param_id| simple_api::FailArgs { param_id, oldest: Some(tick) }));
					bile_work.notify();
				}
			}
		}
	}
}
