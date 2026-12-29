use std::collections::{BTreeSet, HashMap, HashSet};

use bevy::prelude::*;
use bile_data::{
	DirtyState, IdAllocator, ParamId, StateTick, cancel_range::CancelRange, setup::DirtiedTick, simple::{
		api as simple_api,
		ownership::Take,
	},
	streaming::{
		api::{self as streaming_api, StreamId},
		gather,
	},
};
use bile_scene::{
	SceneChildrenData,
	SceneCosts,
	SceneNodeData,
	SceneNodeDiff,
	SceneNodeEntry,
	SceneNodeId,
	SceneNodeRequest,
	SceneNodes,
	SceneNodesData,
	SceneNodesDiff,
	register_scene_source,
};
use smallvec::SmallVec;

use crate::setup::{PLANET, WORLD};

/// Shows a written down scene, and splits what is too large for any of the requests.
#[derive(Component, Default)]
pub struct TestSource {
	pub entries: HashMap<SceneNodeId, SceneNodeEntry>,
	pub children: HashMap<SceneNodeId, Vec<SceneNodeId>>,
	pub lost: HashMap<SceneNodeId, DirtyState>, // since when they belong to another source
	pub passing: Vec<TestGiven>,
	pub awaited: HashMap<SceneNodeId, DirtyState>, // taken, but the previous source did not pass them yet
	pub own_requests: HashMap<simple_api::RequesterParamId, SceneNodeId>, // for what it takes
	own_ids: IdAllocator<simple_api::RequesterParamId>,
	pub slow: HashSet<SceneNodeId>, // not passed yet
	pub slow_lists: bool,
	pub slow_children: bool,
	pub lists: HashMap<ParamId, TestList<SceneNodeRequest>>,
	pub children_lists: HashMap<ParamId, TestList<SceneNodeId>>,
	pub readers: HashMap<SceneNodeId, TestReader>,
	pub diffs: Vec<(SceneNodeId, Option<SceneNodeDiff>)>,
}

/// A lost node that is still passed for the requests from before that.
pub struct TestGiven {
	pub id: SceneNodeId,
	pub param_id: ParamId,
	pub entry: Option<SceneNodeEntry>,
	pub dirty_state: DirtyState,
	pub awaited: Option<DirtyState>,
}

/// All the lists are only requested as [`DirtyState::UpToDate`].
pub struct TestList<T> {
	pub params: T,
	pub unanswered: Vec<StreamId>,
	pub listed: Option<HashSet<SceneNodeId>>,
	pub must_dirty: bool,
	pub lost: Option<(SceneNodeId, DirtyState)>, // while a stream was not answered
}

#[derive(Default)]
pub struct TestReader {
	pub param_id: Option<ParamId>,
	pub waiting: BTreeSet<DirtyState>,
	pub used: bool,
}

impl TestSource {
	fn children(&self, id: SceneNodeId) -> impl Iterator<Item = SceneNodeId> {
		self.children.get(&id).into_iter().flatten().copied().filter(|id| self.entries.contains_key(id))
	}

	fn is_in(&self, id: SceneNodeId, ancestor: SceneNodeId) -> bool {
		id == ancestor || self.children.get(&ancestor).into_iter().flatten().any(|&child| self.is_in(id, child))
	}

	/// Goes on with what the other source has listed. It knows the scene, other sources have to request what is in the node.
	fn take(&mut self, id: SceneNodeId, entry: SceneNodeEntry, awaited: DirtyState) {
		self.lost.remove(&id);
		self.awaited.insert(id, awaited);
		self.entries.insert(id, entry);
		for list in self.children_lists.values_mut().filter(|list| list.params == id) { list.listed = None; }
		let requests: Vec<_> = self.lists.values().map(|list| list.params).collect();
		for (param_id, mut list) in std::mem::take(&mut self.lists) {
			let found = self.find_nodes(list.params, &requests).into_iter().filter(|&found| self.is_in(found, id));
			if let Some(listed) = &mut list.listed { listed.extend(found); }
			self.lists.insert(param_id, list);
		}
	}

	/// Also a node that was deleted, while something reads it.
	fn has(&self, id: SceneNodeId) -> bool {
		(self.entries.contains_key(&id) || self.readers.contains_key(&id)) && !self.lost.contains_key(&id)
	}

	fn find_nodes(&self, request: SceneNodeRequest, all_requests: &[SceneNodeRequest]) -> Vec<SceneNodeId> {
		let mut found = Vec::new();
		let mut queue: Vec<_> = [*WORLD, *PLANET].into_iter().filter(|id| !self.lost.contains_key(id)).map(|id| (id, Transform::IDENTITY)).collect();
		while let Some((id, parent_transform)) = queue.pop() {
			let entry = self.entries[&id];
			let world_transform = parent_transform * entry.transform;
			if !request.overlaps(&world_transform, entry.bounds) { continue; }
			let is_split = entry.unloaded
				&& all_requests.iter().any(|request| request.max_size < entry.bounds.size().max_element() && request.overlaps(&world_transform, entry.bounds));
			if !is_split { found.push(id); }
			if entry.unloaded && !is_split { continue; }
			queue.extend(self.children(id).filter(|child| !self.lost.contains_key(child)).map(|child| (child, if entry.unloaded { parent_transform } else { world_transform })));
		}
		found
	}

	pub fn change(&mut self, id: SceneNodeId, diff: SceneNodeDiff) {
		self.entries.get_mut(&id).unwrap().apply(diff);
		self.diffs.push((id, Some(diff)));
	}
}

impl TestSource {
	fn request_lists(&mut self, requests: &[streaming_api::RequestArgs<SceneNodesData>]) {
		for request in requests {
			let list = self.lists.entry(request.param_id).or_insert_with(|| TestList { params: request.params, unanswered: Vec::new(), listed: None, must_dirty: false, lost: None });
			list.unanswered.push(request.stream_id);
		}
	}
	fn cancel_lists(&mut self, cancels: &[streaming_api::CancelArgs]) {
		for cancel in cancels { self.lists.remove(&cancel.param_id); }
	}
}

impl TestSource {
	fn request_children(&mut self, requests: &mut Vec<streaming_api::RequestArgs<SceneChildrenData>>) {
		for request in requests.drain(..) {
			let list = self.children_lists.entry(request.param_id).or_insert_with(|| TestList { params: request.params, unanswered: Vec::new(), listed: None, must_dirty: false, lost: None });
			list.unanswered.push(request.stream_id);
		}
	}
	fn cancel_children(&mut self, cancels: &[streaming_api::CancelArgs]) {
		for cancel in cancels { self.children_lists.remove(&cancel.param_id); }
	}
}

impl TestSource {
	fn request_nodes(&mut self, requests: &mut Vec<simple_api::RequestArgs<SceneNodeData>>) {
		for simple_api::RequestArgs { param_id, params: id, allowed_tick } in requests.drain(..) {
			if self.lost.contains_key(&id) && self.passing.iter().any(|p| p.id == id) { continue; }
			let reader = self.readers.entry(id).or_default();
			reader.param_id = Some(param_id);
			reader.waiting.insert(allowed_tick);
		}
	}
	fn cancel_nodes(&mut self, cancels: &[simple_api::CancelArgs]) {
		for &simple_api::CancelArgs { param_id, range } in cancels {
			self.readers.retain(|_, reader| {
				if reader.param_id != Some(param_id) { return true; }
				reader.waiting.retain(|&allowed_tick| !range.contains(allowed_tick));
				if range.is_all() { reader.used = false; }
				reader.used || !reader.waiting.is_empty()
			});
		}
	}
}

impl TestSource {
	fn lose_ownership(&mut self, params: &[SceneNodeId], tick: DirtiedTick) -> SmallVec<[ParamId; 4]> {
		let dirty_state = DirtyState::Dirty(tick);
		let mut requested = SmallVec::new();
		for &id in params {
			if !self.entries.contains_key(&id) || self.lost.contains_key(&id) { continue; }
			self.lost.insert(id, dirty_state);
			for (param_id, mut list) in std::mem::take(&mut self.lists) {
				if let Some(listed) = &mut list.listed {
					listed.retain(|&listed| !self.is_in(listed, id));
					list.must_dirty |= listed.iter().any(|&listed| self.entries[&listed].unloaded && self.is_in(id, listed));
				}
				if !list.unanswered.is_empty() { list.lost = Some((id, dirty_state)); }
				self.lists.insert(param_id, list);
			}
			let awaited = self.awaited.remove(&id);
			let Some(TestReader { param_id: Some(param_id), waiting, .. }) = self.readers.remove(&id) else { continue };
			requested.push(param_id);
			if waiting.iter().any(|&allowed_tick| allowed_tick <= dirty_state) { self.passing.push(TestGiven { id, param_id, entry: self.entries.get(&id).copied(), dirty_state, awaited }); }
		}
		requested
	}
}

// ============================ Passing ============================

pub fn receive_taken(mut source: Single<&mut TestSource>, scene: SceneNodes) {
	let TestSource { own_requests, awaited, passing, entries, .. } = &mut **source;
	for &id in own_requests.values() {
		let Some((dirty_state, Some(entry))) = scene.get(id) else { continue };
		let is_passed = |awaited: &DirtyState| dirty_state >= *awaited;
		if awaited.get(&id).is_some_and(is_passed) {
			awaited.remove(&id);
			entries.insert(id, entry);
		}
		for lost in passing.iter_mut().filter(|lost| lost.id == id) {
			if lost.awaited.take_if(|awaited| is_passed(awaited)).is_some() { lost.entry = Some(entry); }
		}
	}
}

fn list_diffs(param_id: ParamId, listed: &HashSet<SceneNodeId>, found: &HashSet<SceneNodeId>) -> Vec<(ParamId, Option<SceneNodesDiff>)> {
	let added = found.difference(listed).map(|&id| SceneNodesDiff::Added(id));
	added.chain(listed.difference(found).map(|&id| SceneNodesDiff::Removed(id))).map(|diff| (param_id, Some(diff))).collect()
}

pub fn dirty_test_data(
	mut source: Single<&mut TestSource>, mut lists: Single<&mut gather::ProducerDirties<SceneNodesData>, With<TestSource>>,
	mut children: Single<&mut streaming_api::Dirties<SceneChildrenData>, With<TestSource>>,
	mut nodes: Single<&mut simple_api::Dirties<SceneNodeData>, With<TestSource>>,
) {
	for (id, diff) in std::mem::take(&mut source.diffs) {
		let Some(param_id) = source.readers.get(&id).and_then(|reader| reader.param_id) else { continue };
		nodes.dirtied.push(simple_api::DirtyDataArgs { param_id, diff });
	}

	let mut diffs = Vec::new();
	let requests: Vec<_> = source.lists.values().map(|list| list.params).collect();
	for (param_id, mut list) in std::mem::take(&mut source.lists) {
		let found: HashSet<_> = source.find_nodes(list.params, &requests).into_iter().collect();
		if std::mem::take(&mut list.must_dirty) {
			diffs.push((param_id, None));
		} else if let Some(listed) = &list.listed {
			diffs.extend(list_diffs(param_id, listed, &found));
		}
		list.listed = Some(found);
		source.lists.insert(param_id, list);
	}
	lists.dirtied.extend(diffs.iter().map(|&(param_id, ref diff)| streaming_api::DirtyDataArgs { param_id, diff: *diff }));

	let mut diffs = Vec::new();
	for (param_id, mut list) in std::mem::take(&mut source.children_lists) {
		if !source.lost.contains_key(&list.params) || list.listed.is_none() {
			let found: HashSet<_> = source.children(list.params).collect();
			if let Some(listed) = &list.listed { diffs.extend(list_diffs(param_id, listed, &found)); }
			list.listed = Some(found);
		}
		source.children_lists.insert(param_id, list);
	}
	children.dirtied.extend(diffs.iter().map(|&(param_id, ref diff)| streaming_api::DirtyDataArgs { param_id, diff: *diff }));
}

pub fn pass_test_data(
	source: Single<&mut TestSource>, mut lists: Single<&mut gather::ProducerPushes<SceneNodesData>, With<TestSource>>,
	mut lists_ends: Single<&mut gather::ProducerFinishes<SceneNodesData>, With<TestSource>>,
	mut children: Single<&mut streaming_api::Pushes<SceneChildrenData>, With<TestSource>>,
	mut children_ends: Single<&mut streaming_api::Finishes<SceneChildrenData>, With<TestSource>>,
	mut nodes: Single<&mut simple_api::Passes<SceneNodeData>, With<TestSource>>,
) {
	let mut source = source.into_inner();
	let source = &mut *source;
	for list in source.lists.values_mut().filter(|_| !source.slow_lists) {
		let Some(listed) = &list.listed else { continue };
		let lost = list.lost.take();
		for stream_id in list.unanswered.drain(..) {
			lists.pushes.extend(lost.map(|(data, dirty_state)| streaming_api::StoragePushArgs { stream_id, dirty_state, data }));
			let pushes = listed.iter().map(|&data| streaming_api::StoragePushArgs { stream_id, dirty_state: DirtyState::UpToDate, data });
			lists.pushes.extend(pushes);
			lists_ends.finishes.push(stream_id);
		}
	}
	for list in source.children_lists.values_mut().filter(|_| !source.slow_children) {
		let Some(listed) = &list.listed else { continue };
		let dirty_state = source.lost.get(&list.params).copied().unwrap_or(DirtyState::UpToDate);
		for stream_id in list.unanswered.drain(..) {
			let pushes = listed.iter().map(|&data| streaming_api::StoragePushArgs { stream_id, dirty_state, data });
			children.pushes.extend(pushes);
			children_ends.finishes.push(stream_id);
		}
	}
	let mut passes: Vec<_> = source.passing.extract_if(.., |lost| lost.awaited.is_none() && !source.slow.contains(&lost.id))
		.map(|TestGiven { param_id, entry, dirty_state, .. }| simple_api::StoragePassDataArgs { param_id, dirty_state, data: entry })
		.collect();
	let lost_ids: Vec<SceneNodeId> = source.readers.iter()
		.filter(|(id, reader)| !reader.waiting.is_empty() && !source.slow.contains(*id) && !source.awaited.contains_key(*id))
		.filter_map(|(&id, _)| source.lost.contains_key(&id).then_some(id))
		.collect();
	for id in lost_ids {
		let reader = source.readers.remove(&id).unwrap();
		let dirty_state = source.lost[&id];
		passes.push(simple_api::StoragePassDataArgs { param_id: reader.param_id.unwrap(), dirty_state, data: source.entries.get(&id).copied() });
	}
	for (id, reader) in &mut source.readers {
		if reader.waiting.is_empty() || source.slow.contains(id) || source.awaited.contains_key(id) { continue; }
		reader.waiting.clear();
		reader.used = true;
		passes.push(simple_api::StoragePassDataArgs { param_id: reader.param_id.unwrap(), dirty_state: DirtyState::UpToDate, data: source.entries.get(id).copied() });
	}
	if !passes.is_empty() {
		nodes.passes.append(&mut passes);
	}
}

// ============================ Taking back ============================

/// What the [`TestSource`] takes back, when all the sources have the same requests.
#[derive(Resource, Default)]
pub struct GivenBack(pub Vec<SceneNodeId>);

pub fn take_back(
	mut given_back: ResMut<GivenBack>,
	source: Single<(Entity, &mut TestSource, &mut simple_api::Requests<SceneNodeData>)>,
	scene: SceneNodes,
	mut takes: Query<(Entity, &mut Take<SceneNodeData>)>,
	tick: Res<StateTick>,
) {
	let ids = std::mem::take(&mut given_back.0);
	if ids.is_empty() { return; }
	let (entity, mut source, mut requests) = source.into_inner();
	let dirtied_tick = tick.dirtied_tick();
	let now = DirtyState::Dirty(dirtied_tick);
	for &id in &ids {
		let param_id = source.own_ids.alloc();
		requests.requests.push(simple_api::StorageRequestArgs { param_id, params: id, allowed_tick: now });
		let (_, entry) = scene.get(id).expect("What takes a node has to know it");
		source.take(id, entry.unwrap(), now);
		source.own_requests.insert(param_id, id);
	}
	for (other, mut column) in &mut takes {
		if other != entity {
			column.entries.extend(ids.iter().map(|&id| (id, dirtied_tick)));
		}
	}
}

pub fn cancel_received(source: Single<(&mut TestSource, &mut simple_api::Cancels<SceneNodeData>)>) {
	let (mut source, mut output) = source.into_inner();
	let TestSource { own_requests, own_ids, awaited, passing, .. } = &mut *source;
	for (param_id, _) in own_requests.extract_if(|_, id| !awaited.contains_key(id) && !passing.iter().any(|lost| lost.id == *id && lost.awaited.is_some())) {
		own_ids.free(param_id);
		output.cancels.push(simple_api::RequesterCancelArgs { param_id, range: CancelRange::ALL });
	}
}

impl TestSource {
	pub(super) fn register(app: &mut App) {
		app.register_required_components::<TestSource, simple_api::Requests<SceneNodeData>>()
			.register_required_components::<TestSource, simple_api::Cancels<SceneNodeData>>();
		register_scene_source::<Self, _, _, _, _>(app, Self::cost, Self::cancel, Self::handle, Self::transfer);
	}

	fn cost(mut costs: SceneCosts<Self>, tick: Res<StateTick>) {
		let now = DirtyState::Dirty(tick.dirtied_tick());
		costs.bid(|source, id, allowed_tick| {
			if let Some(&lost_at) = source.lost.get(&id) {
				return lost_at == now && allowed_tick <= lost_at;
			}
			if let Some(&awaited) = source.awaited.get(&id) {
				return allowed_tick > awaited;
			}
			source.has(id)
		});
	}

	fn cancel(
		lists: Res<gather::GatherCancels<SceneNodesData>>,
		sources: Query<(
			&mut Self,
			&mut streaming_api::FulfillerCancels<SceneChildrenData>,
			&mut simple_api::FulfillerCancels<SceneNodeData>,
		)>,
	) {
		for (mut source, mut children, mut nodes) in sources {
			source.cancel_lists(&lists.cancels);
			source.cancel_children(&children.cancels);
			children.cancels.clear();
			source.cancel_nodes(&nodes.cancels);
			nodes.cancels.clear();
		}
	}

	fn handle(
		lists: Res<gather::GatherRequests<SceneNodesData>>,
		sources: Query<(
			&mut Self,
			&mut streaming_api::FulfillerRequests<SceneChildrenData>,
			&mut simple_api::FulfillerRequests<SceneNodeData>,
		)>,
	) {
		for (mut source, mut children, mut nodes) in sources {
			if !lists.requests.is_empty() {
				source.request_lists(&lists.requests);
			}
			source.request_children(&mut children.requests);
			source.request_nodes(&mut nodes.requests);
		}
	}

	fn transfer(sources: Query<(&mut Self, &mut Take<SceneNodeData>, &mut simple_api::Failures<SceneNodeData>)>) {
		for (mut source, mut changes, mut output) in sources {
			let mut by_tick: std::collections::HashMap<DirtiedTick, Vec<SceneNodeId>> = default();
			for (id, tick) in changes.entries.drain(..) {
				by_tick.entry(tick).or_default().push(id);
			}
			for (tick, lost) in by_tick {
				let failed = source.lose_ownership(&lost, tick);
				output.fails.extend(failed.into_iter().map(|param_id| simple_api::FailArgs { param_id, oldest: Some(tick) }));
			}
		}
	}
}
