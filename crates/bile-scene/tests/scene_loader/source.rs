use std::collections::{BTreeSet, HashMap, HashSet};

use bevy::prelude::*;
use bile_data::{
	DirtyState, ParamId, StateTick,
	cancel_range::in_cancel_range,
	simple::{
		api::{self as simple_api, SimpleFulfillerAPI},
		ownership::{OwnershipTaker, SimpleOwnershipFulfillerAPI},
	},
	streaming::{
		api::{self as streaming_api, StreamId},
		gather::{self, ProducingNodeAPI},
	},
};
use bile_scene::{SceneChildrenData, SceneNodeData, SceneNodeDiff, SceneNodeEntry, SceneNodeId, SceneNodeRequest, SceneNodes, SceneNodesData, SceneNodesDiff};
use smallvec::SmallVec;

use crate::setup::{PLANET, WORLD};

/// Shows a written down scene, and splits what is too large for any of the requests.
#[derive(Component, Default)]
pub struct TestSource {
	pub entries: HashMap<SceneNodeId, SceneNodeEntry>,
	pub children: HashMap<SceneNodeId, Vec<SceneNodeId>>,
	pub given: HashMap<SceneNodeId, DirtyState>, // since when they belong to another source
	pub passing: Vec<TestGiven>,
	pub awaited: HashMap<SceneNodeId, DirtyState>, // taken, but the previous source did not pass them yet
	pub own_requests: HashMap<ParamId, SceneNodeId>, // for what it takes
	pub slow: HashSet<SceneNodeId>, // not passed yet
	pub slow_lists: bool,
	pub slow_children: bool,
	pub lists: HashMap<ParamId, TestList<SceneNodeRequest>>,
	pub children_lists: HashMap<ParamId, TestList<SceneNodeId>>,
	pub readers: HashMap<SceneNodeId, TestReader>,
	pub diffs: Vec<(SceneNodeId, Option<SceneNodeDiff>)>,
}

/// A given node that is still passed for the requests from before that.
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
	pub outdated: bool,
	pub given: Option<(SceneNodeId, DirtyState)>, // while a stream was not answered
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
		self.given.remove(&id);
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
		(self.entries.contains_key(&id) || self.readers.contains_key(&id)) && !self.given.contains_key(&id)
	}

	fn find_nodes(&self, request: SceneNodeRequest, all_requests: &[SceneNodeRequest]) -> Vec<SceneNodeId> {
		let mut found = Vec::new();
		let mut queue: Vec<_> = [*WORLD, *PLANET].into_iter().filter(|id| !self.given.contains_key(id)).map(|id| (id, Transform::IDENTITY)).collect();
		while let Some((id, parent_transform)) = queue.pop() {
			let entry = self.entries[&id];
			let world_transform = parent_transform * entry.transform;
			if !request.overlaps(&world_transform, entry.bounds) { continue; }
			let is_split = entry.unloaded
				&& all_requests.iter().any(|request| request.max_size < entry.bounds.size().max_element() && request.overlaps(&world_transform, entry.bounds));
			if !is_split { found.push(id); }
			if entry.unloaded && !is_split { continue; }
			queue.extend(self.children(id).filter(|child| !self.given.contains_key(child)).map(|child| (child, if entry.unloaded { parent_transform } else { world_transform })));
		}
		found
	}

	pub fn change(&mut self, id: SceneNodeId, diff: SceneNodeDiff) {
		self.entries.get_mut(&id).unwrap().apply(diff);
		self.diffs.push((id, Some(diff)));
	}
}

impl ProducingNodeAPI<SceneNodesData> for TestSource {
	fn request(&mut self, requests: &[streaming_api::RequestArgs<SceneNodesData>]) {
		for request in requests {
			let list = self.lists.entry(request.param_id).or_insert_with(|| TestList { params: request.params, unanswered: Vec::new(), listed: None, outdated: false, given: None });
			list.unanswered.push(request.stream_id);
		}
	}
	fn cancel(&mut self, cancels: &[streaming_api::CancelArgs]) {
		for cancel in cancels { self.lists.remove(&cancel.param_id); }
	}
}

impl streaming_api::FulfillerAPI<SceneChildrenData> for TestSource {
	fn cost(
		&self,
		_: &mut streaming_api::DynFulfillerParams<SceneChildrenData>,
		requests: &[streaming_api::CostArgs<'_, SceneChildrenData>],
	) -> SmallVec<[Option<f32>; 4]> {
		requests.iter().map(|request| self.has(*request.params).then_some(1.0)).collect()
	}
	fn request(&mut self, _: &mut streaming_api::DynFulfillerParams<SceneChildrenData>, requests: &mut Vec<streaming_api::RequestArgs<SceneChildrenData>>) {
		for request in requests.drain(..) {
			let list = self.children_lists.entry(request.param_id).or_insert_with(|| TestList { params: request.params, unanswered: Vec::new(), listed: None, outdated: false, given: None });
			list.unanswered.push(request.stream_id);
		}
	}
	fn cancel(&mut self, _: &mut streaming_api::DynFulfillerParams<SceneChildrenData>, cancels: &[streaming_api::CancelArgs]) {
		for cancel in cancels { self.children_lists.remove(&cancel.param_id); }
	}
}

impl SimpleFulfillerAPI<SceneNodeData> for TestSource {
	fn cost(&self, requests: &[simple_api::CostArgs<'_, SceneNodeData>]) -> SmallVec<[Option<f32>; 4]> {
		requests.iter().map(|request| self.has(*request.params).then_some(1.0)).collect()
	}
	fn request(&mut self, requests: &mut Vec<simple_api::RequestArgs<SceneNodeData>>) {
		for simple_api::RequestArgs { param_id, params: id, allowed_tick } in requests.drain(..) {
			let reader = self.readers.entry(id).or_default();
			reader.param_id = Some(param_id);
			reader.waiting.insert(allowed_tick);
		}
	}
	fn cancel(&mut self, cancels: &[simple_api::CancelArgs]) {
		for &simple_api::CancelArgs { param_id, latest, oldest } in cancels {
			self.readers.retain(|_, reader| {
				if reader.param_id != Some(param_id) { return true; }
				reader.waiting.retain(|&allowed_tick| !in_cancel_range(allowed_tick, latest, oldest));
				if latest == DirtyState::UpToDate && oldest.is_none() { reader.used = false; }
				reader.used || !reader.waiting.is_empty()
			});
		}
	}
}

impl SimpleOwnershipFulfillerAPI<SceneNodeData> for TestSource {
	fn lose_ownership(&mut self, params: &[SceneNodeId], earliest: u64) -> SmallVec<[ParamId; 4]> {
		let dirty_state = DirtyState::Dirty { tick: earliest };
		let mut requested = SmallVec::new();
		for &id in params {
			if !self.entries.contains_key(&id) || self.given.contains_key(&id) { continue; }
			self.given.insert(id, dirty_state);
			for (param_id, mut list) in std::mem::take(&mut self.lists) {
				if let Some(listed) = &mut list.listed {
					listed.retain(|&listed| !self.is_in(listed, id));
					list.outdated |= listed.iter().any(|&listed| self.entries[&listed].unloaded && self.is_in(id, listed));
				}
				if !list.unanswered.is_empty() { list.given = Some((id, dirty_state)); }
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
		for given in passing.iter_mut().filter(|given| given.id == id) {
			if given.awaited.take_if(|awaited| is_passed(awaited)).is_some() { given.entry = Some(entry); }
		}
	}
}

fn list_diffs(param_id: ParamId, listed: &HashSet<SceneNodeId>, found: &HashSet<SceneNodeId>) -> Vec<(ParamId, Option<SceneNodesDiff>)> {
	let added = found.difference(listed).map(|&id| SceneNodesDiff::Added(id));
	added.chain(listed.difference(found).map(|&id| SceneNodesDiff::Removed(id))).map(|diff| (param_id, Some(diff))).collect()
}

pub fn dirty_test_data(
	mut source: Single<&mut TestSource>,
	mut lists: gather::DataDirtier<SceneNodesData>,
	mut children: streaming_api::DataDirtier<SceneChildrenData>,
	mut nodes: simple_api::DataDirtier<SceneNodeData>,
) {
	let dirtied_tick = nodes.current_tick();
	for (id, diff) in std::mem::take(&mut source.diffs) {
		let Some(param_id) = source.readers.get(&id).and_then(|reader| reader.param_id) else { continue };
		nodes.mark_dirty(&[simple_api::DirtyDataArgs { param_id, dirtied_tick, diff: diff.as_ref() }]);
	}

	let mut diffs = Vec::new();
	let requests: Vec<_> = source.lists.values().map(|list| list.params).collect();
	for (param_id, mut list) in std::mem::take(&mut source.lists) {
		let found: HashSet<_> = source.find_nodes(list.params, &requests).into_iter().collect();
		if std::mem::take(&mut list.outdated) {
			diffs.push((param_id, None));
		} else if let Some(listed) = &list.listed {
			diffs.extend(list_diffs(param_id, listed, &found));
		}
		list.listed = Some(found);
		source.lists.insert(param_id, list);
	}
	lists.mark_dirty(&diffs.iter().map(|&(param_id, ref diff)| streaming_api::DirtyDataArgs { param_id, dirtied_tick, diff: diff.as_ref() }).collect::<Vec<_>>());

	let mut diffs = Vec::new();
	for (param_id, mut list) in std::mem::take(&mut source.children_lists) {
		if !source.given.contains_key(&list.params) || list.listed.is_none() {
			let found: HashSet<_> = source.children(list.params).collect();
			if let Some(listed) = &list.listed { diffs.extend(list_diffs(param_id, listed, &found)); }
			list.listed = Some(found);
		}
		source.children_lists.insert(param_id, list);
	}
	children.mark_dirty(&diffs.iter().map(|&(param_id, ref diff)| streaming_api::DirtyDataArgs { param_id, dirtied_tick, diff: diff.as_ref() }).collect::<Vec<_>>());
}

pub fn pass_test_data(
	source: Single<(Entity, &mut TestSource)>,
	mut lists: gather::DataPasser<SceneNodesData>,
	mut children: streaming_api::DataPasser<SceneChildrenData>,
	mut nodes: simple_api::DataPasser<SceneNodeData>,
) {
	let (entity, mut source) = source.into_inner();
	let source = &mut *source;
	for list in source.lists.values_mut().filter(|_| !source.slow_lists) {
		let Some(listed) = &list.listed else { continue };
		let given = list.given.take();
		for stream_id in list.unanswered.drain(..) {
			lists.push(entity, &mut given.map(|(data, dirty_state)| streaming_api::StoragePushArgs { stream_id, dirty_state, data }).into_iter().collect());
			let pushes = listed.iter().map(|&data| streaming_api::StoragePushArgs { stream_id, dirty_state: DirtyState::UpToDate, data });
			lists.push(entity, &mut pushes.collect());
			lists.finish(entity, &[stream_id]);
		}
	}
	for list in source.children_lists.values_mut().filter(|_| !source.slow_children) {
		let Some(listed) = &list.listed else { continue };
		let dirty_state = source.given.get(&list.params).copied().unwrap_or(DirtyState::UpToDate);
		for stream_id in list.unanswered.drain(..) {
			let pushes = listed.iter().map(|&data| streaming_api::StoragePushArgs { stream_id, dirty_state, data });
			children.push(&mut pushes.collect());
			children.finish(&[stream_id]);
		}
	}
	let mut passes: Vec<_> = source.passing.extract_if(.., |given| given.awaited.is_none() && !source.slow.contains(&given.id))
		.map(|TestGiven { param_id, entry, dirty_state, .. }| simple_api::StoragePassDataArgs { param_id, dirty_state, data: entry })
		.collect();
	for (id, reader) in &mut source.readers {
		if reader.waiting.is_empty() || source.slow.contains(id) || source.awaited.contains_key(id) { continue; }
		reader.waiting.clear();
		reader.used = true;
		passes.push(simple_api::StoragePassDataArgs { param_id: reader.param_id.unwrap(), dirty_state: DirtyState::UpToDate, data: source.entries.get(id).copied() });
	}
	if !passes.is_empty() { nodes.pass_data(entity, &mut passes); }
}

// ============================ Taking back ============================

/// What the [`TestSource`] takes back, when all the sources have the same requests.
#[derive(Resource, Default)]
pub struct GivenBack(pub Vec<SceneNodeId>);

pub fn take_back(
	mut given_back: ResMut<GivenBack>,
	mut params: ParamSet<(
		(Single<(Entity, &mut TestSource)>, SceneNodes),
		simple_api::Requester<SceneNodeData>,
		OwnershipTaker<SceneNodeData>,
	)>,
	tick: Res<StateTick>,
) {
	let ids = std::mem::take(&mut given_back.0);
	let now = DirtyState::Dirty { tick: tick.current_tick() + 1 };
	for &id in &ids {
		let entity = params.p0().0.0;
		let (param_id, _) = params.p1().request(entity, &[simple_api::StorageRequestArgs { params: &id, allowed_tick: now }])[0];
		let (source, scene) = params.p0();
		let (_, mut source) = source.into_inner();
		let (_, entry) = scene.get(id).expect("What takes a node has to know it");
		source.take(id, entry.unwrap(), now);
		source.own_requests.insert(param_id, id);
		params.p2().take(entity, &[id]);
	}
}

pub fn cancel_received(mut params: ParamSet<(Single<(Entity, &mut TestSource)>, simple_api::Requester<SceneNodeData>)>) {
	let (entity, mut source) = params.p0().into_inner();
	let TestSource { own_requests, awaited, passing, .. } = &mut *source;
	let cancels: Vec<_> = own_requests
		.extract_if(|_, id| !awaited.contains_key(id) && !passing.iter().any(|given| given.id == *id && given.awaited.is_some()))
		.map(|(param_id, _)| simple_api::CancelArgs { param_id, latest: DirtyState::UpToDate, oldest: None })
		.collect();
	params.p1().cancel(entity, &cancels);
}
