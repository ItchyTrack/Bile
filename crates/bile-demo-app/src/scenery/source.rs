use std::collections::{HashMap, HashSet};

use bevy::prelude::*;
use bile_data::{
	DirtyState, IdMap, ParamId, cancel_range::in_cancel_range, dyn_system_params::DynParam, setup::DirtiedTick, simple::{
		api as simple_api,
		ownership::{DynOwnershipFulfillerParams, OwnershipFulfillerAPI, OwnershipFulfillerParams},
	}, streaming::{
		api::{self as streaming_api, StreamId},
		gather::{self, ProducingNodeAPI},
	},
};
use bile_scene::{SceneChildrenData, SceneNodeAllocator, SceneNodeData, SceneNodeId, SceneNodeRequest, SceneNodesData, SceneNodesDiff};
use bile_tiles::TileKey;
use smallvec::SmallVec;

use crate::heightmap::Heightmap;
use super::{
	generation::{SceneryIds, SceneryNode, rock_entry, rock_tile},
	ground::RockGround,
};

/// The source of the generated [`SceneryNode`]s, except for those that another source has taken.
#[derive(Component)]
pub(super) struct ScenerySource {
	pub self_entity: Entity,
	pub ground: RockGround,
	lost: HashMap<SceneNodeId, DirtyState>, // the nodes that another source has taken, dirty from its first tick on
	lists: IdMap<ParamId, NodesList>,
	lists_changed: bool, // if the lists have to be updated, each request can split unloaded nodes for all others
	children_lists: IdMap<ParamId, ChildrenList>,
	pub readers: HashMap<SceneNodeId, Reader>,
	readers_by_param: IdMap<ParamId, SceneNodeId>,
	pub waiting: HashSet<SceneNodeId>, // the nodes with a reader that is waiting
}

/// A request for [`SceneNodesData`].
struct NodesList {
	request: SceneNodeRequest,
	allowed_ticks: SmallVec<[DirtyState; 1]>, // what was not canceled
	unanswered: SmallVec<[StreamId; 1]>,
	listed: Option<HashSet<SceneNodeId>>, // None until the lists are updated
	must_dirty: bool, // if the next dirty_lists has to dirty it without a diff
}

/// A request for [`SceneChildrenData`]. The children of a generated node never change.
struct ChildrenList {
	id: SceneNodeId,
	node: SceneryNode,
	allowed_ticks: SmallVec<[DirtyState; 1]>, // what was not canceled
	unanswered: SmallVec<[StreamId; 1]>,
	dirty_state: DirtyState, // to pass the children with. If the node was lost, dirty from the first tick of the new source on
}

/// The requests for the [`SceneNodeData`] of a node.
pub(super) struct Reader {
	param_id: ParamId,
	pub node: SceneryNode,
	pub waiting: SmallVec<[DirtyState; 1]>,
	used: bool, // if data was passed and is not canceled, so it has to be dirtied
}

impl ScenerySource {
	pub(super) fn new(self_entity: Entity) -> Self {
		Self {
			self_entity,
			ground: RockGround::default(),
			lost: HashMap::new(),
			lists: IdMap::default(),
			lists_changed: false,
			children_lists: IdMap::default(),
			readers: HashMap::new(),
			readers_by_param: IdMap::default(),
			waiting: HashSet::new(),
		}
	}

	/// The readers of rocks on the terrain, with the tiles that the rocks stand on.
	pub(super) fn read_rocks(&self) -> impl Iterator<Item = (&Reader, TileKey)> {
		self.readers.values().filter_map(|reader| match reader.node {
			SceneryNode::Rock { cell, index } => Some((reader, rock_tile(cell, index))),
			_ => None,
		})
	}
}

// ============================ Requests ============================

impl ProducingNodeAPI<SceneNodesData> for ScenerySource {
	fn request(&mut self, requests: &[streaming_api::RequestArgs<SceneNodesData>]) {
		self.lists_changed = true;
		for &streaming_api::RequestArgs { stream_id, param_id, params: request, allowed_tick } in requests {
			let list = self.lists.get_or_insert_with(param_id, || {
				NodesList { request, allowed_ticks: SmallVec::new(), unanswered: SmallVec::new(), listed: None, must_dirty: false }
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
			self.lists_changed = true;
		}
	}
}

pub(super) struct SceneryChildrenParams;

impl DynParam<streaming_api::FulfillerParams<SceneChildrenData>> for SceneryChildrenParams {
	type Param = Res<'static, SceneryIds>;
}

impl streaming_api::FulfillerAPI<SceneChildrenData> for ScenerySource {
	fn cost(
		&self,
		fulfiller_params: &mut streaming_api::DynFulfillerParams<SceneChildrenData>,
		requests: &[streaming_api::CostArgs<'_, SceneChildrenData>],
	) -> SmallVec<[Option<f32>; 4]> {
		let ids = fulfiller_params.get::<SceneryChildrenParams>();
		requests.iter()
			.map(|request| (ids.node(*request.params).is_some() && !self.lost.contains_key(request.params)).then_some(1.0))
			.collect()
	}

	fn request(
		&mut self,
		fulfiller_params: &mut streaming_api::DynFulfillerParams<SceneChildrenData>,
		requests: &mut Vec<streaming_api::RequestArgs<SceneChildrenData>>,
	) {
		let ids = fulfiller_params.get::<SceneryChildrenParams>();
		for streaming_api::RequestArgs { stream_id, param_id, params: id, allowed_tick } in requests.drain(..) {
			let Some(node) = ids.node(id) else { continue };
			let list = self.children_lists.get_or_insert_with(param_id, || {
				ChildrenList { id, node, allowed_ticks: SmallVec::new(), unanswered: SmallVec::new(), dirty_state: DirtyState::UpToDate }
			});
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

pub(super) struct SceneryFulfillerParams;

impl DynParam<simple_api::FulfillerParams<SceneNodeData>> for SceneryFulfillerParams {
	type Param = (simple_api::Requester<'static, 'static, Heightmap>, Res<'static, SceneryIds>);
}

impl simple_api::FulfillerAPI<SceneNodeData> for ScenerySource {
	fn cost(&self, fulfiller_params: &mut simple_api::DynFulfillerParams<SceneNodeData>, requests: &[simple_api::CostArgs<'_, SceneNodeData>]) -> SmallVec<[Option<f32>; 4]> {
		let (_, ids) = fulfiller_params.get::<SceneryFulfillerParams>();
		requests.iter()
			.map(|request| (ids.node(*request.params).is_some() && !self.lost.contains_key(request.params)).then_some(1.0))
			.collect()
	}

	fn request(&mut self, fulfiller_params: &mut simple_api::DynFulfillerParams<SceneNodeData>, requests: &mut Vec<simple_api::RequestArgs<SceneNodeData>>) {
		let (mut requester, ids) = fulfiller_params.get::<SceneryFulfillerParams>();
		for simple_api::RequestArgs { param_id, params: id, allowed_tick } in requests.drain(..) {
			let Some(node) = ids.node(id) else { continue };
			if let SceneryNode::Rock { cell, index } = node {
				self.ground.request(&mut requester, self.self_entity, rock_tile(cell, index), allowed_tick);
			}
			let reader = self.readers.entry(id).or_insert_with(|| Reader { param_id, node, waiting: SmallVec::new(), used: false });
			if reader.param_id != param_id { self.readers_by_param.remove(reader.param_id); }
			reader.param_id = param_id;
			if !reader.waiting.contains(&allowed_tick) { reader.waiting.push(allowed_tick); }
			self.readers_by_param.insert(param_id, id);
			self.waiting.insert(id);
		}
	}

	// cancel_ground cancels the tiles that no rock needs anymore
	fn cancel(&mut self, _: &mut simple_api::DynFulfillerParams<SceneNodeData>, cancels: &[simple_api::CancelArgs]) {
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

pub(super) struct SceneryOwnershipParams;

impl DynParam<OwnershipFulfillerParams<SceneNodeData>> for SceneryOwnershipParams {
	type Param = Res<'static, SceneryIds>;
}

impl OwnershipFulfillerAPI<SceneNodeData> for ScenerySource {
	fn lose_ownership(
		&mut self,
		ownership_params: &mut DynOwnershipFulfillerParams<SceneNodeData>,
		params: &[SceneNodeId],
		tick: DirtiedTick,
	) -> SmallVec<[ParamId; 4]> {
		let ids = ownership_params.get::<SceneryOwnershipParams>();
		let dirty_state = DirtyState::Dirty(tick);
		let newly_lost: HashMap<SceneNodeId, SceneryNode> = params.iter()
			.filter(|id| !self.lost.contains_key(id))
			.filter_map(|&id| Some((id, ids.node(id)?)))
			.collect();
		for (_, list) in self.children_lists.iter_mut() {
			if newly_lost.contains_key(&list.id) { list.dirty_state = dirty_state; }
		}
		// The new source lists the lost nodes and their descendants from now on. An unloaded node that is listed in place of a lost
		// node does not include it anymore.
		let nodes: HashSet<SceneryNode> = newly_lost.values().copied().collect();
		for (_, NodesList { listed, must_dirty, .. }) in self.lists.iter_mut() {
			let Some(listed) = listed else { continue };
			listed.retain(|&id| !ids.node(id).is_some_and(|node| node.with_ancestors().any(|node| nodes.contains(&node))));
			let mut around = nodes.iter().flat_map(|node| node.with_ancestors());
			*must_dirty |= around.any(|node| ids.by_node.get(&node).is_some_and(|id| listed.contains(id)));
			self.lists_changed |= *must_dirty;
		}

		let mut requested = SmallVec::new();
		for id in newly_lost.into_keys() {
			self.lost.insert(id, dirty_state);
			let Some(reader) = self.readers.get_mut(&id) else { continue };
			let param_id = reader.param_id;
			requested.push(param_id);
			reader.used = false;
			reader.waiting.retain(|allowed_tick| *allowed_tick <= dirty_state);
			if !reader.waiting.is_empty() { continue; }
			self.waiting.remove(&id);
			self.readers.remove(&id);
			self.readers_by_param.remove(param_id);
		}
		requested
	}
}

// ============================ Dirtying ============================

/// The tree of nodes that all requests see. An unloaded node is split if it is too large for any of the requests.
struct SceneryView<'a> {
	lost: &'a HashMap<SceneNodeId, DirtyState>,
	requests: Vec<SceneNodeRequest>,
}

impl SceneryView<'_> {
	fn find_nodes(&self, request: SceneNodeRequest, ids: &mut SceneryIds, allocator: &mut SceneNodeAllocator) -> Vec<SceneNodeId> {
		let mut found = Vec::new();
		let mut queue = vec![(SceneryNode::ROOT, Transform::IDENTITY)];
		while let Some((node, parent_transform)) = queue.pop() {
			let id = ids.id(node, allocator);
			if self.lost.contains_key(&id) { continue; }
			let Some(entry) = node.entry(ids, allocator) else {
				found.push(id);
				continue;
			};
			let world_transform = parent_transform * entry.transform;
			if !request.overlaps(&world_transform, entry.bounds) { continue; }
			if entry.unloaded {
				let is_split = self.requests.iter()
					.any(|other| other.max_size < entry.bounds.size().max_element() && other.overlaps(&world_transform, entry.bounds));
				if !is_split {
					found.push(id);
					continue;
				}
			} else {
				found.push(id);
			}
			let children_transform = if entry.unloaded { parent_transform } else { world_transform };
			queue.extend(node.children().into_iter().map(|child| (child, children_transform)));
		}
		found
	}
}

pub(super) fn dirty_lists(
	mut source: Single<&mut ScenerySource>,
	mut ids: ResMut<SceneryIds>,
	mut allocator: ResMut<SceneNodeAllocator>,
	mut dirtier: gather::DataDirtier<SceneNodesData>,
) {
	let ScenerySource { lost, lists, lists_changed, .. } = &mut **source;
	if !std::mem::take(lists_changed) { return; }
	let view = SceneryView { lost, requests: lists.iter().map(|(_, list)| list.request).collect() };
	let mut diffs: Vec<(ParamId, Option<SceneNodesDiff>)> = Vec::new();
	for (param_id, NodesList { request, listed, must_dirty, .. }) in lists.iter_mut() {
		let found: HashSet<SceneNodeId> = view.find_nodes(*request, &mut ids, &mut allocator).into_iter().collect();
		if std::mem::take(must_dirty) {
			diffs.push((param_id, None));
		} else if let Some(listed) = listed {
			diffs.extend(found.difference(listed).map(|&id| (param_id, Some(SceneNodesDiff::Added(id)))));
			diffs.extend(listed.difference(&found).map(|&id| (param_id, Some(SceneNodesDiff::Removed(id)))));
		}
		*listed = Some(found);
	}
	if diffs.is_empty() { return; }
	let dirtied_tick = dirtier.dirtied_tick();
	let dirtied: Vec<_> = diffs.iter()
		.map(|(param_id, diff)| streaming_api::DirtyDataArgs { param_id: *param_id, dirtied_tick, diff: diff.as_ref() })
		.collect();
	dirtier.mark_dirty(&dirtied);
}

pub(super) fn dirty_rocks(mut source: Single<&mut ScenerySource>, mut dirtier: simple_api::DataDirtier<SceneNodeData>) {
	if source.ground.dirtied.is_empty() { return; }
	let ground_dirtied = std::mem::take(&mut source.ground.dirtied);
	let dirtied: Vec<_> = source.read_rocks()
		.filter(|(reader, _)| reader.used)
		.filter_map(|(reader, tile_key)| {
			let &dirtied_tick = ground_dirtied.get(&tile_key)?;
			Some(simple_api::DirtyDataArgs { param_id: reader.param_id, dirtied_tick, diff: None })
		})
		.collect();
	if !dirtied.is_empty() { dirtier.mark_dirty(&dirtied); }
}

// ============================ Passing ============================

pub(super) fn pass_lists(mut source: Single<&mut ScenerySource>, mut passer: gather::DataPasser<SceneNodesData>) {
	let ScenerySource { self_entity, lists, .. } = &mut **source;
	let mut pushes = Vec::new();
	let mut finishes = Vec::new();
	for (_, NodesList { unanswered, listed, .. }) in lists.iter_mut() {
		let Some(listed) = listed else { continue };
		for stream_id in unanswered.drain(..) {
			pushes.extend(listed.iter().map(|&data| streaming_api::StoragePushArgs { stream_id, dirty_state: DirtyState::UpToDate, data }));
			finishes.push(stream_id);
		}
	}
	if finishes.is_empty() { return; }
	passer.push(*self_entity, &mut pushes);
	passer.finish(*self_entity, &finishes);
}

pub(super) fn pass_children_lists(
	mut source: Single<&mut ScenerySource>,
	mut ids: ResMut<SceneryIds>,
	mut allocator: ResMut<SceneNodeAllocator>,
	mut passer: streaming_api::DataPasser<SceneChildrenData>,
) {
	let mut pushes = Vec::new();
	let mut finishes = Vec::new();
	for (_, ChildrenList { node, unanswered, dirty_state, .. }) in source.children_lists.iter_mut() {
		if unanswered.is_empty() { continue; }
		let children: SmallVec<[SceneNodeId; 12]> = node.children().into_iter().map(|child| ids.id(child, &mut allocator)).collect();
		for stream_id in unanswered.drain(..) {
			pushes.extend(children.iter().map(|&data| streaming_api::StoragePushArgs { stream_id, dirty_state: *dirty_state, data }));
			finishes.push(stream_id);
		}
	}
	if finishes.is_empty() { return; }
	passer.push(&mut pushes);
	passer.finish(&finishes);
}

pub(super) fn pass_nodes(
	mut source: Single<&mut ScenerySource>,
	mut ids: ResMut<SceneryIds>,
	mut allocator: ResMut<SceneNodeAllocator>,
	mut passer: simple_api::DataPasser<SceneNodeData>,
) {
	let ScenerySource { self_entity, ground, lost, readers, readers_by_param, waiting, .. } = &mut **source;
	let mut passes = Vec::new();
	waiting.retain(|id| {
		let Some(reader) = readers.get_mut(id) else { return false };
		let param_id = reader.param_id;
		let (data, dirty_state) = match reader.node {
			SceneryNode::Rock { cell, index } => {
				let Some((heights, dirty_state)) = ground.heights(rock_tile(cell, index)) else { return true };
				(Some(rock_entry(cell, index, heights)), *dirty_state)
			}
			node => (node.entry(&mut ids, &mut allocator), DirtyState::UpToDate),
		};
		let lost = lost.get(id);
		let dirty_state = lost.map_or(dirty_state, |lost| dirty_state.min(*lost));
		let previous_len = reader.waiting.len();
		reader.waiting.retain(|allowed_tick| *allowed_tick > dirty_state);
		if reader.waiting.len() == previous_len { return previous_len > 0; }
		reader.used = lost.is_none();
		passes.push(simple_api::StoragePassDataArgs { param_id, dirty_state, data });
		let is_waiting = !reader.waiting.is_empty();
		if !is_waiting && lost.is_some() {
			readers.remove(id);
			readers_by_param.remove(param_id);
		}
		is_waiting
	});
	if !passes.is_empty() { passer.pass_data(*self_entity, &mut passes); }
}
