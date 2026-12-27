use std::{
	collections::{HashMap, HashSet},
	f32::consts::{PI, TAU},
	sync::Arc,
};

use bevy::{ecs::system::lifetimeless::SResMut, mesh::VertexAttributeValues, prelude::*};
use bevy_trait_query::RegisterExt;
use bile_components::{AddComponentData, ComponentData, Want, WantCommands};
use bile_data::{
	BileDataSchedule, BileDataSystemSet, DataType, DirtyState, IdMap, ParamId,
	async_compute::{BileAddAsyncComputeSimple, MainThread, Params, SimpleSender},
	cancel_range::in_cancel_range,
	dyn_system_params::{DynParam, RegisterDynParam},
	simple::{
		api::{self as simple_api, Requester, RequesterAPI, SimpleRequesterAPI},
		ownership::{BileRegisterOwnershipFulfiller, DynOwnershipFulfillerParams, OwnershipFulfillerAPI, OwnershipFulfillerParams},
	},
	streaming::{
		api::{self as streaming_api, StreamId},
		gather::{self, BileRegisterGather, ProducingNodeAPI},
	},
};
use bile_math::NonZeroRegion;
use bile_scene::{
	LoaderNodes, NodeBounds, SceneChildrenData, SceneLoader, SceneNodeAllocator, SceneNodeData, SceneNodeEntry, SceneNodeId,
	SceneNodeIndex, SceneNodeRequest, SceneNodesData, SceneNodesDiff, SceneQuery, UnloadedNode,
	store::{SceneStore, SceneStorePlugin},
};
use bile_tiles::TileKey;
use smallvec::SmallVec;

use crate::{
	MainRendering,
	heightmap::{Heightmap, Heights},
	lod_camera::{LodCamera, LodCameraSettings, region_transform},
	terrain::TILE_SIZE,
};

const CELL_SIZE: u32 = 512;
const CELL_HALF_HEIGHT: i32 = 512;
const ROOT_LEVEL: u8 = 16;
const ROCKS_PER_CELL: u8 = 12;
const ROCK_RADII: [u32; 3] = [3, 6, 12];
const ROCK_MARGIN: f32 = 17.0; // Keeps the bounds of a rock inside of its cell, however it is rotated
const ISLAND_CHANCE: f32 = 0.4;
const ISLAND_RADIUS: u32 = 48;
const ISLAND_DEPTH: u32 = 40;
const ISLAND_MARGIN: f32 = 80.0;
const ISLAND_HEIGHTS: (f32, f32) = (220.0, 380.0);
const ROCKS_PER_ISLAND: u8 = 9;
const PUSH_DISTANCE: f32 = 20.0;

/// The world is an unloaded cell. It is split into four smaller ones where it is too large, and the smallest into rocks
/// and floating islands. An island has an unloaded node with the rocks that are on it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum SceneryNode {
	Cell { level: u8, cell: UVec2 },
	Rock { cell: UVec2, index: u8 },
	Island { cell: UVec2 },
	IslandRocks { cell: UVec2 },
	IslandRock { cell: UVec2, index: u8 },
}

#[derive(Resource, Default)]
struct SceneryIds {
	by_node: HashMap<SceneryNode, SceneNodeId>,
	by_id: IdMap<SceneNodeId, SceneryNode>,
}

impl SceneryIds {
	fn id(&mut self, node: SceneryNode, allocator: &mut SceneNodeAllocator) -> SceneNodeId {
		if let Some(&id) = self.by_node.get(&node) { return id; }
		let id = allocator.alloc();
		self.by_node.insert(node, id);
		self.by_id.insert(id, node);
		id
	}

	fn node(&self, id: SceneNodeId) -> Option<SceneryNode> {
		self.by_id.get(id).copied()
	}
}

impl SceneryNode {
	const ROOT: Self = Self::Cell { level: ROOT_LEVEL, cell: UVec2::ZERO };

	fn children(self) -> Vec<Self> {
		match self {
			Self::Cell { level: 0, cell } => {
				let island = (hash(cell, 100) < ISLAND_CHANCE).then_some(Self::Island { cell });
				(0..ROCKS_PER_CELL).map(|index| Self::Rock { cell, index }).chain(island).collect()
			}
			Self::Cell { level, cell } => [UVec2::ZERO, UVec2::X, UVec2::Y, UVec2::ONE].map(|quarter| Self::Cell { level: level - 1, cell: cell * 2 + quarter }).into(),
			Self::Island { cell } => vec![Self::IslandRocks { cell }],
			Self::IslandRocks { cell } => (0..ROCKS_PER_ISLAND).map(|index| Self::IslandRock { cell, index }).collect(),
			Self::Rock { .. } | Self::IslandRock { .. } => Vec::new(),
		}
	}

	/// The node itself, and those that it is in.
	fn with_ancestors(self) -> impl Iterator<Item = Self> {
		std::iter::successors(Some(self), |&node| match node {
			Self::Cell { level, cell } => (level < ROOT_LEVEL).then(|| Self::Cell { level: level + 1, cell: cell / 2 }),
			Self::Rock { cell, .. } | Self::Island { cell } => Some(Self::Cell { level: 0, cell }),
			Self::IslandRocks { cell } => Some(Self::Island { cell }),
			Self::IslandRock { cell, .. } => Some(Self::IslandRocks { cell }),
		})
	}

	/// `None` for the rocks that stand on the terrain, they have a [`rock_entry`].
	fn entry(self, ids: &mut SceneryIds, allocator: &mut SceneNodeAllocator) -> Option<SceneNodeEntry> {
		let entry = match self {
			Self::Cell { level, cell } => {
				let size = CELL_SIZE << level;
				SceneNodeEntry {
					parent: None,
					transform: Transform::from_translation(cell_min(level, cell)),
					bounds: NonZeroRegion::new(IVec3::new(0, -CELL_HALF_HEIGHT, 0), UVec3::new(size, CELL_HALF_HEIGHT as u32 * 2, size)).unwrap(),
					unloaded: true,
				}
			}
			Self::Rock { .. } => return None,
			Self::Island { cell } => {
				let position = position_in_cell(cell, 101, ISLAND_MARGIN);
				let height = ISLAND_HEIGHTS.0.lerp(ISLAND_HEIGHTS.1, hash(cell, 103));
				SceneNodeEntry {
					parent: None,
					transform: Transform::from_xyz(position.x, height, position.y).with_rotation(Quat::from_rotation_y(hash(cell, 104) * TAU)),
					bounds: island_bounds(-(ISLAND_DEPTH as i32)),
					unloaded: false,
				}
			}
			Self::IslandRocks { cell } => SceneNodeEntry {
				parent: Some(ids.id(Self::Island { cell }, allocator)),
				transform: Transform::IDENTITY,
				bounds: island_bounds(-(ROCK_RADII[0] as i32)),
				unloaded: true,
			},
			Self::IslandRock { cell, index } => {
				let salt = 200 + index as u32 * 3;
				let position = Vec2::from_angle(hash(cell, salt) * TAU) * hash(cell, salt + 1).sqrt() * (ISLAND_RADIUS as f32 - ROCK_MARGIN);
				SceneNodeEntry {
					parent: Some(ids.id(Self::Island { cell }, allocator)),
					transform: Transform::from_xyz(position.x, 0.0, position.y).with_rotation(Quat::from_rotation_y(hash(cell, salt + 2) * TAU)),
					bounds: rock_bounds(ROCK_RADII[0]),
					unloaded: false,
				}
			}
		};
		Some(entry)
	}
}

fn rock_entry(cell: UVec2, index: u8, heights: &Heights) -> SceneNodeEntry {
	let position = rock_position(cell, index);
	SceneNodeEntry {
		parent: None,
		transform: Transform::from_xyz(position.x, heights.sample(position), position.y).with_rotation(Quat::from_rotation_y(hash(cell, index as u32 * 3 + 2) * TAU)),
		bounds: rock_bounds(rock_radius(index)),
		unloaded: false,
	}
}

fn rock_position(cell: UVec2, index: u8) -> Vec2 {
	position_in_cell(cell, index as u32 * 3, ROCK_MARGIN)
}

/// The tile with the heights that a rock stands on.
fn rock_tile(cell: UVec2, index: u8) -> TileKey {
	let tile = (rock_position(cell, index) / TILE_SIZE as f32).floor().as_ivec2() * TILE_SIZE as i32;
	TileKey::new(NonZeroRegion::new(IVec3::new(tile.x, 0, tile.y), UVec3::splat(TILE_SIZE)).unwrap(), 0)
}

fn rock_radius(index: u8) -> u32 {
	ROCK_RADII[index as usize % ROCK_RADII.len()]
}

fn rock_bounds(radius: u32) -> NonZeroRegion {
	NonZeroRegion::new(-IVec3::splat(radius as i32), UVec3::splat(radius * 2)).unwrap()
}

/// With what is on it.
fn island_bounds(bottom: i32) -> NonZeroRegion {
	let radius = ISLAND_RADIUS as i32;
	NonZeroRegion::from_min_end(IVec3::new(-radius, bottom, -radius), IVec3::new(radius, ROCK_RADII[0] as i32, radius)).unwrap()
}

fn cell_min(level: u8, cell: UVec2) -> Vec3 {
	let min = (cell * (CELL_SIZE << level)).as_ivec2() - (CELL_SIZE << (ROOT_LEVEL - 1)) as i32;
	Vec3::new(min.x as f32, 0.0, min.y as f32)
}

fn position_in_cell(cell: UVec2, salt: u32, margin: f32) -> Vec2 {
	cell_min(0, cell).xz() + margin + Vec2::new(hash(cell, salt), hash(cell, salt + 1)) * (CELL_SIZE as f32 - margin * 2.0)
}

fn hash(cell: UVec2, salt: u32) -> f32 {
	let mut hash = cell.x.wrapping_mul(0x9E3779B1) ^ cell.y.wrapping_mul(0x85EBCA77) ^ salt.wrapping_mul(0xC2B2AE3D);
	hash = (hash ^ (hash >> 15)).wrapping_mul(0x2C1B3C6D);
	hash = (hash ^ (hash >> 12)).wrapping_mul(0x297A2D39);
	(hash ^ (hash >> 15)) as f32 / u32::MAX as f32
}

// ============================ Source ============================

/// Generates the [`SceneryNode`]s, except for those that were given to another source.
#[derive(Component)]
struct ScenerySource {
	self_entity: Entity,
	ground: RockGround,
	given: HashMap<SceneNodeId, DirtyState>, // since when they belong to another source
	lists: IdMap<ParamId, NodesList>,
	lists_changed: bool, // if there are other requests, what one of them splits is split for all of them
	children_lists: IdMap<ParamId, ChildrenList>,
	readers: HashMap<SceneNodeId, Reader>,
	readers_by_param: IdMap<ParamId, SceneNodeId>,
	waiting: HashSet<SceneNodeId>, // the nodes with readers that wait
}

/// A request for [`SceneNodesData`].
struct NodesList {
	request: SceneNodeRequest,
	allowed_ticks: SmallVec<[DirtyState; 1]>, // what was not canceled
	unanswered: SmallVec<[StreamId; 1]>,
	listed: Option<HashSet<SceneNodeId>>, // None until the lists are updated
	outdated: bool, // if a node was given away that one of the unloaded nodes was shown for
}

/// A request for [`SceneChildrenData`]. What is in a node never changes here.
struct ChildrenList {
	id: SceneNodeId,
	node: SceneryNode,
	allowed_ticks: SmallVec<[DirtyState; 1]>, // what was not canceled
	unanswered: SmallVec<[StreamId; 1]>,
	dirty_state: DirtyState, // of the answers, dirty since the node was given to another source
}

/// The requests for the [`SceneNodeData`] of a node.
struct Reader {
	param_id: ParamId,
	node: SceneryNode,
	waiting: SmallVec<[DirtyState; 1]>,
	used: bool, // the data that was passed, until everything is canceled
}

impl ProducingNodeAPI<SceneNodesData> for ScenerySource {
	fn request(&mut self, requests: &[streaming_api::RequestArgs<SceneNodesData>]) {
		self.lists_changed = true;
		for &streaming_api::RequestArgs { stream_id, param_id, params: request, allowed_tick } in requests {
			let list = self.lists.get_or_insert_with(param_id, || {
				NodesList { request, allowed_ticks: SmallVec::new(), unanswered: SmallVec::new(), listed: None, outdated: false }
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

struct SceneryChildrenParams;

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
			.map(|request| (ids.node(*request.params).is_some() && !self.given.contains_key(request.params)).then_some(1.0))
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

struct SceneryFulfillerParams;

impl DynParam<simple_api::FulfillerParams<SceneNodeData>> for SceneryFulfillerParams {
	type Param = (simple_api::Requester<'static, 'static, Heightmap>, Res<'static, SceneryIds>);
}

impl simple_api::FulfillerAPI<SceneNodeData> for ScenerySource {
	fn cost(&self, fulfiller_params: &mut simple_api::DynFulfillerParams<SceneNodeData>, requests: &[simple_api::CostArgs<'_, SceneNodeData>]) -> SmallVec<[Option<f32>; 4]> {
		let (_, ids) = fulfiller_params.get::<SceneryFulfillerParams>();
		requests.iter()
			.map(|request| (ids.node(*request.params).is_some() && !self.given.contains_key(request.params)).then_some(1.0))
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

	// What the rocks stood on is canceled in cancel_ground, also for those that were given away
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

struct SceneryOwnershipParams;

impl DynParam<OwnershipFulfillerParams<SceneNodeData>> for SceneryOwnershipParams {
	type Param = Res<'static, SceneryIds>;
}

impl OwnershipFulfillerAPI<SceneNodeData> for ScenerySource {
	fn lose_ownership(
		&mut self,
		ownership_params: &mut DynOwnershipFulfillerParams<SceneNodeData>,
		params: &[SceneNodeId],
		earliest: u64,
	) -> SmallVec<[ParamId; 4]> {
		let ids = ownership_params.get::<SceneryOwnershipParams>();
		let dirty_state = DirtyState::Dirty { tick: earliest };
		let lost: HashMap<SceneNodeId, SceneryNode> = params.iter()
			.filter(|id| !self.given.contains_key(id))
			.filter_map(|&id| Some((id, ids.node(id)?)))
			.collect();
		for (_, list) in self.children_lists.iter_mut() {
			if lost.contains_key(&list.id) { list.dirty_state = dirty_state; }
		}
		// The new source goes on with what is listed
		let nodes: HashSet<SceneryNode> = lost.values().copied().collect();
		for (_, NodesList { listed, outdated, .. }) in self.lists.iter_mut() {
			let Some(listed) = listed else { continue };
			listed.retain(|&id| !ids.node(id).is_some_and(|node| node.with_ancestors().any(|node| nodes.contains(&node))));
			let mut around = nodes.iter().flat_map(|node| node.with_ancestors());
			*outdated |= around.any(|node| ids.by_node.get(&node).is_some_and(|id| listed.contains(id)));
			self.lists_changed |= *outdated;
		}

		let mut requested = SmallVec::new();
		for id in lost.into_keys() {
			self.given.insert(id, dirty_state);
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

impl ScenerySource {
	/// The rocks on the terrain that something reads.
	fn read_rocks(&self) -> impl Iterator<Item = (&Reader, TileKey)> {
		self.readers.values().filter_map(|reader| match reader.node {
			SceneryNode::Rock { cell, index } => Some((reader, rock_tile(cell, index))),
			_ => None,
		})
	}
}

/// Splits the unloaded nodes that are too large for any of the requests.
struct SceneryView<'a> {
	given: &'a HashMap<SceneNodeId, DirtyState>,
	requests: Vec<SceneNodeRequest>,
}

impl SceneryView<'_> {
	fn find_nodes(&self, request: SceneNodeRequest, ids: &mut SceneryIds, allocator: &mut SceneNodeAllocator) -> Vec<SceneNodeId> {
		let mut found = Vec::new();
		let mut queue = vec![(SceneryNode::ROOT, Transform::IDENTITY)];
		while let Some((node, parent_transform)) = queue.pop() {
			let id = ids.id(node, allocator);
			if self.given.contains_key(&id) { continue; }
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

fn dirty_lists(
	mut source: Single<&mut ScenerySource>,
	mut ids: ResMut<SceneryIds>,
	mut allocator: ResMut<SceneNodeAllocator>,
	mut dirtier: gather::DataDirtier<SceneNodesData>,
) {
	let ScenerySource { given, lists, lists_changed, .. } = &mut **source;
	if !std::mem::take(lists_changed) { return; }
	let view = SceneryView { given, requests: lists.iter().map(|(_, list)| list.request).collect() };
	let mut diffs: Vec<(ParamId, Option<SceneNodesDiff>)> = Vec::new();
	for (param_id, NodesList { request, listed, outdated, .. }) in lists.iter_mut() {
		let found: HashSet<SceneNodeId> = view.find_nodes(*request, &mut ids, &mut allocator).into_iter().collect();
		if std::mem::take(outdated) {
			diffs.push((param_id, None));
		} else if let Some(listed) = listed {
			diffs.extend(found.difference(listed).map(|&id| (param_id, Some(SceneNodesDiff::Added(id)))));
			diffs.extend(listed.difference(&found).map(|&id| (param_id, Some(SceneNodesDiff::Removed(id)))));
		}
		*listed = Some(found);
	}
	if diffs.is_empty() { return; }
	let dirtied_tick = dirtier.current_tick();
	let dirtied: Vec<_> = diffs.iter()
		.map(|(param_id, diff)| streaming_api::DirtyDataArgs { param_id: *param_id, dirtied_tick, diff: diff.as_ref() })
		.collect();
	dirtier.mark_dirty(&dirtied);
}

fn dirty_rocks(mut source: Single<&mut ScenerySource>, mut dirtier: simple_api::DataDirtier<SceneNodeData>) {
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

fn pass_lists(mut source: Single<&mut ScenerySource>, mut passer: gather::DataPasser<SceneNodesData>) {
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

fn pass_children_lists(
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

fn pass_nodes(
	mut source: Single<&mut ScenerySource>,
	mut ids: ResMut<SceneryIds>,
	mut allocator: ResMut<SceneNodeAllocator>,
	mut passer: simple_api::DataPasser<SceneNodeData>,
) {
	let ScenerySource { self_entity, ground, given, readers, readers_by_param, waiting, .. } = &mut **source;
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
		let given = given.get(id);
		let dirty_state = given.map_or(dirty_state, |given| dirty_state.min(*given));
		let previous_len = reader.waiting.len();
		reader.waiting.retain(|allowed_tick| *allowed_tick > dirty_state);
		if reader.waiting.len() == previous_len { return previous_len > 0; }
		reader.used = given.is_none();
		passes.push(simple_api::StoragePassDataArgs { param_id, dirty_state, data });
		let is_waiting = !reader.waiting.is_empty();
		if !is_waiting && given.is_some() {
			readers.remove(id);
			readers_by_param.remove(param_id);
		}
		is_waiting
	});
	if !passes.is_empty() { passer.pass_data(*self_entity, &mut passes); }
}

// ============================ Ground ============================

/// The [`Heightmap`] tiles that the live rocks stand on.
#[derive(Default)]
struct RockGround {
	tiles: HashMap<TileKey, GroundTile>,
	by_param: IdMap<ParamId, TileKey>,
	dirtied: HashMap<TileKey, u64>, // since when, until the rocks are dirtied too
}

struct GroundTile {
	param_id: ParamId,
	requested: Option<DirtyState>,
	heights: Option<(Arc<Heights>, DirtyState)>,
}

impl SimpleRequesterAPI<Heightmap> for ScenerySource {
	fn pass_data(&mut self, passed: &[simple_api::PassDataArgs<'_, Heightmap>]) {
		for &simple_api::PassDataArgs { param_id, dirty_state, data } in passed {
			let RockGround { tiles, by_param, .. } = &mut self.ground;
			let Some(tile) = by_param.get(param_id).and_then(|tile_key| tiles.get_mut(tile_key)) else { continue };
			tile.pass(data.clone(), dirty_state);
		}
	}

	fn dirty_data(&mut self, dirtied: &[simple_api::DirtyDataArgs<'_, Heightmap>]) {
		for &simple_api::DirtyDataArgs { param_id, dirtied_tick, .. } in dirtied {
			let RockGround { tiles, by_param, dirtied } = &mut self.ground;
			let Some(&tile_key) = by_param.get(param_id) else { continue };
			let Some(tile) = tiles.get_mut(&tile_key) else { continue };
			tile.requested = None; // heights that are on their way can be from before this
			if let Some((_, dirty_state)) = &mut tile.heights { *dirty_state = (*dirty_state).min(DirtyState::Dirty { tick: dirtied_tick }); }
			dirtied.entry(tile_key).and_modify(|tick| *tick = dirtied_tick.min(*tick)).or_insert(dirtied_tick);
		}
	}

	fn fail(&mut self, fails: &[simple_api::FailArgs]) {
		for &simple_api::FailArgs { param_id, .. } in fails {
			let RockGround { tiles, by_param, .. } = &mut self.ground;
			let Some(tile) = by_param.get(param_id).and_then(|tile_key| tiles.get_mut(tile_key)) else { continue };
			tile.requested = None; // is requested again
		}
	}
}

impl GroundTile {
	fn pass(&mut self, heights: Arc<Heights>, dirty_state: DirtyState) {
		self.requested.take_if(|requested| *requested <= dirty_state);
		self.heights = Some((heights, dirty_state));
	}
}

impl RockGround {
	fn request(&mut self, requester: &mut Requester<Heightmap>, source: Entity, tile_key: TileKey, allowed_tick: DirtyState) {
		let has = |tile: &GroundTile| tile.requested >= Some(allowed_tick) || tile.heights.as_ref().is_some_and(|(_, dirty_state)| *dirty_state >= allowed_tick);
		if self.tiles.get(&tile_key).is_some_and(has) { return; }
		for (param_id, data) in requester.request(source, &[simple_api::StorageRequestArgs { params: &tile_key, allowed_tick }]) {
			self.by_param.insert(param_id, tile_key);
			let tile = self.tiles.entry(tile_key).or_insert(GroundTile { param_id, requested: None, heights: None });
			(tile.param_id, tile.requested) = (param_id, Some(allowed_tick));
			if let Some((heights, dirty_state)) = data { tile.pass(heights, dirty_state); }
		}
	}

	fn heights(&self, tile_key: TileKey) -> Option<&(Arc<Heights>, DirtyState)> {
		self.tiles.get(&tile_key)?.heights.as_ref()
	}
}

fn cancel_ground(mut source: Single<&mut ScenerySource>, mut requester: Requester<Heightmap>) {
	let used: HashSet<TileKey> = source.read_rocks().map(|(_, tile_key)| tile_key).collect();
	let ScenerySource { self_entity, ground: RockGround { tiles, by_param, .. }, .. } = &mut **source;
	let mut cancels = Vec::new();
	tiles.retain(|tile_key, tile| {
		if used.contains(tile_key) { return true; }
		by_param.remove(tile.param_id);
		cancels.push(simple_api::CancelArgs { param_id: tile.param_id, latest: DirtyState::UpToDate, oldest: None });
		false
	});
	if !cancels.is_empty() { requester.cancel(*self_entity, &cancels); }
}

/// Heights that got dirty before a waiting rock was passed are requested again.
fn restart_stale_ground(mut source: Single<&mut ScenerySource>, mut requester: Requester<Heightmap>) {
	let ScenerySource { self_entity, ground, readers, waiting, .. } = &mut **source;
	for reader in waiting.iter().filter_map(|id| readers.get(id)) {
		let SceneryNode::Rock { cell, index } = reader.node else { continue };
		let Some(&allowed_tick) = reader.waiting.iter().max() else { continue };
		ground.request(&mut requester, *self_entity, rock_tile(cell, index), allowed_tick);
	}
}

// ============================ Rendering ============================

/// The mesh of a [`SceneryNode`]. It stays the same when the node is edited, whichever source the node belongs to then.
struct SceneryMesh;

impl DataType for SceneryMesh {
	type Params = SceneryNode;
	type Data = Option<Mesh3d>;
	type Diff = ();
}

impl ComponentData for SceneryMesh {
	type Component = Mesh3d;
}

async fn build_scenery_mesh(node: Params<SceneryNode>, sender: SimpleSender<SceneryMesh>, meshes: MainThread<SResMut<Assets<Mesh>>>) {
	let mesh = match *node {
		SceneryNode::Rock { cell, index } => rock_mesh(rock_radius(index), cell, index as u32),
		SceneryNode::IslandRock { cell, index } => rock_mesh(ROCK_RADII[0], cell, 200 + index as u32),
		SceneryNode::Island { .. } => island_mesh(),
		SceneryNode::Cell { .. } | SceneryNode::IslandRocks { .. } => {
			sender.pass(None);
			return;
		}
	};
	meshes.run(move |mut meshes| sender.pass(Some(Mesh3d(meshes.add(mesh)))));
}

fn rock_mesh(radius: u32, cell: UVec2, salt: u32) -> Mesh {
	let mut mesh = Sphere::new(radius as f32).mesh().ico(2).unwrap();
	let phase = Vec3::new(hash(cell, salt * 3 + 1000), hash(cell, salt * 3 + 1001), hash(cell, salt * 3 + 1002)) * TAU;
	if let Some(VertexAttributeValues::Float32x3(positions)) = mesh.attribute_mut(Mesh::ATTRIBUTE_POSITION) {
		for position in positions {
			let direction = Vec3::from(*position) / radius as f32;
			let dents = (direction * 3.0 + phase).to_array().map(f32::sin).iter().sum::<f32>() / 3.0;
			*position = (direction * radius as f32 * (0.8 + dents * 0.2)).into();
		}
	}
	mesh.duplicate_vertices();
	mesh.compute_flat_normals();
	mesh
}

fn island_mesh() -> Mesh {
	let cone = Cone { radius: ISLAND_RADIUS as f32, height: ISLAND_DEPTH as f32 };
	cone.mesh().resolution(12).build().rotated_by(Quat::from_rotation_x(PI)).translated_by(Vec3::Y * ISLAND_DEPTH as f32 / -2.0)
}

/// Only the nodes that are loaded for rendering get a mesh, other loaders can have them without it.
fn want_meshes(
	mut commands: Commands,
	index: Res<SceneNodeIndex>,
	ids: Res<SceneryIds>,
	loaders: Query<&LoaderNodes, With<MainRendering>>,
	ignored: Query<(), Or<(With<Want<SceneryMesh>>, With<UnloadedNode>)>>,
	wanting: Query<(Entity, &SceneNodeId), With<Want<SceneryMesh>>>,
) {
	let rendered: HashSet<SceneNodeId> = loaders.iter().flat_map(LoaderNodes::iter).filter(|&id| ids.node(id).is_some()).collect();
	for &id in &rendered {
		let Some(node) = ids.node(id) else { continue };
		let Some(entity) = index.entity(id).filter(|&entity| !ignored.contains(entity)) else { continue };
		commands.entity(entity).want::<SceneryMesh>(node);
	}
	for (entity, &id) in &wanting {
		if !rendered.contains(&id) { commands.entity(entity).unwant::<SceneryMesh>().remove::<MeshMaterial3d<StandardMaterial>>(); }
	}
}

#[derive(Resource)]
struct SceneryMaterials {
	rock: Handle<StandardMaterial>,
	island: Handle<StandardMaterial>,
}

fn add_scenery_materials(mut commands: Commands, materials: Res<SceneryMaterials>, ids: Res<SceneryIds>, nodes: Query<(Entity, &SceneNodeId), (With<Want<SceneryMesh>>, Added<Mesh3d>)>) {
	for (entity, &id) in &nodes {
		let is_island = matches!(ids.node(id), Some(SceneryNode::Island { .. }));
		commands.entity(entity).insert(MeshMaterial3d(if is_island { materials.island.clone() } else { materials.rock.clone() }));
	}
}

fn draw_unloaded_nodes(settings: Res<LodCameraSettings>, nodes: Query<(&GlobalTransform, &NodeBounds), With<UnloadedNode>>, mut gizmos: Gizmos) {
	if !settings.show_regions { return; }
	for (transform, bounds) in &nodes {
		gizmos.cube(*transform * region_transform(bounds.region().into()), Color::srgb(1.0, 0.6, 0.2));
	}
}

// ============================ Camera ============================

fn setup_scenery(mut commands: Commands, mut materials: ResMut<Assets<StandardMaterial>>) {
	let mut material = |base_color| materials.add(StandardMaterial { base_color, perceptual_roughness: 1.0, ..default() });
	commands.insert_resource(SceneryMaterials { rock: material(Color::srgb(0.45, 0.43, 0.4)), island: material(Color::srgb(0.35, 0.5, 0.25)) });
	commands.spawn((Name::new("SceneryLoader"), MainRendering, SceneLoader::default()));
}

fn follow_camera(
	settings: Res<LodCameraSettings>,
	camera: Single<&GlobalTransform, With<LodCamera>>,
	mut loader: Single<&mut SceneLoader, With<MainRendering>>,
) {
	if settings.frozen { return; }
	let center = (camera.translation() / CELL_SIZE as f32).round().as_ivec3() * CELL_SIZE as i32;
	let request = |radius: u32, max_size| SceneNodeRequest {
		region: NonZeroRegion::new(center - radius as i32, UVec3::splat(radius * 2)).unwrap(),
		max_size,
	};
	let requests = vec![request(CELL_SIZE * 2, 0), request(CELL_SIZE * 8, CELL_SIZE * 2), request(CELL_SIZE * 32, CELL_SIZE * 8)];
	if loader.requests != requests { loader.requests = requests; }
}

fn edit_scenery(
	keys: Res<ButtonInput<KeyCode>>,
	camera: Single<&GlobalTransform, With<LodCamera>>,
	scene: SceneQuery,
	ids: Res<SceneryIds>,
	nodes: Query<(&SceneNodeId, &Transform, Option<&ChildOf>), Without<UnloadedNode>>,
	transforms: Query<&GlobalTransform>,
	mut store: Single<&mut SceneStore>,
) {
	let (push, delete) = (keys.just_pressed(KeyCode::KeyR), keys.just_pressed(KeyCode::KeyX));
	if !push && !delete { return; }
	let mut looked_at = None;
	scene.raycast(camera.translation(), *camera.forward(), None, |hit| {
		let (&id, &transform, parent) = nodes.get(hit.entity).ok()?;
		ids.node(id)?;
		looked_at = Some((id, transform, parent.map(ChildOf::parent)));
		Some(hit.bounds_distance)
	});
	let Some((id, mut transform, parent)) = looked_at else { return };
	if delete {
		store.delete(id);
		return;
	}
	let push = camera.forward().with_y(0.0).normalize_or_zero() * PUSH_DISTANCE;
	let to_parent = parent.and_then(|parent| transforms.get(parent).ok()).map_or(Quat::IDENTITY, |parent| parent.rotation().inverse());
	transform.translation += to_parent * push;
	store.set_transform(id, transform);
}

pub struct SceneryPlugin;

impl Plugin for SceneryPlugin {
	fn build(&self, app: &mut App) {
		app.add_plugins(SceneStorePlugin)
			.register_producer_gather::<SceneNodesData, ScenerySource>()
			.register_component_as::<dyn streaming_api::FulfillerAPI<SceneChildrenData>, ScenerySource>()
			.register_dyn_param::<streaming_api::FulfillerParams<SceneChildrenData>, SceneryChildrenParams>()
			.register_ownership_fulfiller::<SceneNodeData, ScenerySource>()
			.register_component_as::<dyn RequesterAPI<Heightmap>, ScenerySource>()
			.register_dyn_param::<simple_api::FulfillerParams<SceneNodeData>, SceneryFulfillerParams>()
			.register_dyn_param::<OwnershipFulfillerParams<SceneNodeData>, SceneryOwnershipParams>()
			.init_resource::<SceneryIds>()
			.register_required_components::<SceneNodeId, Visibility>()
			.add_component_data::<SceneryMesh>()
			.compute_simple::<SceneryMesh>()
			.run(build_scenery_mesh)
			.add_systems(Startup, setup_scenery)
			.add_systems(Update, (follow_camera, edit_scenery, draw_unloaded_nodes))
			.add_systems(PostUpdate, add_scenery_materials)
			.add_systems(BileDataSchedule, (
				(want_meshes, dirty_lists, dirty_rocks).in_set(BileDataSystemSet::PropagateDirty),
				cancel_ground.in_set(BileDataSystemSet::Cancel),
				restart_stale_ground.in_set(BileDataSystemSet::Request),
				(pass_lists, pass_children_lists, pass_nodes).in_set(BileDataSystemSet::PassData),
			));
		let source = app.world_mut().spawn(Name::new("ScenerySource")).id();
		app.world_mut().entity_mut(source).insert(ScenerySource {
			self_entity: source,
			ground: RockGround::default(),
			given: HashMap::new(),
			lists: IdMap::default(),
			lists_changed: false,
			children_lists: IdMap::default(),
			readers: HashMap::new(),
			readers_by_param: IdMap::default(),
			waiting: HashSet::new(),
		});
	}
}
