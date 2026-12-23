use std::{collections::{BTreeSet, HashMap, HashSet}, f32::consts::TAU, sync::Arc};

use bevy::prelude::*;
use bevy_trait_query::RegisterExt;
use bile_data::{
	BileDataSchedule, BileDataSystemSet, DirtyState, IdMap, ParamId, btree_drain,
	cancel_range::in_cancel_range,
	simple::{
		api::{self as simple_api, Requester, RequesterAPI, SimpleFulfillerAPI, SimpleRequesterAPI},
		ownership::{
			api::{GainOwnershipArgs, SimpleOwnershipFulfillerAPI},
			storage::BileRegisterOwnershipFulfiller,
		},
	},
	streaming::{
		api as streaming_api,
		gather::{self, BileRegisterGather, ProducingNodeAPI},
	},
};
use bile_math::NonZeroRegion;
use bile_scene::{
	NodeBounds, NodeListings, SceneLoader, SceneNode, SceneNodeData, SceneNodeEntry, SceneNodeId, SceneNodeRequest, SceneNodesData, SceneQuery, SceneStore,
	SceneStorePlugin, UnloadedNode,
};
use bile_tiles::TileKey;
use smallvec::SmallVec;

use crate::{
	heightmap::{Heightmap, Heights},
	lod_camera::{LodCamera, LodCameraSettings, region_transform},
	terrain::TILE_SIZE,
};

const CELL_SIZE: u32 = 512;
const CELL_HALF_HEIGHT: i32 = 256;
const ROOT_LEVEL: u8 = 16;
const ROCKS_PER_CELL: u8 = 12;
const ROCK_RADII: [u32; 3] = [3, 6, 12];
const ROCK_MARGIN: f32 = 17.0; // Keeps the bounds of a rock inside of its cell, however it is rotated
const PUSH_DISTANCE: f32 = 20.0;

/// The world is an unloaded cell. It is split into four smaller ones where it is too large, and the smallest into rocks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SceneryNode {
	Cell { level: u8, cell: UVec2 },
	Rock { cell: UVec2, index: u8 },
}

impl SceneryNode {
	const ROOT: Self = Self::Cell { level: ROOT_LEVEL, cell: UVec2::ZERO };
	const TAG: u64 = 0x5CE << 52; // No other nodes have ids with it

	// A node always has the same id, so it can be unloaded and generated again
	fn id(self) -> SceneNodeId {
		let (kind, cell) = match self {
			Self::Cell { level, cell } => (level, cell),
			Self::Rock { cell, index } => (ROOT_LEVEL + 1 + index, cell),
		};
		SceneNodeId::from_raw(Self::TAG | (kind as u64) << 40 | (cell.x as u64) << 20 | cell.y as u64)
	}

	fn from_id(SceneNodeId(id): SceneNodeId) -> Option<Self> {
		if id & (0xFFF << 52) != Self::TAG { return None; }
		let cell = UVec2::new((id >> 20) as u32 & 0xFFFFF, id as u32 & 0xFFFFF);
		let kind = (id >> 40) as u8;
		Some(if kind <= ROOT_LEVEL { Self::Cell { level: kind, cell } } else { Self::Rock { cell, index: kind - ROOT_LEVEL - 1 } })
	}

	fn contents(self) -> Vec<Self> {
		match self {
			Self::Cell { level: 0, cell } => (0..ROCKS_PER_CELL).map(|index| Self::Rock { cell, index }).collect(),
			Self::Cell { level, cell } => [UVec2::ZERO, UVec2::X, UVec2::Y, UVec2::ONE].map(|quarter| Self::Cell { level: level - 1, cell: cell * 2 + quarter }).into(),
			Self::Rock { .. } => Vec::new(),
		}
	}
}

fn cell_entry(level: u8, cell: UVec2) -> SceneNodeEntry {
	let size = CELL_SIZE << level;
	SceneNodeEntry {
		parent: None,
		transform: Transform::from_translation(cell_min(level, cell)),
		bounds: NonZeroRegion::new(IVec3::new(0, -CELL_HALF_HEIGHT, 0), UVec3::new(size, CELL_HALF_HEIGHT as u32 * 2, size)).unwrap(),
		unloaded: true,
	}
}

fn rock_entry(cell: UVec2, index: u8, heights: &Heights) -> SceneNodeEntry {
	let position = rock_position(cell, index);
	let radius = rock_radius(index) as i32;
	SceneNodeEntry {
		parent: None,
		transform: Transform::from_xyz(position.x, heights.sample(position), position.y).with_rotation(Quat::from_rotation_y(hash(cell, index as u32 * 3 + 2) * TAU)),
		bounds: NonZeroRegion::from_min_end(IVec3::splat(-radius), IVec3::splat(radius)).unwrap(),
		unloaded: false,
	}
}

fn rock_position(cell: UVec2, index: u8) -> Vec2 {
	let random = Vec2::new(hash(cell, index as u32 * 3), hash(cell, index as u32 * 3 + 1));
	cell_min(0, cell).xz() + ROCK_MARGIN + random * (CELL_SIZE as f32 - ROCK_MARGIN * 2.0)
}

/// The tile with the heights that a rock stands on.
fn rock_tile(cell: UVec2, index: u8) -> TileKey {
	let tile = (rock_position(cell, index) / TILE_SIZE as f32).floor().as_ivec2() * TILE_SIZE as i32;
	TileKey::new(NonZeroRegion::new(IVec3::new(tile.x, 0, tile.y), UVec3::splat(TILE_SIZE)).unwrap(), 0)
}

fn cell_min(level: u8, cell: UVec2) -> Vec3 {
	let min = (cell * (CELL_SIZE << level)).as_ivec2() - (CELL_SIZE << (ROOT_LEVEL - 1)) as i32;
	Vec3::new(min.x as f32, 0.0, min.y as f32)
}

fn rock_radius(index: u8) -> u32 {
	ROCK_RADII[index as usize % ROCK_RADII.len()]
}

fn hash(cell: UVec2, salt: u32) -> f32 {
	let mut hash = cell.x.wrapping_mul(0x9E3779B1) ^ cell.y.wrapping_mul(0x85EBCA77) ^ salt.wrapping_mul(0xC2B2AE3D);
	hash = (hash ^ (hash >> 15)).wrapping_mul(0x2C1B3C6D);
	hash = (hash ^ (hash >> 12)).wrapping_mul(0x297A2D39);
	(hash ^ (hash >> 15)) as f32 / u32::MAX as f32
}

// ============================ Source ============================

/// Generates the [`SceneryNode`]s, except for those that were given to another source.
#[derive(Component, Default)]
struct ScenerySource {
	given: HashSet<SceneNodeId>,
	listings: NodeListings,
	live: HashMap<ParamId, LiveNode>,
}

struct LiveNode {
	node: SceneryNode,
	waiting: BTreeSet<DirtyState>,
	used: Option<DirtyState>, // the freshest request that was answered
}

impl ProducingNodeAPI<SceneNodesData> for ScenerySource {
	fn request(&mut self, requests: &[streaming_api::RequestArgs<SceneNodesData>]) {
		self.listings.request(requests);
	}

	fn cancel(&mut self, cancels: &[streaming_api::CancelArgs]) {
		self.listings.cancel(cancels);
	}
}

impl SimpleFulfillerAPI<SceneNodeData> for ScenerySource {
	fn cost(&self, requests: &[simple_api::CostArgs<'_, SceneNodeData>]) -> SmallVec<[Option<f32>; 4]> {
		requests.iter()
			.map(|request| (SceneryNode::from_id(*request.params).is_some() && !self.given.contains(request.params)).then_some(1.0))
			.collect()
	}

	fn request(&mut self, requests: &mut Vec<simple_api::RequestArgs<SceneNodeData>>) {
		for simple_api::RequestArgs { param_id, params, allowed_tick } in requests.drain(..) {
			let Some(node) = SceneryNode::from_id(params) else { continue };
			self.live.entry(param_id).or_insert_with(|| LiveNode { node, waiting: BTreeSet::new(), used: None }).waiting.insert(allowed_tick);
		}
	}

	fn cancel(&mut self, cancels: &[simple_api::CancelArgs]) {
		for &simple_api::CancelArgs { param_id, latest, oldest } in cancels {
			let Some(LiveNode { waiting, used, .. }) = self.live.get_mut(&param_id) else { continue };
			waiting.retain(|&dirty_state| !in_cancel_range(dirty_state, latest, oldest));
			used.take_if(|used| in_cancel_range(*used, latest, oldest));
			if waiting.is_empty() && used.is_none() { self.live.remove(&param_id); }
		}
	}
}

impl SimpleOwnershipFulfillerAPI<SceneNodeData> for ScenerySource {
	fn lose_ownership(&mut self, params: &[&SceneNodeId]) {
		self.given.extend(params.iter().copied());
		// Only the new source is waiting for the data now
		for live in self.live.values_mut().filter(|live| params.contains(&&live.node.id())) {
			live.waiting.retain(|&allowed_tick| allowed_tick == DirtyState::UpToDate);
		}
	}

	fn gain_ownership(&mut self, gains: &mut Vec<GainOwnershipArgs<SceneNodeData>>) {
		for gain in gains.drain(..) { self.given.remove(&gain.params); }
	}
}

/// The [`Heightmap`] tiles that the live rocks stand on.
#[derive(Component, Default)]
struct RockGround {
	tiles: HashMap<TileKey, GroundTile>,
	by_param: IdMap<ParamId, TileKey>,
	dirtied: HashMap<TileKey, u64>, // the last tick they were clean, until the rocks are dirtied too
}

struct GroundTile {
	param_id: ParamId,
	requested: Option<DirtyState>,
	heights: Option<(Arc<Heights>, DirtyState)>,
}

impl SimpleRequesterAPI<Heightmap> for RockGround {
	fn pass_data(&mut self, passed: &[simple_api::PassDataArgs<'_, Heightmap>]) {
		for &simple_api::PassDataArgs { param_id, dirty_state, data } in passed {
			let Some(tile) = self.by_param.get(param_id).and_then(|tile_key| self.tiles.get_mut(tile_key)) else { continue };
			tile.pass(data.clone(), dirty_state);
		}
	}

	fn dirty_data(&mut self, dirtied: &[simple_api::DirtyDataArgs<'_, Heightmap>]) {
		for &simple_api::DirtyDataArgs { param_id, last_clean_tick, .. } in dirtied {
			let Some(&tile_key) = self.by_param.get(param_id) else { continue };
			if let Some((_, dirty_state)) = self.tiles.get_mut(&tile_key).and_then(|tile| tile.heights.as_mut()) {
				*dirty_state = (*dirty_state).min(DirtyState::Dirty { tick: last_clean_tick });
			}
			self.dirtied.entry(tile_key).and_modify(|tick| *tick = last_clean_tick.min(*tick)).or_insert(last_clean_tick);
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
		if self.tiles.get(&tile_key).is_some_and(|tile| tile.requested >= Some(allowed_tick)) { return; }
		for (param_id, data) in requester.request(source, &[simple_api::StorageRequestArgs { params: &tile_key, allowed_tick }]) {
			self.by_param.insert(param_id, tile_key);
			let tile = self.tiles.entry(tile_key).or_insert(GroundTile { param_id, requested: None, heights: None });
			tile.requested = Some(allowed_tick);
			if let Some((heights, dirty_state)) = data { tile.pass(heights, dirty_state); }
		}
	}

	fn heights(&self, tile_key: TileKey) -> Option<&(Arc<Heights>, DirtyState)> {
		self.tiles.get(&tile_key)?.heights.as_ref()
	}
}

/// Splits the cells that are too large for any of the requests.
fn find_nodes(request: SceneNodeRequest, all_requests: &[SceneNodeRequest]) -> Vec<SceneNodeId> {
	let mut found = Vec::new();
	let mut queue = vec![SceneryNode::ROOT];
	while let Some(node) = queue.pop() {
		if let SceneryNode::Cell { level, cell } = node {
			let SceneNodeEntry { transform, bounds, .. } = cell_entry(level, cell);
			if !request.overlaps(&transform, bounds) { continue; }
			if all_requests.iter().any(|other| other.max_size < bounds.size().max_element() && other.overlaps(&transform, bounds)) {
				queue.extend(node.contents());
				continue;
			}
		}
		found.push(node.id());
	}
	found
}

fn dirty_scenery(
	source: Single<(&mut ScenerySource, &mut RockGround)>,
	mut lists: gather::DataDirtier<SceneNodesData>,
	mut nodes: simple_api::DataDirtier<SceneNodeData>,
) {
	let (mut source, mut ground) = source.into_inner();
	let ScenerySource { given, listings, live } = &mut *source;
	let requests: Vec<SceneNodeRequest> = listings.requests().collect();
	listings.update(&mut lists, |request| find_nodes(request, &requests).into_iter().filter(|id| !given.contains(id)).collect());

	if ground.dirtied.is_empty() { return; }
	let ground_dirtied = std::mem::take(&mut ground.dirtied);
	let dirtied: Vec<_> = live.iter()
		.filter_map(|(&param_id, live)| {
			let SceneryNode::Rock { cell, index } = live.node else { return None };
			let &last_clean_tick = ground_dirtied.get(&rock_tile(cell, index))?;
			Some(simple_api::DirtyDataArgs { param_id, last_clean_tick, diff: None })
		})
		.collect();
	if !dirtied.is_empty() { nodes.mark_dirty(&dirtied); }
}

fn request_ground(source: Single<(Entity, &ScenerySource, &mut RockGround)>, mut requester: Requester<Heightmap>) {
	let (entity, source, mut ground) = source.into_inner();
	let ground = &mut *ground;
	let mut used = HashSet::new();
	for LiveNode { node, waiting, .. } in source.live.values() {
		let &SceneryNode::Rock { cell, index } = node else { continue };
		let tile_key = rock_tile(cell, index);
		used.insert(tile_key);
		let Some(&allowed_tick) = waiting.last() else { continue };
		if ground.heights(tile_key).is_some_and(|(_, dirty_state)| *dirty_state >= allowed_tick) { continue; }
		ground.request(&mut requester, entity, tile_key, allowed_tick);
	}
	let mut cancels = Vec::new();
	ground.tiles.retain(|tile_key, tile| {
		if used.contains(tile_key) { return true; }
		ground.by_param.remove(tile.param_id);
		cancels.push(simple_api::CancelArgs { param_id: tile.param_id, latest: DirtyState::UpToDate, oldest: None });
		false
	});
	if !cancels.is_empty() { requester.cancel(entity, &cancels); }
}

fn pass_scenery(
	source: Single<(Entity, &mut ScenerySource, &RockGround)>,
	mut lists: gather::DataPasser<SceneNodesData>,
	mut nodes: simple_api::DataPasser<SceneNodeData>,
) {
	let (entity, mut source, ground) = source.into_inner();
	source.listings.answer(entity, &mut lists);

	let mut passes = Vec::new();
	let ScenerySource { given, live, .. } = &mut *source;
	for (&param_id, LiveNode { node, waiting, used }) in live.iter_mut() {
		let Some(&oldest) = waiting.first() else { continue };
		let (entry, dirty_state) = match *node {
			SceneryNode::Cell { level, cell } => (cell_entry(level, cell), DirtyState::UpToDate),
			SceneryNode::Rock { cell, index } => match ground.heights(rock_tile(cell, index)) {
				Some((heights, dirty_state)) if *dirty_state >= oldest => (rock_entry(cell, index, heights), *dirty_state),
				_ => continue,
			},
		};
		if let Some(answered) = btree_drain::set_drain_range(waiting, ..=dirty_state).last() { *used = Some(*answered); }
		passes.push(simple_api::StoragePassDataArgs { param_id, dirty_state, data: Some(entry) });
	}
	live.retain(|_, live| !live.waiting.is_empty() || !given.contains(&live.node.id()));
	if !passes.is_empty() { nodes.pass_data(entity, &mut passes); }
}

// ============================ Entities ============================

#[derive(Resource)]
struct RockAssets {
	meshes: [Handle<Mesh>; ROCK_RADII.len()],
	material: Handle<StandardMaterial>,
}

fn setup_scenery(mut commands: Commands, mut meshes: ResMut<Assets<Mesh>>, mut materials: ResMut<Assets<StandardMaterial>>) {
	commands.insert_resource(RockAssets {
		meshes: ROCK_RADII.map(|radius| meshes.add(Sphere::new(radius as f32).mesh().ico(1).unwrap())),
		material: materials.add(StandardMaterial { base_color: Color::srgb(0.45, 0.43, 0.4), perceptual_roughness: 1.0, ..default() }),
	});
	commands.spawn(SceneLoader::default());
}

fn follow_camera(settings: Res<LodCameraSettings>, camera: Single<&GlobalTransform, With<LodCamera>>, mut loader: Single<&mut SceneLoader>) {
	if settings.frozen { return; }
	let center = (camera.translation() / CELL_SIZE as f32).round().as_ivec3() * CELL_SIZE as i32;
	let request = |radius: u32, max_size| SceneNodeRequest {
		region: NonZeroRegion::new(center - radius as i32, UVec3::splat(radius * 2)).unwrap(),
		max_size,
	};
	let requests = vec![request(CELL_SIZE * 2, 0), request(CELL_SIZE * 8, CELL_SIZE * 2), request(CELL_SIZE * 32, CELL_SIZE * 8)];
	if loader.requests != requests { loader.requests = requests; }
}

fn edit_rocks(
	keys: Res<ButtonInput<KeyCode>>,
	camera: Single<&GlobalTransform, With<LodCamera>>,
	scene: SceneQuery,
	nodes: Query<&SceneNodeId>,
	mut store: Single<&mut SceneStore>,
) {
	let (push, delete) = (keys.just_pressed(KeyCode::KeyR), keys.just_pressed(KeyCode::KeyX));
	if !push && !delete { return; }
	let mut looked_at = None;
	scene.raycast(camera.translation(), *camera.forward(), None, |hit| {
		let &id = nodes.get(hit.entity).ok()?;
		let Some(SceneryNode::Rock { .. }) = SceneryNode::from_id(id) else { return None };
		looked_at = Some((id, hit.world_transform));
		Some(hit.bounds_distance)
	});
	let Some((id, mut transform)) = looked_at else { return };
	if delete {
		store.delete(id);
	} else {
		transform.translation += camera.forward().with_y(0.0).normalize_or_zero() * PUSH_DISTANCE;
		store.set_transform(id, transform);
	}
}

fn add_rock_meshes(mut commands: Commands, assets: Res<RockAssets>, nodes: Query<(Entity, &SceneNodeId), Added<SceneNodeId>>) {
	for (entity, &id) in &nodes {
		let Some(SceneryNode::Rock { index, .. }) = SceneryNode::from_id(id) else { continue };
		commands.entity(entity).insert((Mesh3d(assets.meshes[index as usize % ROCK_RADII.len()].clone()), MeshMaterial3d(assets.material.clone())));
	}
}

fn draw_unloaded_nodes(settings: Res<LodCameraSettings>, nodes: Query<(&GlobalTransform, &NodeBounds), With<UnloadedNode>>, mut gizmos: Gizmos) {
	if !settings.show_regions { return; }
	for (transform, bounds) in &nodes {
		gizmos.cube(*transform * region_transform(bounds.region().into()), Color::srgb(1.0, 0.6, 0.2));
	}
}

pub struct SceneryPlugin;

impl Plugin for SceneryPlugin {
	fn build(&self, app: &mut App) {
		app.add_plugins(SceneStorePlugin)
			.register_producer_gather::<SceneNodesData, ScenerySource>()
			.register_ownership_fulfiller::<SceneNodeData, ScenerySource>()
			.register_component_as::<dyn RequesterAPI<Heightmap>, RockGround>()
			.register_required_components::<SceneNode, Visibility>()
			.add_systems(Startup, setup_scenery)
			.add_systems(Update, (follow_camera, edit_rocks, add_rock_meshes, draw_unloaded_nodes))
			.add_systems(BileDataSchedule, (
				dirty_scenery.in_set(BileDataSystemSet::PropagateDirty),
				(request_ground, pass_scenery).chain().in_set(BileDataSystemSet::PassData),
			));
		app.world_mut().spawn((Name::new("ScenerySource"), ScenerySource::default(), RockGround::default()));
	}
}
