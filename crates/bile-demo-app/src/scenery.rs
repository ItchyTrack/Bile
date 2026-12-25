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
	dyn_system_params::{DynParam, RegisterDynParam},
	simple::{
		api::{self as simple_api, Requester, RequesterAPI, SimpleRequesterAPI},
		ownership::{
			api::{DynOwnershipFulfillerParams, GainOwnershipArgs, OwnershipFulfillerAPI},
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
	LoaderNodes, NodeBounds, NodeListings, NodeReaders, SceneChildrenData, SceneLoader, SceneNodeAllocator, SceneNodeData, SceneNodeEntry, SceneNodeId,
	SceneNodeIndex, SceneNodeRequest, SceneNodesData, SceneQuery, UnloadedNode,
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
	given: HashSet<SceneNodeId>,
	listings: NodeListings<SceneNodesData>,
	children: NodeListings<SceneChildrenData>,
	readers: NodeReaders,
	changed: bool, // if other nodes were given since the lists were updated
}

impl ProducingNodeAPI<SceneNodesData> for ScenerySource {
	fn request(&mut self, requests: &[streaming_api::RequestArgs<SceneNodesData>]) {
		self.listings.request(requests);
	}

	fn cancel(&mut self, cancels: &[streaming_api::CancelArgs]) {
		self.listings.cancel(cancels);
	}
}

impl ProducingNodeAPI<SceneChildrenData> for ScenerySource {
	fn request(&mut self, requests: &[streaming_api::RequestArgs<SceneChildrenData>]) {
		self.children.request(requests);
	}

	fn cancel(&mut self, cancels: &[streaming_api::CancelArgs]) {
		self.children.cancel(cancels);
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
			.map(|request| (ids.node(*request.params).is_some() && !self.given.contains(request.params)).then_some(1.0))
			.collect()
	}

	fn request(&mut self, fulfiller_params: &mut simple_api::DynFulfillerParams<SceneNodeData>, requests: &mut Vec<simple_api::RequestArgs<SceneNodeData>>) {
		let (mut requester, ids) = fulfiller_params.get::<SceneryFulfillerParams>();
		for request in requests.iter() {
			let Some(SceneryNode::Rock { cell, index }) = ids.node(request.params) else { continue };
			self.ground.request(&mut requester, self.self_entity, rock_tile(cell, index), request.allowed_tick);
		}
		self.readers.request(requests);
	}

	// What the rocks stood on is canceled in cancel_ground, also for those that were given away
	fn cancel(&mut self, _: &mut simple_api::DynFulfillerParams<SceneNodeData>, cancels: &[simple_api::CancelArgs]) {
		self.readers.cancel(cancels);
	}
}

impl OwnershipFulfillerAPI<SceneNodeData> for ScenerySource {
	fn lose_ownership(&mut self, _: &mut DynOwnershipFulfillerParams<SceneNodeData>, params: &[&SceneNodeId]) {
		self.given.extend(params.iter().copied());
		self.readers.give(params);
		self.changed = true;
	}

	// The edits could not be kept here, so nothing gives nodes back
	fn gain_ownership(&mut self, _: &mut DynOwnershipFulfillerParams<SceneNodeData>, _: &mut Vec<GainOwnershipArgs<SceneNodeData>>) {}
}

impl ScenerySource {
	/// The rocks on the terrain that something reads.
	fn read_rocks<'a>(&'a self, ids: &'a SceneryIds) -> impl Iterator<Item = (ParamId, TileKey)> + 'a {
		self.readers.iter().filter_map(|(id, param_id)| match ids.node(id)? {
			SceneryNode::Rock { cell, index } => Some((param_id, rock_tile(cell, index))),
			_ => None,
		})
	}
}

/// Splits the unloaded nodes that are too large for any of the requests.
struct SceneryView<'a> {
	given: &'a HashSet<SceneNodeId>,
	requests: Vec<SceneNodeRequest>,
}

impl SceneryView<'_> {
	fn find_nodes(&self, request: SceneNodeRequest, ids: &mut SceneryIds, allocator: &mut SceneNodeAllocator) -> Vec<SceneNodeId> {
		let mut found = Vec::new();
		let mut queue = vec![(SceneryNode::ROOT, Transform::IDENTITY)];
		while let Some((node, parent_transform)) = queue.pop() {
			let id = ids.id(node, allocator);
			if self.given.contains(&id) { continue; }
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
	mut lists: gather::DataDirtier<SceneNodesData>,
	mut children_lists: gather::DataDirtier<SceneChildrenData>,
) {
	let ScenerySource { given, listings, children, changed, .. } = &mut **source;
	if !std::mem::take(changed) && !listings.changed() && !children.changed() { return; }
	let view = SceneryView { given, requests: listings.requests().copied().collect() };
	listings.update(&mut lists, |&request| Some(view.find_nodes(request, &mut ids, &mut allocator).into_iter().collect()));
	children.update(&mut children_lists, |id| {
		let node = ids.node(*id).filter(|_| !given.contains(id));
		Some(node.into_iter().flat_map(SceneryNode::children).map(|child| ids.id(child, &mut allocator)).filter(|id| !given.contains(id)).collect())
	});
}

fn dirty_rocks(mut source: Single<&mut ScenerySource>, ids: Res<SceneryIds>, mut dirtier: simple_api::DataDirtier<SceneNodeData>) {
	if source.ground.dirtied.is_empty() { return; }
	let ground_dirtied = std::mem::take(&mut source.ground.dirtied);
	let dirtied: Vec<_> = source.read_rocks(&ids)
		.filter_map(|(param_id, tile_key)| {
			let &last_clean_tick = ground_dirtied.get(&tile_key)?;
			Some(simple_api::DirtyDataArgs { param_id, last_clean_tick, diff: None })
		})
		.collect();
	if !dirtied.is_empty() { dirtier.mark_dirty(&dirtied); }
}

fn pass_scenery(
	mut source: Single<&mut ScenerySource>,
	mut ids: ResMut<SceneryIds>,
	mut allocator: ResMut<SceneNodeAllocator>,
	mut lists: gather::DataPasser<SceneNodesData>,
	mut children_lists: gather::DataPasser<SceneChildrenData>,
	mut nodes: simple_api::DataPasser<SceneNodeData>,
) {
	let ScenerySource { self_entity, ground, listings, children, readers, .. } = &mut **source;
	listings.answer(*self_entity, &mut lists);
	children.answer(*self_entity, &mut children_lists);
	readers.answer(*self_entity, &mut nodes, |id| {
		let node = ids.node(id)?;
		if let SceneryNode::Rock { cell, index } = node {
			let (heights, dirty_state) = ground.heights(rock_tile(cell, index))?;
			return Some((Some(rock_entry(cell, index, heights)), *dirty_state));
		}
		Some((node.entry(&mut ids, &mut allocator), DirtyState::UpToDate))
	});
}

// ============================ Ground ============================

/// The [`Heightmap`] tiles that the live rocks stand on.
#[derive(Default)]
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

impl SimpleRequesterAPI<Heightmap> for ScenerySource {
	fn pass_data(&mut self, passed: &[simple_api::PassDataArgs<'_, Heightmap>]) {
		for &simple_api::PassDataArgs { param_id, dirty_state, data } in passed {
			let RockGround { tiles, by_param, .. } = &mut self.ground;
			let Some(tile) = by_param.get(param_id).and_then(|tile_key| tiles.get_mut(tile_key)) else { continue };
			tile.pass(data.clone(), dirty_state);
		}
	}

	fn dirty_data(&mut self, dirtied: &[simple_api::DirtyDataArgs<'_, Heightmap>]) {
		for &simple_api::DirtyDataArgs { param_id, last_clean_tick, .. } in dirtied {
			let RockGround { tiles, by_param, dirtied } = &mut self.ground;
			let Some(&tile_key) = by_param.get(param_id) else { continue };
			let Some(tile) = tiles.get_mut(&tile_key) else { continue };
			tile.requested = None; // heights that are on their way can be from before this
			if let Some((_, dirty_state)) = &mut tile.heights { *dirty_state = (*dirty_state).min(DirtyState::Dirty { tick: last_clean_tick }); }
			dirtied.entry(tile_key).and_modify(|tick| *tick = last_clean_tick.min(*tick)).or_insert(last_clean_tick);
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
			tile.requested = Some(allowed_tick);
			if let Some((heights, dirty_state)) = data { tile.pass(heights, dirty_state); }
		}
	}

	fn heights(&self, tile_key: TileKey) -> Option<&(Arc<Heights>, DirtyState)> {
		self.tiles.get(&tile_key)?.heights.as_ref()
	}
}

fn cancel_ground(mut source: Single<&mut ScenerySource>, ids: Res<SceneryIds>, mut requester: Requester<Heightmap>) {
	let used: HashSet<TileKey> = source.read_rocks(&ids).map(|(_, tile_key)| tile_key).collect();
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
fn restart_stale_ground(mut source: Single<&mut ScenerySource>, ids: Res<SceneryIds>, mut requester: Requester<Heightmap>) {
	let ScenerySource { self_entity, ground, readers, .. } = &mut **source;
	for (id, allowed_tick) in readers.waiting() {
		let Some(SceneryNode::Rock { cell, index }) = ids.node(id) else { continue };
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
			.register_producer_gather::<SceneChildrenData, ScenerySource>()
			.register_ownership_fulfiller::<SceneNodeData, ScenerySource>()
			.register_component_as::<dyn RequesterAPI<Heightmap>, ScenerySource>()
			.register_dyn_param::<simple_api::FulfillerParams<SceneNodeData>, SceneryFulfillerParams>()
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
				pass_scenery.in_set(BileDataSystemSet::PassData),
			));
		let source = app.world_mut().spawn(Name::new("ScenerySource")).id();
		app.world_mut().entity_mut(source).insert(ScenerySource {
			self_entity: source,
			ground: RockGround::default(),
			given: HashSet::new(),
			listings: NodeListings::default(),
			children: NodeListings::default(),
			readers: NodeReaders::default(),
			changed: false,
		});
	}
}
