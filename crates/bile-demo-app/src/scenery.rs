use std::{collections::HashSet, f32::consts::TAU};

use bevy::prelude::*;
use bile_data::{
	BileDataSchedule, BileDataSystemSet, DirtyState, ParamId,
	simple::{
		api::{self as simple_api, SimpleFulfillerAPI},
		ownership::{
			api::{GainOwnershipArgs, SimpleOwnershipFulfillerAPI},
			storage::BileRegisterOwnershipFulfiller,
		},
	},
	streaming::{
		api::{self as streaming_api, StreamId},
		gather::{self, BileRegisterGather, ProducingNodeAPI},
	},
};
use bile_math::NonZeroRegion;
use bile_scene::{
	NodeBounds, SceneLoader, SceneLoaderPlugin, SceneNode, SceneNodeData, SceneNodeEntry, SceneNodeId, SceneNodesData, UnloadedNode, UnloadedSizeLimit,
};
use smallvec::SmallVec;

use crate::{heightmap::HeightField, lod_camera::{LodCamera, LodCameraSettings, region_transform}};

const CELL_SIZE: u32 = 512;
const CELL_HALF_HEIGHT: i32 = 256;
const ROOT_LEVEL: u8 = 16;
const ROCKS_PER_CELL: u8 = 12;
const ROCK_RADII: [u32; 3] = [3, 6, 12];

/// The world is a cell that is split into four smaller ones, until the smallest which have the rocks.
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

	fn entry(self, field: &HeightField) -> SceneNodeEntry {
		match self {
			Self::Cell { level, cell } => {
				let size = CELL_SIZE << level;
				SceneNodeEntry {
					transform: Transform::from_translation(cell_min(level, cell)),
					bounds: NonZeroRegion::new(IVec3::new(0, -CELL_HALF_HEIGHT, 0), UVec3::new(size, CELL_HALF_HEIGHT as u32 * 2, size)).unwrap(),
					unloaded: true,
					keep_children: level == 0,
				}
			}
			Self::Rock { cell, index } => {
				let random = |salt| hash(cell, index as u32 * 3 + salt);
				let position = Vec2::new(random(0), random(1)) * CELL_SIZE as f32;
				let radius = rock_radius(index) as i32;
				let height = field.height(cell_min(0, cell).xz() + position);
				SceneNodeEntry {
					transform: Transform::from_xyz(position.x, height, position.y).with_rotation(Quat::from_rotation_y(random(2) * TAU)),
					bounds: NonZeroRegion::from_min_end(IVec3::splat(-radius), IVec3::splat(radius)).unwrap(),
					unloaded: false,
					keep_children: false,
				}
			}
		}
	}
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
	pending_expansions: Vec<(StreamId, ParamId, SceneNodeId)>,
	pending_nodes: Vec<(ParamId, SceneryNode)>,
}

impl ProducingNodeAPI<SceneNodesData> for ScenerySource {
	fn request(&mut self, requests: &[streaming_api::RequestArgs<SceneNodesData>]) {
		self.pending_expansions.extend(requests.iter().map(|request| (request.stream_id, request.param_id, request.params.node_id)));
	}

	fn cancel(&mut self, cancels: &[streaming_api::CancelArgs]) {
		self.pending_expansions.retain(|(_, param_id, _)| !cancels.iter().any(|cancel| cancel.param_id == *param_id && cancel.latest == DirtyState::UpToDate));
	}
}

impl SimpleFulfillerAPI<SceneNodeData> for ScenerySource {
	fn cost(&self, requests: &[simple_api::CostArgs<'_, SceneNodeData>]) -> SmallVec<[Option<f32>; 4]> {
		requests.iter()
			.map(|request| (SceneryNode::from_id(*request.params).is_some() && !self.given.contains(request.params)).then_some(1.0))
			.collect()
	}

	fn request(&mut self, requests: &mut Vec<simple_api::RequestArgs<SceneNodeData>>) {
		self.pending_nodes.extend(requests.drain(..).filter_map(|request| Some((request.param_id, SceneryNode::from_id(request.params)?))));
	}

	fn cancel(&mut self, cancels: &[simple_api::CancelArgs]) {
		self.pending_nodes.retain(|(param_id, _)| !cancels.iter().any(|cancel| cancel.param_id == *param_id && cancel.latest == DirtyState::UpToDate));
	}
}

impl SimpleOwnershipFulfillerAPI<SceneNodeData> for ScenerySource {
	fn lose_ownership(&mut self, params: &[&SceneNodeId]) {
		self.given.extend(params.iter().copied());
	}

	fn gain_ownership(&mut self, gains: &mut Vec<GainOwnershipArgs<SceneNodeData>>) {
		for gain in gains.drain(..) { self.given.remove(&gain.params); }
	}
}

fn pass_scenery(
	source: Single<(Entity, &mut ScenerySource)>,
	field: Res<HeightField>,
	mut expansions: gather::DataPasser<SceneNodesData>,
	mut nodes: simple_api::DataPasser<SceneNodeData>,
) {
	let (entity, mut source) = source.into_inner();
	let pending_expansions = std::mem::take(&mut source.pending_expansions);
	if !pending_expansions.is_empty() {
		let mut pushes: Vec<_> = pending_expansions.iter()
			.flat_map(|&(stream_id, _, id)| {
				let contents = SceneryNode::from_id(id).map(SceneryNode::contents).unwrap_or_default();
				contents.into_iter().map(move |node| streaming_api::StoragePushArgs { stream_id, dirty_state: DirtyState::UpToDate, data: node.id() })
			})
			.filter(|push| !source.given.contains(&push.data))
			.collect();
		expansions.push(entity, &mut pushes);
		let finishes: Vec<StreamId> = pending_expansions.iter().map(|&(stream_id, ..)| stream_id).collect();
		expansions.finish(entity, &finishes);
	}
	if !source.pending_nodes.is_empty() {
		let mut passes = source.pending_nodes.drain(..)
			.map(|(param_id, node)| simple_api::StoragePassDataArgs { param_id, dirty_state: DirtyState::UpToDate, data: Some(node.entry(&field)) })
			.collect();
		nodes.pass_data(entity, &mut passes);
	}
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
	commands.spawn(SceneLoader { root: SceneryNode::ROOT.id(), limits: Vec::new() });
}

fn follow_camera(settings: Res<LodCameraSettings>, camera: Single<&GlobalTransform, With<LodCamera>>, mut loader: Single<&mut SceneLoader>) {
	if settings.frozen { return; }
	let center = (camera.translation() / CELL_SIZE as f32).round().as_ivec3() * CELL_SIZE as i32;
	let limit = |radius: u32, max_size| UnloadedSizeLimit {
		region: NonZeroRegion::new(center - radius as i32, UVec3::splat(radius * 2)).unwrap(),
		max_size,
	};
	let limits = vec![limit(CELL_SIZE * 2, 0), limit(CELL_SIZE * 8, CELL_SIZE * 2)];
	if loader.limits != limits { loader.limits = limits; }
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
		app.add_plugins(SceneLoaderPlugin)
			.register_producer_gather::<SceneNodesData, ScenerySource>()
			.register_ownership_fulfiller::<SceneNodeData, ScenerySource>()
			.register_required_components::<SceneNode, Visibility>()
			.add_systems(Startup, setup_scenery)
			.add_systems(Update, (follow_camera, add_rock_meshes, draw_unloaded_nodes))
			.add_systems(BileDataSchedule, pass_scenery.in_set(BileDataSystemSet::PassData));
		app.world_mut().spawn((Name::new("ScenerySource"), ScenerySource::default()));
	}
}
