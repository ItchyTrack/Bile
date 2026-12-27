use std::{collections::HashMap, f32::consts::TAU};

use bevy::prelude::*;
use bile_data::IdMap;
use bile_math::NonZeroRegion;
use bile_scene::{SceneNodeAllocator, SceneNodeEntry, SceneNodeId};
use bile_tiles::TileKey;

use crate::{heightmap::Heights, terrain::TILE_SIZE};

pub(super) const CELL_SIZE: u32 = 512;
const CELL_HALF_HEIGHT: i32 = 512;
const ROOT_LEVEL: u8 = 16;
const ROCKS_PER_CELL: u8 = 12;
pub(super) const ROCK_RADII: [u32; 3] = [3, 6, 12];
const ROCK_MARGIN: f32 = 17.0; // Keeps the bounds of a rock horizontally inside of its cell, however it is rotated
const ISLAND_CHANCE: f32 = 0.4;
pub(super) const ISLAND_RADIUS: u32 = 48;
pub(super) const ISLAND_DEPTH: u32 = 40;
const ISLAND_MARGIN: f32 = 80.0;
const ISLAND_HEIGHTS: (f32, f32) = (220.0, 380.0);
const ROCKS_PER_ISLAND: u8 = 9;

/// The whole world is one unloaded cell. A cell is split into four smaller cells, and the smallest cells into rocks and floating
/// islands. The rocks on an island are the children of the island, or one unloaded node if they are not loaded.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum SceneryNode {
	Cell { level: u8, cell: UVec2 },
	Rock { cell: UVec2, index: u8 },
	Island { cell: UVec2 },
	IslandRocks { cell: UVec2 },
	IslandRock { cell: UVec2, index: u8 },
}

#[derive(Resource, Default)]
pub(super) struct SceneryIds {
	pub by_node: HashMap<SceneryNode, SceneNodeId>,
	by_id: IdMap<SceneNodeId, SceneryNode>,
}

impl SceneryIds {
	pub(super) fn id(&mut self, node: SceneryNode, allocator: &mut SceneNodeAllocator) -> SceneNodeId {
		if let Some(&id) = self.by_node.get(&node) { return id; }
		let id = allocator.alloc();
		self.by_node.insert(node, id);
		self.by_id.insert(id, node);
		id
	}

	pub(super) fn node(&self, id: SceneNodeId) -> Option<SceneryNode> {
		self.by_id.get(id).copied()
	}
}

impl SceneryNode {
	pub(super) const ROOT: Self = Self::Cell { level: ROOT_LEVEL, cell: UVec2::ZERO };

	pub(super) fn children(self) -> Vec<Self> {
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

	/// The node itself and its ancestors, including the unloaded nodes that it is split from.
	pub(super) fn with_ancestors(self) -> impl Iterator<Item = Self> {
		std::iter::successors(Some(self), |&node| match node {
			Self::Cell { level, cell } => (level < ROOT_LEVEL).then(|| Self::Cell { level: level + 1, cell: cell / 2 }),
			Self::Rock { cell, .. } | Self::Island { cell } => Some(Self::Cell { level: 0, cell }),
			Self::IslandRocks { cell } => Some(Self::Island { cell }),
			Self::IslandRock { cell, .. } => Some(Self::IslandRocks { cell }),
		})
	}

	/// `None` for the rocks on the terrain, use [`rock_entry`] for them because they need the heights.
	pub(super) fn entry(self, ids: &mut SceneryIds, allocator: &mut SceneNodeAllocator) -> Option<SceneNodeEntry> {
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

pub(super) fn rock_entry(cell: UVec2, index: u8, heights: &Heights) -> SceneNodeEntry {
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

/// The [`Heightmap`](crate::heightmap::Heightmap) tile that a rock stands on.
pub(super) fn rock_tile(cell: UVec2, index: u8) -> TileKey {
	let tile = (rock_position(cell, index) / TILE_SIZE as f32).floor().as_ivec2() * TILE_SIZE as i32;
	TileKey::new(NonZeroRegion::new(IVec3::new(tile.x, 0, tile.y), UVec3::splat(TILE_SIZE)).unwrap(), 0)
}

pub(super) fn rock_radius(index: u8) -> u32 {
	ROCK_RADII[index as usize % ROCK_RADII.len()]
}

fn rock_bounds(radius: u32) -> NonZeroRegion {
	NonZeroRegion::new(-IVec3::splat(radius as i32), UVec3::splat(radius * 2)).unwrap()
}

/// Includes the rocks on the island.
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

pub(super) fn hash(cell: UVec2, salt: u32) -> f32 {
	let mut hash = cell.x.wrapping_mul(0x9E3779B1) ^ cell.y.wrapping_mul(0x85EBCA77) ^ salt.wrapping_mul(0xC2B2AE3D);
	hash = (hash ^ (hash >> 15)).wrapping_mul(0x2C1B3C6D);
	hash = (hash ^ (hash >> 12)).wrapping_mul(0x297A2D39);
	(hash ^ (hash >> 15)) as f32 / u32::MAX as f32
}
