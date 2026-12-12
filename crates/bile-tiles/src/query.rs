use bevy::{ecs::query::QueryFilter, ecs::system::SystemParam, prelude::*};
use bile_math::aabb_of_transformed_aabb;
use bile_scene::{SceneQuery, effective_max_distance, invert_unit_transform};

use crate::{TileBvh, TileKey};

#[derive(Debug, Clone, Copy)]
pub struct TileRaycastHit {
	pub node: Entity,
	pub node_world_transform: Transform,
	pub tile: Entity,
	pub tile_key: TileKey,
	pub tile_origin: IVec3,
	pub tile_ray: Transform,
	pub bounds_distance: f32,
	pub max_distance: Option<f32>,
}

#[derive(SystemParam)]
pub struct TileSceneQuery<'w, 's, TileFilter, NodeFilter = ()>
where
	TileFilter: QueryFilter + 'static,
	NodeFilter: QueryFilter + 'static,
{
	scene: SceneQuery<'w, 's, NodeFilter>,
	tile_bvhs: Query<'w, 's, &'static TileBvh<TileFilter>>,
	tiles: Query<'w, 's, &'static TileKey, (With<TileKey>, TileFilter)>,
}

impl<'w, 's, TileFilter, NodeFilter> TileSceneQuery<'w, 's, TileFilter, NodeFilter>
where
	TileFilter: QueryFilter + 'static,
	NodeFilter: QueryFilter + 'static,
{
	pub fn scene(&self) -> &SceneQuery<'w, 's, NodeFilter> {
		&self.scene
	}

	pub fn root_bounds(&self, node: Entity) -> Option<(Vec3, Vec3)> {
		self.tile_bvhs.get(node).ok()?.root_bounds()
	}

	/// Raycasts the `SceneNode` hierarchy and every matching `TileBvh<TileFilter>`
	/// on visited nodes (both leaf and non-leaf). Returning `Some(hit_distance)`
	/// from `visit` tightens pruning across both `TileBvh` and `SceneBvh`/`RootSceneBvh`.
	pub fn raycast(
		&self,
		origin: Vec3,
		direction: Vec3,
		max_distance: Option<f32>,
		mut visit: impl FnMut(TileRaycastHit) -> Option<f32>,
	) -> Option<f32> {
		self.scene.raycast(origin, direction, max_distance, |node_hit| {
			let Ok(tile_bvh) = self.tile_bvhs.get(node_hit.entity) else { return None };
			if tile_bvh.is_empty() { return None; }

			let mut local_best: Option<f32> = None;
			for (tile_entity, tile_bounds_distance) in tile_bvh.raycast(&node_hit.local_ray, node_hit.max_distance) {
				let limit = effective_max_distance(node_hit.max_distance, local_best);
				if limit.is_some_and(|max| tile_bounds_distance > max) { break; }
				let Ok(&tile_key) = self.tiles.get(tile_entity) else { continue };
				let tile_origin = tile_key.region.min();
				let tile_ray = Transform {
					translation: node_hit.local_origin - tile_origin.as_vec3(),
					rotation: node_hit.local_ray.rotation,
					scale: Vec3::ONE,
				};
				if let Some(hit_distance) = visit(TileRaycastHit {
					node: node_hit.entity,
					node_world_transform: node_hit.world_transform,
					tile: tile_entity,
					tile_key,
					tile_origin,
					tile_ray,
					bounds_distance: tile_bounds_distance,
					max_distance: limit,
				}) && limit.is_none_or(|max| hit_distance <= max)
					&& local_best.is_none_or(|best| hit_distance < best)
				{
					local_best = Some(hit_distance);
				}
			}

			local_best
		})
	}

	/// Yields every overlapping `(tile_a, key_a, tile_b, key_b)` pair between
	/// `node_a` and `node_b` using their `TileBvh<TileFilter>` indices.
	pub fn for_each_overlapping_tile_pair(
		&self,
		node_a: Entity,
		world_tf_a: &Transform,
		node_b: Entity,
		world_tf_b: &Transform,
		mut visit: impl FnMut(Entity, TileKey, Entity, TileKey),
	) {
		let Ok(bvh_a) = self.tile_bvhs.get(node_a) else { return };
		let Ok(bvh_b) = self.tile_bvhs.get(node_b) else { return };
		let Some((lo_b, hi_b)) = bvh_b.root_bounds() else { return };
		let Some(tf_a_inv) = invert_unit_transform(world_tf_a) else { return };
		let Some(tf_b_inv) = invert_unit_transform(world_tf_b) else { return };

		let b_in_a = tf_a_inv * *world_tf_b;
		let bounds_b_in_a = aabb_of_transformed_aabb(&b_in_a, lo_b, hi_b);
		let a_in_b = tf_b_inv * *world_tf_a;

		for tile_a in bvh_a.collisions(&bounds_b_in_a) {
			let Ok(&key_a) = self.tiles.get(tile_a) else { continue };
			let (tlo_a, thi_a) = key_a.region.to_aabb();
			let tile_a_in_b = aabb_of_transformed_aabb(&a_in_b, tlo_a, thi_a);
			for tile_b in bvh_b.collisions(&tile_a_in_b) {
				let Ok(&key_b) = self.tiles.get(tile_b) else { continue };
				visit(tile_a, key_a, tile_b, key_b);
			}
		}
	}
}
