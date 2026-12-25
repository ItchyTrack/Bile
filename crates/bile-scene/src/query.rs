use bevy::{ecs::query::QueryFilter, ecs::system::SystemParam, prelude::*};
use bile_math::aabb_of_transformed_aabb;

use crate::{RootSceneBvh, SceneBvh, SceneNodeId};

pub fn invert_unit_transform(tf: &Transform) -> Option<Transform> {
	if !tf.scale.abs_diff_eq(Vec3::ONE, 1e-5) { return None; }
	let rotation = tf.rotation.inverse();
	Some(Transform {
		translation: -(rotation * tf.translation),
		rotation,
		scale: Vec3::ONE,
	})
}

pub fn effective_max_distance(max_distance: Option<f32>, best_distance: Option<f32>) -> Option<f32> {
	match (max_distance, best_distance) {
		(Some(max_distance), Some(best)) => Some(max_distance.min(best)),
		(Some(max_distance), None) => Some(max_distance),
		(None, Some(best)) => Some(best),
		(None, None) => None,
	}
}

#[derive(Debug, Clone, Copy)]
pub struct SceneRaycastHit {
	pub entity: Entity,
	pub world_transform: Transform,
	pub local_origin: Vec3,
	pub local_direction: Vec3,
	pub local_ray: Transform,
	pub bounds_distance: f32,
	pub max_distance: Option<f32>,
}

#[derive(SystemParam)]
pub struct SceneQuery<'w, 's, NodeFilter = ()>
where
	NodeFilter: QueryFilter + 'static,
{
	root_bvh: Res<'w, RootSceneBvh>,
	nodes: Query<'w, 's, (&'static Transform, Option<&'static ChildOf>, Option<&'static Children>, &'static SceneBvh), With<SceneNodeId>>,
	matching: Query<'w, 's, (), (With<SceneNodeId>, NodeFilter)>,
}

impl<'w, 's, NodeFilter> SceneQuery<'w, 's, NodeFilter>
where
	NodeFilter: QueryFilter + 'static,
{
	/// Composes `entity`'s world transform along its `SceneNodeId` ancestor chain.
	pub fn world_transform(&self, entity: Entity) -> Option<Transform> {
		let (tf, mut parent, _, _) = self.nodes.get(entity).ok()?;
		let mut world_tf = *tf;
		while let Some(child_of) = parent {
			let Ok((ancestor_tf, next_parent, _, _)) = self.nodes.get(child_of.parent()) else { break };
			world_tf = *ancestor_tf * world_tf;
			parent = next_parent;
		}
		Some(world_tf)
	}

	/// Walks `entity` and its `ChildOf` ancestors, returning the first matching
	/// entity along with `entity`'s transform relative to that ancestor.
	pub fn find_ancestor(&self, entity: Entity, mut matches: impl FnMut(Entity) -> bool) -> Option<(Entity, Transform)> {
		if matches(entity) {
			return Some((entity, Transform::IDENTITY));
		}
		let (tf, mut parent, _, _) = self.nodes.get(entity).ok()?;
		let mut rel_tf = *tf;
		while let Some(child_of) = parent {
			let ancestor = child_of.parent();
			if matches(ancestor) {
				return Some((ancestor, rel_tf));
			}
			let Ok((ancestor_tf, next_parent, _, _)) = self.nodes.get(ancestor) else { break };
			rel_tf = *ancestor_tf * rel_tf;
			parent = next_parent;
		}
		None
	}

	/// Visits `entity` and all descendant scene nodes matching `NodeFilter`,
	/// passing each node's entity and world transform composed from `root_tf`.
	pub fn walk_subtree(&self, root: Entity, root_tf: Transform, mut visit: impl FnMut(Entity, Transform)) {
		if self.nodes.get(root).is_ok() {
			self.visit_subtree(root, root_tf, &mut visit);
		}
	}

	fn visit_subtree(&self, entity: Entity, world_tf: Transform, visit: &mut impl FnMut(Entity, Transform)) {
		let Ok((_, _, children, _)) = self.nodes.get(entity) else { return };
		if self.matching.contains(entity) {
			visit(entity, world_tf);
		}
		let Some(children) = children else { return };
		for child in children.iter() {
			let Ok((child_tf, _, _, _)) = self.nodes.get(child) else { continue };
			self.visit_subtree(child, world_tf * *child_tf, visit);
		}
	}

	/// Traverses `RootSceneBvh` and nested `SceneBvh` trees for a world-space ray.
	/// Returning `Some(hit_distance)` from `visit` tightens the active max distance
	/// so farther scene nodes and branches prune immediately.
	pub fn raycast(
		&self,
		origin: Vec3,
		direction: Vec3,
		max_distance: Option<f32>,
		mut visit: impl FnMut(SceneRaycastHit) -> Option<f32>,
	) -> Option<f32> {
		let direction = direction.normalize_or_zero();
		if direction == Vec3::ZERO || self.root_bvh.is_empty() { return None; }

		let ray = Transform {
			translation: origin,
			rotation: Quat::from_rotation_arc(Vec3::Z, direction),
			scale: Vec3::ONE,
		};
		let mut best_distance: Option<f32> = None;

		for (root_entity, bounds_distance) in self.root_bvh.raycast(&ray, max_distance) {
			if best_distance.is_some_and(|best| bounds_distance > best) { break; }
			let Ok((root_tf, _, _, _)) = self.nodes.get(root_entity) else { continue };
			self.raycast_node(
				root_entity,
				root_tf,
				*root_tf,
				origin,
				direction,
				max_distance,
				bounds_distance,
				&mut best_distance,
				&mut visit,
			);
		}

		best_distance
	}

	#[allow(clippy::too_many_arguments)]
	fn raycast_node(
		&self,
		entity: Entity,
		local_tf: &Transform,
		world_tf: Transform,
		parent_origin: Vec3,
		parent_direction: Vec3,
		max_distance: Option<f32>,
		bounds_distance: f32,
		best_distance: &mut Option<f32>,
		visit: &mut impl FnMut(SceneRaycastHit) -> Option<f32>,
	) {
		if !local_tf.scale.abs_diff_eq(Vec3::ONE, 1e-5) { return; }
		let Ok((_, _, _, scene_bvh)) = self.nodes.get(entity) else { return };

		let inverse_rotation = local_tf.rotation.inverse();
		let local_origin = inverse_rotation * (parent_origin - local_tf.translation);
		let local_direction = inverse_rotation * parent_direction;
		let local_ray = Transform {
			translation: local_origin,
			rotation: Quat::from_rotation_arc(Vec3::Z, local_direction),
			scale: Vec3::ONE,
		};

		if self.matching.contains(entity) {
			let limit = effective_max_distance(max_distance, *best_distance);
			if let Some(hit_distance) = visit(SceneRaycastHit {
				entity,
				world_transform: world_tf,
				local_origin,
				local_direction,
				local_ray,
				bounds_distance,
				max_distance: limit,
			}) && max_distance.is_none_or(|m| hit_distance <= m)
				&& best_distance.is_none_or(|best| hit_distance < best)
			{
				*best_distance = Some(hit_distance);
			}
		}

		if scene_bvh.is_empty() { return; }
		for (child, child_bounds_distance) in scene_bvh.raycast(&local_ray, effective_max_distance(max_distance, *best_distance)) {
			if best_distance.is_some_and(|best| child_bounds_distance > best) { break; }
			let Ok((child_tf, _, _, _)) = self.nodes.get(child) else { continue };
			self.raycast_node(
				child,
				child_tf,
				world_tf * *child_tf,
				local_origin,
				local_direction,
				max_distance,
				child_bounds_distance,
				best_distance,
				visit,
			);
		}
	}

	/// Visits every matching scene node whose bounds overlap the oriented box
	/// `(box_transform, local_bounds)`, transforming the box directly into each
	/// node's local frame so rotated subtrees do not accumulate AABB bloat.
	pub fn overlap_box(&self, box_transform: &Transform, local_bounds: (Vec3, Vec3), mut visit: impl FnMut(Entity, Transform)) {
		if self.root_bvh.is_empty() { return; }
		let world_aabb = aabb_of_transformed_aabb(box_transform, local_bounds.0, local_bounds.1);
		for root_entity in self.root_bvh.collisions(&world_aabb) {
			let Ok((root_tf, _, _, _)) = self.nodes.get(root_entity) else { continue };
			self.visit_overlap_node(root_entity, *root_tf, box_transform, local_bounds, &mut visit);
		}
	}

	/// Visits every matching scene node whose bounds overlap a world-space AABB.
	pub fn overlap_aabb(&self, world_aabb: &(Vec3, Vec3), visit: impl FnMut(Entity, Transform)) {
		self.overlap_box(&Transform::IDENTITY, *world_aabb, visit);
	}

	fn visit_overlap_node(
		&self,
		entity: Entity,
		node_world_tf: Transform,
		box_transform: &Transform,
		local_bounds: (Vec3, Vec3),
		visit: &mut impl FnMut(Entity, Transform),
	) {
		let Some(inv_node_world_tf) = invert_unit_transform(&node_world_tf) else { return };
		let Ok((_, _, _, scene_bvh)) = self.nodes.get(entity) else { return };
		if self.matching.contains(entity) {
			visit(entity, node_world_tf);
		}
		if scene_bvh.is_empty() { return; }

		let box_in_node = inv_node_world_tf * *box_transform;
		let local_aabb = aabb_of_transformed_aabb(&box_in_node, local_bounds.0, local_bounds.1);
		for child in scene_bvh.collisions(&local_aabb) {
			let Ok((child_tf, _, _, _)) = self.nodes.get(child) else { continue };
			self.visit_overlap_node(child, node_world_tf * *child_tf, box_transform, local_bounds, visit);
		}
	}
}
