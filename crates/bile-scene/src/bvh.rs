use std::{collections::BinaryHeap, ops::Deref};

use bevy::prelude::*;
use bile_math::{BVH, NonZeroRegion, aabb_of_transformed_aabb};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{NodeBounds, SceneNode};

#[derive(Component, Debug)]
pub struct SceneBvh(BVH<Entity>);

impl Default for SceneBvh {
	fn default() -> Self {
		Self(BVH::new(Vec::new()))
	}
}

impl SceneBvh {
	pub fn bvh(&self) -> &BVH<Entity> {
		&self.0
	}

	pub fn is_empty(&self) -> bool {
		self.0.internals().1.is_empty()
	}

	pub fn root_bounds(&self) -> Option<(Vec3, Vec3)> {
		let (nodes, items) = self.0.internals();
		(!items.is_empty()).then(|| (nodes[0].min_corner, nodes[0].max_corner))
	}
}

impl Deref for SceneBvh {
	type Target = BVH<Entity>;
	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

/// Marks a `SceneNode` whose `NodeBounds` was automatically derived from its children.
#[derive(Component, Default, Debug)]
pub struct DerivedNodeBounds;

#[derive(Resource, Debug)]
pub struct RootSceneBvh {
	bvh: BVH<Entity>,
	roots: FxHashSet<Entity>,
	parents: FxHashMap<Entity, Option<Entity>>,
}

impl Default for RootSceneBvh {
	fn default() -> Self {
		Self {
			bvh: BVH::new(Vec::new()),
			roots: FxHashSet::default(),
			parents: FxHashMap::default(),
		}
	}
}

impl RootSceneBvh {
	pub fn bvh(&self) -> &BVH<Entity> {
		&self.bvh
	}

	pub fn is_empty(&self) -> bool {
		self.bvh.internals().1.is_empty()
	}

	pub fn root_bounds(&self) -> Option<(Vec3, Vec3)> {
		let (nodes, items) = self.bvh.internals();
		(!items.is_empty()).then(|| (nodes[0].min_corner, nodes[0].max_corner))
	}

	pub fn roots(&self) -> &FxHashSet<Entity> {
		&self.roots
	}
}

impl Deref for RootSceneBvh {
	type Target = BVH<Entity>;
	fn deref(&self) -> &Self::Target {
		&self.bvh
	}
}

fn scene_parent_of(
	entity: Entity,
	parents: &Query<&ChildOf, With<SceneNode>>,
	scene_nodes: &Query<(), With<SceneNode>>,
) -> Option<Entity> {
	let parent = parents.get(entity).ok()?.parent();
	scene_nodes.contains(parent).then_some(parent)
}

fn node_depth(
	mut entity: Entity,
	parents: &Query<&ChildOf, With<SceneNode>>,
	scene_nodes: &Query<(), With<SceneNode>>,
) -> usize {
	let mut depth = 0;
	while let Some(parent) = scene_parent_of(entity, parents, scene_nodes) {
		depth += 1;
		entity = parent;
	}
	depth
}

pub fn update_scene_bvhs(
	mut commands: Commands,
	mut root_bvh: ResMut<RootSceneBvh>,
	mut removed_scene: RemovedComponents<SceneNode>,
	mut removed_bounds: RemovedComponents<NodeBounds>,
	mut removed_parent: RemovedComponents<ChildOf>,
	scene_nodes: Query<(), With<SceneNode>>,
	parents: Query<&ChildOf, With<SceneNode>>,
	children_query: Query<&Children, With<SceneNode>>,
	mut bvhs: Query<&mut SceneBvh, With<SceneNode>>,
	mut bounds_set: ParamSet<(
		Query<(Entity, Option<&ChildOf>), (With<SceneNode>, Or<(Added<SceneNode>, Changed<Transform>, Changed<NodeBounds>, Changed<ChildOf>)>)>,
		Query<(&Transform, Option<&GlobalTransform>, Option<&ChildOf>, Option<&NodeBounds>), With<SceneNode>>,
		Query<(Option<&mut NodeBounds>, Has<DerivedNodeBounds>), With<SceneNode>>,
	)>,
) {
	let mut dirty_parents: FxHashSet<Entity> = FxHashSet::default();
	let mut root_dirty = false;

	let changed: Vec<_> = bounds_set.p0().iter().map(|(entity, parent)| (entity, parent.map(|p| p.parent()))).collect();
	for (entity, raw_parent) in changed {
		let new_parent = raw_parent.filter(|&p| scene_nodes.contains(p));
		let old_parent = root_bvh.parents.insert(entity, new_parent).flatten();
		if old_parent != new_parent {
			if let Some(old_parent) = old_parent {
				if scene_nodes.contains(old_parent) {
					dirty_parents.insert(old_parent);
				}
			} else {
				root_bvh.roots.remove(&entity);
				root_dirty = true;
			}
		}
		if let Some(parent) = new_parent {
			dirty_parents.insert(parent);
		} else {
			root_bvh.roots.insert(entity);
			root_dirty = true;
		}
	}

	for entity in removed_scene.read() {
		if let Some(old_parent) = root_bvh.parents.remove(&entity).flatten() {
			if scene_nodes.contains(old_parent) {
				dirty_parents.insert(old_parent);
			}
		} else if root_bvh.roots.remove(&entity) {
			root_dirty = true;
		}
	}

	for entity in removed_bounds.read() {
		if let Some(&parent) = root_bvh.parents.get(&entity) {
			if let Some(parent) = parent {
				if scene_nodes.contains(parent) {
					dirty_parents.insert(parent);
				}
			} else {
				root_dirty = true;
			}
		}
	}

	for entity in removed_parent.read() {
		if !scene_nodes.contains(entity) { continue; }
		let new_parent = scene_parent_of(entity, &parents, &scene_nodes);
		let old_parent = root_bvh.parents.insert(entity, new_parent).flatten();
		if old_parent != new_parent {
			if let Some(old_parent) = old_parent && scene_nodes.contains(old_parent) {
				dirty_parents.insert(old_parent);
			}
			if let Some(parent) = new_parent {
				dirty_parents.insert(parent);
			} else {
				root_bvh.roots.insert(entity);
				root_dirty = true;
			}
		}
	}

	if dirty_parents.is_empty() && !root_dirty {
		return;
	}

	let mut queue: BinaryHeap<(usize, Entity)> = BinaryHeap::new();
	let mut queued: FxHashSet<Entity> = FxHashSet::default();
	for parent in dirty_parents {
		if scene_nodes.contains(parent) && queued.insert(parent) {
			queue.push((node_depth(parent, &parents, &scene_nodes), parent));
		}
	}

	let mut computed_bounds: FxHashMap<Entity, Option<NonZeroRegion>> = FxHashMap::default();
	while let Some((_, node)) = queue.pop() {
		queued.remove(&node);

		let mut items = Vec::new();
		if let Ok(children) = children_query.get(node) {
			let child_query = bounds_set.p1();
			for child in children.iter() {
				if !scene_nodes.contains(child) { continue; }
				let Ok((child_tf, _, _, existing_bounds)) = child_query.get(child) else { continue };
				let region = computed_bounds
					.get(&child)
					.copied()
					.unwrap_or_else(|| existing_bounds.map(NodeBounds::region));
				let Some(region) = region else { continue };
				let (lo, hi) = region.to_aabb();
				items.push((child, aabb_of_transformed_aabb(child_tf, lo, hi)));
			}
		}

		let new_bvh = BVH::new(items);
		let (bvh_nodes, bvh_items) = new_bvh.internals();
		let root_aabb = (!bvh_items.is_empty()).then(|| (bvh_nodes[0].min_corner, bvh_nodes[0].max_corner));
		if let Ok(mut bvh) = bvhs.get_mut(node) {
			bvh.0 = new_bvh;
		}

		let mut bounds_changed = false;
		if let Ok((existing_bounds, has_derived)) = bounds_set.p2().get_mut(node) {
			match (root_aabb, existing_bounds, has_derived) {
				(Some((lo, hi)), Some(mut bounds), true) => {
					let enclosing = NonZeroRegion::from_aabb_enclosing(lo, hi);
					if bounds.region() != enclosing {
						bounds.set_region(enclosing);
						computed_bounds.insert(node, Some(enclosing));
						bounds_changed = true;
					}
				}
				(Some((lo, hi)), None, _) => {
					let enclosing = NonZeroRegion::from_aabb_enclosing(lo, hi);
					commands.entity(node).insert((NodeBounds::new(enclosing), DerivedNodeBounds));
					computed_bounds.insert(node, Some(enclosing));
					bounds_changed = true;
				}
				(None, Some(_), true) => {
					commands.entity(node).remove::<(NodeBounds, DerivedNodeBounds)>();
					computed_bounds.insert(node, None);
					bounds_changed = true;
				}
				_ => {}
			}
		}

		if bounds_changed {
			if let Some(parent) = scene_parent_of(node, &parents, &scene_nodes) {
				if queued.insert(parent) {
					queue.push((node_depth(parent, &parents, &scene_nodes), parent));
				}
			} else {
				root_dirty = true;
			}
		}
	}

	if root_dirty {
		let root_query = bounds_set.p1();
		let mut items = Vec::with_capacity(root_bvh.roots.len());
		for &entity in &root_bvh.roots {
			let Ok((tf, global_tf, parent, existing_bounds)) = root_query.get(entity) else { continue };
			let region = computed_bounds
				.get(&entity)
				.copied()
				.unwrap_or_else(|| existing_bounds.map(NodeBounds::region));
			let Some(region) = region else { continue };
			let world_tf = if parent.is_some() {
				global_tf.map_or(*tf, GlobalTransform::compute_transform)
			} else {
				*tf
			};
			let (lo, hi) = region.to_aabb();
			items.push((entity, aabb_of_transformed_aabb(&world_tf, lo, hi)));
		}
		root_bvh.bvh = BVH::new(items);
	}
}
