use std::{marker::PhantomData, ops::Deref};

use bevy::{ecs::query::QueryFilter, prelude::*};
use bile_components::ComponentResolved;
use bile_math::BVH;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{DesiredComponents, TileInstances, TileKey};

#[derive(Component)]
pub struct TileBvh<F: QueryFilter + 'static> {
	bvh: BVH<Entity>,
	_marker: PhantomData<fn() -> F>,
}

impl<F: QueryFilter + 'static> Default for TileBvh<F> {
	fn default() -> Self {
		Self { bvh: BVH::new(Vec::new()), _marker: PhantomData }
	}
}

impl<F: QueryFilter + 'static> TileBvh<F> {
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
}

impl<F: QueryFilter + 'static> Deref for TileBvh<F> {
	type Target = BVH<Entity>;
	fn deref(&self) -> &Self::Target {
		&self.bvh
	}
}

#[derive(Component)]
pub(crate) struct InTileBvh<F: QueryFilter + 'static> {
	parent: Entity,
	_marker: PhantomData<fn() -> F>,
}

impl<F: QueryFilter + 'static> InTileBvh<F> {
	fn new(parent: Entity) -> Self {
		Self { parent, _marker: PhantomData }
	}
}

pub(crate) fn update_tile_bvhs<F: QueryFilter + 'static>(
	mut commands: Commands,
	mut bvh_parents: Local<FxHashMap<Entity, Entity>>,
	mut resolved: MessageReader<ComponentResolved>,
	mut removed_in_bvh: RemovedComponents<InTileBvh<F>>,
	newly_matching: Query<(Entity, &ChildOf), (With<TileKey>, F, Without<InTileBvh<F>>)>,
	moved_matching: Query<(Entity, &ChildOf, &InTileBvh<F>), (With<TileKey>, F, Or<(Changed<TileKey>, Changed<ChildOf>)>)>,
	changed_desired: Query<(Entity, &InTileBvh<F>), Changed<DesiredComponents>>,
	in_bvh_query: Query<&InTileBvh<F>>,
	matching_tiles: Query<&TileKey, (With<TileKey>, F)>,
	tile_instances: Query<&Children, With<TileInstances>>,
	mut tile_bvhs: Query<&mut TileBvh<F>>,
) {
	let mut dirty_parents: FxHashSet<Entity> = FxHashSet::default();

	for (entity, child_of) in &newly_matching {
		let parent = child_of.parent();
		if !tile_instances.contains(parent) { continue; }
		commands.entity(entity).insert(InTileBvh::<F>::new(parent));
		bvh_parents.insert(entity, parent);
		dirty_parents.insert(parent);
	}

	for (entity, child_of, in_bvh) in &moved_matching {
		let new_parent = child_of.parent();
		if in_bvh.parent != new_parent {
			dirty_parents.insert(in_bvh.parent);
			if tile_instances.contains(new_parent) {
				commands.entity(entity).insert(InTileBvh::<F>::new(new_parent));
				bvh_parents.insert(entity, new_parent);
				dirty_parents.insert(new_parent);
			} else {
				commands.entity(entity).try_remove::<InTileBvh<F>>();
				bvh_parents.remove(&entity);
			}
		} else {
			dirty_parents.insert(new_parent);
		}
	}

	for (entity, in_bvh) in &changed_desired {
		if !matching_tiles.contains(entity) {
			commands.entity(entity).try_remove::<InTileBvh<F>>();
			bvh_parents.remove(&entity);
			dirty_parents.insert(in_bvh.parent);
		}
	}

	for event in resolved.read() {
		if let Ok(in_bvh) = in_bvh_query.get(event.entity)
			&& !matching_tiles.contains(event.entity)
		{
			commands.entity(event.entity).try_remove::<InTileBvh<F>>();
			bvh_parents.remove(&event.entity);
			dirty_parents.insert(in_bvh.parent);
		}
	}

	for entity in removed_in_bvh.read() {
		if let Some(old_parent) = bvh_parents.remove(&entity) {
			dirty_parents.insert(old_parent);
		}
	}

	for parent in dirty_parents {
		let Ok(children) = tile_instances.get(parent) else { continue };
		let mut items = Vec::new();
		for child in children.iter() {
			let Ok(tile_key) = matching_tiles.get(child) else { continue };
			items.push((child, (tile_key.region.min().as_vec3(), tile_key.region.end().as_vec3())));
		}
		if items.is_empty() {
			commands.entity(parent).try_remove::<TileBvh<F>>();
		} else {
			let bvh = BVH::new(items);
			if let Ok(mut tile_bvh) = tile_bvhs.get_mut(parent) {
				tile_bvh.bvh = bvh;
			} else {
				commands.entity(parent).insert(TileBvh::<F> { bvh, _marker: PhantomData });
			}
		}
	}
}
