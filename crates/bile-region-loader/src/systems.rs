use bevy::{ecs::component::ComponentId, prelude::*};
use bile_math::NonZeroRegion;
use bile_scene::NodeBounds;
use bile_tiles::{TileClassReady, TileInstances, TileKey};
use smallvec::SmallVec;

use crate::{RegionLoader, RegionLoaderComponent, RegionUpdated};

fn apply_marker_updates<M: Component + Default>(commands: &mut Commands, loader: &mut RegionLoader) {
	for (entity, loaded) in loader.drain_marker_updates() {
		let mut entity_commands = commands.entity(entity);
		if loaded {
			entity_commands.try_insert(M::default());
		} else {
			entity_commands.try_remove::<M>();
		}
	}
}

pub(crate) fn receive_ready_classes<M: Component + Default>(
	mut commands: Commands,
	mut ready_classes: MessageReader<TileClassReady>,
	mut loaders: Query<(&mut RegionLoaderComponent<M>, &mut TileInstances)>,
) {
	let mut by_loader: SmallVec<[(Entity, TileKey, ComponentId, Entity); 16]> = ready_classes.read()
		.map(|ready| (ready.entity, ready.tile_key, ready.class, ready.tile_entity))
		.collect();
	if by_loader.is_empty() {
		return;
	}
	by_loader.sort_by_key(|item| item.0);
	let mut batch = SmallVec::<[(TileKey, ComponentId, Entity); 16]>::new();
	for group in by_loader.chunk_by(|a, b| a.0 == b.0) {
		let entity = group[0].0;
		let Ok((mut loader, mut tile_instances)) = loaders.get_mut(entity) else { continue };
		batch.clear();
		batch.extend(group.iter().map(|&(_, tile_key, class, tile_entity)| (tile_key, class, tile_entity)));
		loader.tile_classes_ready(&mut tile_instances, &batch);
		apply_marker_updates::<M>(&mut commands, &mut loader);
	}
}

pub(crate) fn publish_bounds_updates(
	nodes: Query<(Entity, &NodeBounds), Changed<NodeBounds>>,
	mut updates: MessageWriter<RegionUpdated>,
) {
	for (entity, bounds) in &nodes {
		updates.write(RegionUpdated { entity, region: bounds.region() });
	}
}

pub(crate) fn receive_region_updates<M: Component + Default>(
	mut commands: Commands,
	mut region_updates: MessageReader<RegionUpdated>,
	mut loaders: Query<(&mut RegionLoaderComponent<M>, &mut TileInstances, &NodeBounds)>,
) {
	let mut by_loader: SmallVec<[(Entity, NonZeroRegion); 8]> = region_updates.read()
		.map(|update| (update.entity, update.region))
		.collect();
	if by_loader.is_empty() {
		return;
	}
	by_loader.sort_by_key(|item| item.0);
	let mut regions = SmallVec::<[NonZeroRegion; 8]>::new();
	for group in by_loader.chunk_by(|a, b| a.0 == b.0) {
		let entity = group[0].0;
		let Ok((mut loader, mut tile_instances, node_bounds)) = loaders.get_mut(entity) else { continue };
		regions.clear();
		regions.extend(group.iter().map(|&(_, region)| region));
		loader.regions_updated(&mut tile_instances, node_bounds, &regions);
		apply_marker_updates::<M>(&mut commands, &mut loader);
	}
}

pub(crate) fn update_requests<M: Component + Default>(
	mut commands: Commands,
	mut loaders: Query<(&mut RegionLoaderComponent<M>, &mut TileInstances, &NodeBounds)>,
) {
	for (mut loader, mut tile_instances, node_bounds) in &mut loaders {
		if !loader.has_pending_regions() { continue; }
		loader.update(&mut tile_instances, node_bounds);
		apply_marker_updates::<M>(&mut commands, &mut loader);
	}
}

pub(crate) fn release_removed_loader<M: Component + Default>(
	remove: On<Remove<RegionLoaderComponent<M>>>,
	mut commands: Commands,
	mut loaders: Query<(&mut RegionLoaderComponent<M>, &mut TileInstances)>,
) {
	let Ok((mut loader, mut tile_instances)) = loaders.get_mut(remove.entity) else { return };
	loader.clear(&mut tile_instances);
	apply_marker_updates::<M>(&mut commands, &mut loader);
}
