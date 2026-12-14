use bevy::prelude::*;
use bile_scene::NodeBounds;
use bile_tiles::{TileClassReady, TileInstances};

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
	for ready in ready_classes.read() {
		let Ok((mut loader, mut tile_instances)) = loaders.get_mut(ready.entity) else { continue };
		loader.tile_class_ready(&mut tile_instances, ready.tile_key, ready.class, ready.tile_entity);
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
	for update in region_updates.read() {
		let Ok((mut loader, mut tile_instances, node_bounds)) = loaders.get_mut(update.entity) else { continue };
		loader.region_updated(&mut tile_instances, node_bounds, update.region);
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
