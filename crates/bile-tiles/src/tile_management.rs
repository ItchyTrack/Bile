use bevy::prelude::*;
use bevy::ecs::component::ComponentId;
use bile_components::WantCommands;
use bile_math::NonZeroRegion;
use rustc_hash::FxHashMap;

use crate::{DesiredComponents, TileClassReady, TileKey, TileKeyMap};

#[derive(Component, Default, Debug)]
pub struct TileInstances {
	tile_class_additions: FxHashMap<TileKey, FxHashMap<ComponentId, i32>>,
	added_classes: Vec<(TileKey, ComponentId)>,
	key_to_entity: TileKeyMap<Entity>,
}

impl TileInstances {
	pub fn add_class(&mut self, tile_key: TileKey, class: ComponentId) {
		self.added_classes.push((tile_key, class));
		let Some(classes) = self.tile_class_additions.get_mut(&tile_key) else {
			self.tile_class_additions.insert(tile_key, { let mut out = FxHashMap::default(); out.insert(class, 1); out });
			return;
		};

		let Some(counter) = classes.get_mut(&class) else {
			classes.insert(class, 1);
			return;
		};

		if *counter != -1 {
			*counter += 1;
		} else if classes.len() == 1 {
			self.tile_class_additions.remove(&tile_key);
		} else {
			classes.remove(&class);
		}
	}

	pub fn remove_class(&mut self, tile_key: TileKey, class: ComponentId) {
		let Some(classes) = self.tile_class_additions.get_mut(&tile_key) else {
			self.tile_class_additions.insert(tile_key, { let mut out = FxHashMap::default(); out.insert(class, -1); out });
			return;
		};

		let Some(counter) = classes.get_mut(&class) else {
			classes.insert(class, -1);
			return;
		};

		if *counter != 1 {
			*counter -= 1;
		} else if classes.len() == 1 {
			self.tile_class_additions.remove(&tile_key);
		} else {
			classes.remove(&class);
		}
	}
	pub fn get(&self, tile_key: TileKey) -> Option<Entity> {
		self.key_to_entity.get(tile_key).copied()
	}
	pub fn for_each_overlapping(&self, region: NonZeroRegion, f: impl FnMut(TileKey)) {
		self.key_to_entity.for_each_overlapping(region, f)
	}
	pub fn keys_covering_point(&self, point: IVec3) -> Vec<TileKey> {
		self.key_to_entity.keys_covering_point(point)
	}
}

pub fn modify_tile_classes(
	mut commands: Commands,
	mut tile_instances: Query<(Entity, &mut TileInstances), Without<DesiredComponents>>,
	mut desired_components: Query<&mut DesiredComponents, Without<TileInstances>>,
	mut ready_messages: MessageWriter<TileClassReady>,
	mut added_classes: Local<Vec<ComponentId>>,
	mut removed_classes: Local<Vec<ComponentId>>,
	mut key_removals: Local<Vec<TileKey>>,
	mut key_insertions: Local<Vec<(TileKey, Entity)>>,
) {
	for (instances_entity, mut tile_instance) in &mut tile_instances {
		if tile_instance.tile_class_additions.is_empty() && tile_instance.added_classes.is_empty() {
			continue;
		}
		let tile_instance = &mut *tile_instance;
		key_removals.clear();
		key_insertions.clear();
		for (tile_key, class_additions) in std::mem::take(&mut tile_instance.tile_class_additions) {
			if let Some(entity) = tile_instance.get(tile_key) {
				let Ok(mut desired_component) = desired_components.get_mut(entity) else {
					bevy::log::error!("desired_component was not found for entity {}", entity);
					continue;
				};
				added_classes.clear();
				removed_classes.clear();
				for (class, delta) in class_additions {
					if desired_component.update_class(class, delta) {
						if delta > 0 {
							added_classes.push(class);
						} else {
							removed_classes.push(class);
						}
					}
				}
				if added_classes.is_empty() && removed_classes.is_empty() {
					continue;
				}
				let mut entity_commands = commands.entity(entity);
				if desired_component.get_classes().is_empty() {
					entity_commands.despawn();
					key_removals.push(tile_key);
					continue;
				}
				for class in added_classes.iter().copied() {
					unsafe { entity_commands.insert_by_id(class, ()); }
				}
				for class in removed_classes.iter().copied() {
					for component_id in desired_component.remove_class_components(class) {
						entity_commands.unwant_by_id(component_id);
					}
					entity_commands.remove_by_id(class);
				}
			} else {
				let mut desired_component = DesiredComponents::default();
				for (class, delta) in class_additions {
					desired_component.update_class(class, delta);
				}
				if desired_component.get_classes().is_empty() { continue };

				let mut entity_commands = commands.spawn((tile_key, ChildOf(instances_entity)));
				for component_id in desired_component.get_classes().keys() {
					unsafe { entity_commands.insert_by_id(*component_id, ()); }
				}
				entity_commands.insert(desired_component);
				key_insertions.push((tile_key, entity_commands.id()));
			}
		}
		if !key_removals.is_empty() {
			tile_instance.key_to_entity.remove_batch(key_removals.drain(..));
		}
		if !key_insertions.is_empty() {
			tile_instance.key_to_entity.insert_batch(key_insertions.drain(..));
		}

		for (tile_key, class) in std::mem::take(&mut tile_instance.added_classes) {
			let Some(entity) = tile_instance.get(tile_key) else { continue };
			let Ok(desired_component) = desired_components.get(entity) else { continue };
			if desired_component.has_class(class) && desired_component.is_class_ready(class) {
				ready_messages.write(TileClassReady { entity: instances_entity, tile_entity: entity, tile_key, class });
			}
		}
	}
}
