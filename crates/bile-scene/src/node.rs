use std::num::NonZeroU64;

use bevy::prelude::*;
use bile_data::{ArenaId, BileDataPlugin, BileDataSchedule, IdAllocator, IdMap};
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};

use crate::{RootSceneBvh, update_scene_bvhs};

#[derive(Component, Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[require(Transform, crate::SceneBvh)]
pub struct SceneNodeId(NonZeroU64);

impl ArenaId for SceneNodeId {
	#[inline]
	fn from_parts(index: u32, generation: u32) -> Self {
		let gen_bits = generation.max(1) as u64;
		Self(NonZeroU64::new((gen_bits << 32) | (index as u64)).expect("generation is non-zero"))
	}

	#[inline]
	fn index(self) -> usize {
		(self.0.get() as u32) as usize
	}

	#[inline]
	fn generation(self) -> u32 {
		(self.0.get() >> 32) as u32
	}
}

#[derive(Resource, Default)]
pub struct SceneNodeAllocator {
	allocator: IdAllocator<SceneNodeId>,
}

impl SceneNodeAllocator {
	pub fn alloc(&mut self) -> SceneNodeId {
		self.allocator.alloc()
	}

	pub fn free(&mut self, id: SceneNodeId) -> bool {
		self.allocator.free(id)
	}

	pub fn is_alive(&self, id: SceneNodeId) -> bool {
		self.allocator.is_alive(id)
	}
}

#[derive(Resource, Default)]
pub struct SceneNodeIndex {
	by_id: IdMap<SceneNodeId, Entity>,
	by_entity: FxHashMap<Entity, SceneNodeId>,
}

impl SceneNodeIndex {
	pub fn entity(&self, id: SceneNodeId) -> Option<Entity> {
		self.by_id.get(id).copied()
	}

	pub fn id(&self, entity: Entity) -> Option<SceneNodeId> {
		self.by_entity.get(&entity).copied()
	}

	fn insert(&mut self, entity: Entity, id: SceneNodeId) {
		if let Some(previous) = self.by_entity.insert(entity, id)
			&& previous != id
		{
			self.by_id.remove(previous);
		}
		self.by_id.insert(id, entity);
	}

	fn remove(&mut self, entity: Entity) {
		if let Some(id) = self.by_entity.remove(&entity) {
			if self.by_id.get(id) == Some(&entity) {
				self.by_id.remove(id);
			}
		}
	}
}

fn on_insert_scene_node_id(
	insert: On<Insert<SceneNodeId>>,
	ids: Query<&SceneNodeId>,
	mut index: ResMut<SceneNodeIndex>,
) {
	if let Ok(&id) = ids.get(insert.entity) {
		index.insert(insert.entity, id);
	}
}

fn on_remove_scene_node_id(
	remove: On<Remove<SceneNodeId>>,
	mut index: ResMut<SceneNodeIndex>,
) {
	index.remove(remove.entity);
}

/// A scene node with something in it that is not loaded. It has no children, and its [`NodeBounds`](crate::NodeBounds) cover what is not loaded.
#[derive(Component, Default, Debug)]
pub struct UnloadedNode;

#[derive(Default)]
pub struct SceneNodePlugin;

impl Plugin for SceneNodePlugin {
	fn build(&self, app: &mut App) {
		if !app.is_plugin_added::<BileDataPlugin>() {
			app.add_plugins(BileDataPlugin);
		}
		app.init_resource::<RootSceneBvh>()
			.init_resource::<SceneNodeAllocator>()
			.init_resource::<SceneNodeIndex>()
			.add_observer(on_insert_scene_node_id)
			.add_observer(on_remove_scene_node_id)
			.add_systems(
				BileDataSchedule,
				update_scene_bvhs.after(bile_data::setup::run).after(crate::storage::LoadSceneNodes),
			);
	}
}
