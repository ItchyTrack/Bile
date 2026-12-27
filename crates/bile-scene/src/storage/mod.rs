use bevy::{ecs::system::SystemParam, prelude::*};
use bevy_trait_query::RegisterExt;
use bile_data::{
	BileDataSchedule, BileDataSystemSet, DirtyState, IdMap, ParamId, ParamIdAllocator,
	dyn_system_params::RegisterDynParam,
	simple::api::{StorageFulfillerAPI, StorageFulfillerParams, StorageRequesterAPI, StorageRequesterParams},
};
use small_map::FxSmallMap;
use smallvec::SmallVec;

mod loading;
mod passes;
mod requests;

use crate::{NodeBounds, SceneNodeData, SceneNodeEntry, SceneNodeId, UnloadedNode, loader::update_wants};

/// The storage of [`SceneNodeData`]. The data of a loaded node is only stored in the components of its entity, so it is not
/// stored twice. The data of other nodes is stored in the entries of the storage. So is new data of a loaded node until the
/// entity shows it, the entity still has the old data then.
///
/// The storage is itself the requester of the nodes that the [`SceneLoader`](crate::SceneLoader)s want, and loads these nodes
/// into the world in [`Store`](BileDataSystemSet::Store). Nodes that only other requesters want are not loaded.
#[derive(Resource)]
pub struct SceneStorage {
	entity: Entity, // the resource entity, is the requester of the nodes for the loaders
	params: ParamIdAllocator<SceneNodeId>,
	entries: IdMap<ParamId, Entry>,
	needs_loading: bool,  // if load_nodes has to run
	needs_requests: bool, // if cancel_unwanted and request_wanted have to run
}

#[derive(Default)]
struct Entry {
	node: Option<Entity>, // if it is loaded. Shows older data if the location is a column
	stored_data: Option<(Location, DirtyState, Entity)>, // None until a source passed data
	requesters: FxSmallMap<2, Entity, (SmallVec<[DirtyState; 2]>, Option<DirtyState>)>,
	fulfillers: FxSmallMap<2, Entity, SmallVec<[DirtyState; 2]>>,
}

enum Location {
	Column(Option<SceneNodeEntry>),
	Node,
}

/// The components that store the data of a node.
pub(crate) type NodeQuery<'w, 's> = Query<'w, 's, (
	&'static SceneNodeId,
	&'static Transform,
	&'static NodeBounds,
	Option<&'static ChildOf>,
	Has<UnloadedNode>,
)>;

fn read_node(nodes: &NodeQuery, node: Entity) -> SceneNodeEntry {
	let (_, &transform, bounds, parent, unloaded) = nodes.get(node).expect("Only the scene storage despawns loaded nodes");
	let parent = parent.map(|parent| *nodes.get(parent.parent()).expect("Loaded nodes are only in loaded nodes").0);
	SceneNodeEntry { parent, transform, bounds: bounds.region(), unloaded }
}

impl Entry {
	fn data(&self, nodes: &NodeQuery) -> Option<Option<SceneNodeEntry>> {
		match self.stored_data.as_ref()?.0 {
			Location::Column(data) => Some(data),
			Location::Node => Some(self.node.map(|node| read_node(nodes, node))),
		}
	}
}

impl SceneStorage {
	fn entry(&self, id: SceneNodeId) -> Option<&Entry> {
		self.entries.get(self.params.id(&id)?)
	}

	/// The stored data of a node, it can be dirty. `Some(None)` if the node was deleted, `None` if there is no data.
	pub(crate) fn data(&self, id: SceneNodeId, nodes: &NodeQuery) -> Option<Option<SceneNodeEntry>> {
		self.entry(id)?.data(nodes)
	}

	/// If the storage requests the node for the loaders. That is so for every node that is loaded.
	pub(crate) fn is_wanted(&self, id: SceneNodeId) -> bool {
		self.entry(id).is_some_and(|entry| entry.requesters.get(&self.entity).is_some())
	}

	/// The node and its ancestors, if they can be loaded. `Some(None)` if one of them was deleted. `None` if one is not wanted,
	/// has no data, or can not be an ancestor.
	pub(crate) fn with_ancestors(&self, id: SceneNodeId, nodes: &NodeQuery) -> Option<Option<Vec<SceneNodeId>>> {
		let mut found = Vec::new();
		let mut next = Some(id);
		while let Some(id) = next {
			if !self.is_wanted(id) { return None; } // another requester can have it, but its data can be removed any time
			let Some(entry) = self.data(id, nodes)? else { return Some(None) };
			// Data from different sources can be from different ticks, so there can be a loop or an unloaded parent for a while
			if found.contains(&id) || (entry.unloaded && !found.is_empty()) { return None; }
			found.push(id);
			next = entry.parent;
		}
		Some(Some(found))
	}
}

/// Reads nodes from the [`SceneStorage`]. It only has nodes that are requested.
#[derive(SystemParam)]
pub struct SceneNodes<'w, 's> {
	storage: Res<'w, SceneStorage>,
	nodes: NodeQuery<'w, 's>,
}

impl SceneNodes<'_, '_> {
	pub fn get(&self, id: SceneNodeId) -> Option<(DirtyState, Option<SceneNodeEntry>)> {
		let entry = self.storage.entry(id)?;
		let (_, dirty_state, _) = entry.stored_data.as_ref()?;
		Some((*dirty_state, entry.data(&self.nodes)?))
	}

	pub(crate) fn data(&self, id: SceneNodeId) -> Option<Option<SceneNodeEntry>> {
		self.storage.data(id, &self.nodes)
	}
}

// ============================ Registering ============================

pub(crate) trait AddSceneStorage {
	fn add_scene_storage(&mut self) -> &mut Self;
}

impl AddSceneStorage for App {
	fn add_scene_storage(&mut self) -> &mut Self {
		self.insert_resource(SceneStorage {
			entity: Entity::PLACEHOLDER,
			params: ParamIdAllocator::default(),
			entries: IdMap::default(),
			needs_loading: false,
			needs_requests: false,
		});
		let entity = self.world().resource_entity::<SceneStorage>().expect("It was just inserted");
		self.world_mut().resource_mut::<SceneStorage>().entity = entity;
		self.register_component_as::<dyn StorageRequesterAPI<SceneNodeData>, SceneStorage>()
			.register_component_as::<dyn StorageFulfillerAPI<SceneNodeData>, SceneStorage>()
			.register_dyn_param::<StorageRequesterParams<SceneNodeData>, requests::RequesterSystemParams>()
			.register_dyn_param::<StorageFulfillerParams<SceneNodeData>, passes::FulfillerSystemParams>()
			.add_systems(BileDataSchedule, (
				loading::cancel_unwanted.after(update_wants).in_set(BileDataSystemSet::Cancel),
				loading::request_wanted.in_set(BileDataSystemSet::Request),
				loading::load_nodes.in_set(BileDataSystemSet::Store),
			))
	}
}
