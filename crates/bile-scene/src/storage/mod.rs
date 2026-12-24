use bevy::{ecs::system::SystemParam, prelude::*};
use bevy_trait_query::RegisterExt;
use bile_data::{
	BileDataSchedule, BileDataSystemSet, DirtyState, IdMap, ParamId, ParamIdAllocator,
	dyn_system_params::RegisterDynParam,
	simple::{
		api::{StorageFulfillerAPI, StorageFulfillerParams, StorageRequesterAPI, StorageRequesterParams},
		diff::{self as diff_api, BileRegisterDiff, DiffApplyArgs, DiffApplyingNode, StorageDiffFulfillerAPI},
		ownership::api::{StorageOwnershipAPI, StorageOwnershipParams},
	},
};
use small_map::FxSmallMap;
use smallvec::SmallVec;

mod loading;
mod ownership;
mod passes;
mod requests;

use crate::{NodeBounds, SceneNodeData, SceneNodeEntry, SceneNodeId, UnloadedNode, loader::update_wants};
use self::ownership::{CompletedTransfer, PendingTransfer};

/// The storage of [`SceneNodeData`]. Keeps the data of the nodes that are in the world only in the components of their
/// entities, and other data in a column for the requesters, so it is never stored twice.
///
/// What the [`SceneLoader`](crate::SceneLoader)s want is its own requests, it is their requester. At the end of the bile
/// update it moves the data of that into the world. Anything else can request nodes without loading them into the world.
#[derive(Resource)]
pub struct SceneStorage {
	entity: Entity, // the resource entity, the storage knows by it what the loaders want
	params: ParamIdAllocator<SceneNodeId>,
	entries: IdMap<ParamId, Entry>,
	diffs: diff_api::DiffManager<SceneNodeData>,
	transfers: IdMap<ParamId, PendingTransfer>,
	completed_transfers: IdMap<ParamId, CompletedTransfer>,
	moved: bool,       // the entities are updated at the end of the bile update
	unsatisfied: bool, // the loaders may want other nodes, or data that is not up to date
}

#[derive(Default)]
struct Entry {
	node: Option<Entity>, // has the data or older data. The storage requests what has one
	stored_data: Option<(Location, DirtyState, Entity)>, // None until a source passed the data
	requesters: FxSmallMap<2, Entity, (SmallVec<[DirtyState; 2]>, Option<DirtyState>)>,
	fulfillers: FxSmallMap<2, Entity, SmallVec<[DirtyState; 2]>>,
}

enum Location {
	Column(Option<SceneNodeEntry>),
	Node,
}

/// The components that the data of a node is kept in.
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

	/// The newest data of a node that something requested. `Some(None)` if it was deleted, `None` if it is not known.
	pub(crate) fn data(&self, id: SceneNodeId, nodes: &NodeQuery) -> Option<Option<SceneNodeEntry>> {
		self.entry(id)?.data(nodes)
	}

	/// If the loaders want the node, so its data stays here. Every node that is in the world is wanted.
	pub(crate) fn is_wanted(&self, id: SceneNodeId) -> bool {
		self.entry(id).is_some_and(|entry| entry.requesters.get(&self.entity).is_some())
	}

	/// A wanted node and its ancestors. `Some(None)` if one of them was deleted, `None` if one is not known.
	pub(crate) fn with_ancestors(&self, id: SceneNodeId, nodes: &NodeQuery) -> Option<Option<Vec<SceneNodeId>>> {
		let mut found = Vec::new();
		let mut next = Some(id);
		while let Some(id) = next {
			if !self.is_wanted(id) { return None; } // something else can have it now, and cancel it any time
			let Some(entry) = self.data(id, nodes)? else { return Some(None) };
			// Changes from different sources can make a loop for a moment, or a parent that is still unloaded
			if found.contains(&id) || (entry.unloaded && !found.is_empty()) { return None; }
			found.push(id);
			next = entry.parent;
		}
		Some(Some(found))
	}
}

/// Reads the nodes from the [`SceneStorage`]. Only those that something requests are there.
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

// ============================ Diffs ============================

#[derive(Component, Default)]
struct SceneNodeDiffApplier {
	passes: Vec<diff_api::StorageDiffPassDataArgs<SceneNodeData>>,
}

impl DiffApplyingNode<SceneNodeData> for SceneNodeDiffApplier {
	fn diff_cost(&self, requests: &[diff_api::CostArgs<'_, SceneNodeData>]) -> SmallVec<[Option<f32>; 4]> {
		smallvec::smallvec![Some(0.5); requests.len()]
	}

	fn apply(&mut self, requests: &mut Vec<DiffApplyArgs<SceneNodeData>>) {
		for DiffApplyArgs { param_id, mut data, diffs, last_applied_tick, .. } in requests.drain(..) {
			if let Some(entry) = &mut data {
				for diff in diffs { entry.apply(diff); }
			}
			self.passes.push(diff_api::StorageDiffPassDataArgs { param_id, last_applied_tick, data });
		}
	}
}

fn pass_applied_diffs(mut applier: Single<&mut SceneNodeDiffApplier>, mut passer: diff_api::DataPasser<SceneNodeData>) {
	if !applier.passes.is_empty() { passer.pass_data(&mut applier.passes); }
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
			diffs: diff_api::DiffManager::default(),
			transfers: IdMap::default(),
			completed_transfers: IdMap::default(),
			moved: false,
			unsatisfied: false,
		});
		let entity = self.world().resource_entity::<SceneStorage>().expect("It was just inserted");
		self.world_mut().resource_mut::<SceneStorage>().entity = entity;
		self.world_mut().spawn((Name::new("SceneNodeDiffApplier"), SceneNodeDiffApplier::default()));
		self.register_component_as::<dyn StorageRequesterAPI<SceneNodeData>, SceneStorage>()
			.register_component_as::<dyn StorageFulfillerAPI<SceneNodeData>, SceneStorage>()
			.register_component_as::<dyn StorageDiffFulfillerAPI<SceneNodeData>, SceneStorage>()
			.register_component_as::<dyn StorageOwnershipAPI<SceneNodeData>, SceneStorage>()
			.register_dyn_param::<StorageRequesterParams<SceneNodeData>, requests::RequesterSystemParams>()
			.register_dyn_param::<StorageFulfillerParams<SceneNodeData>, passes::FulfillerSystemParams>()
			.register_dyn_param::<StorageOwnershipParams<SceneNodeData>, ownership::OwnershipSystemParams>()
			.register_diff_applier::<SceneNodeData, SceneNodeDiffApplier>()
			.add_systems(BileDataSchedule, (
				loading::cancel_unwanted.after(update_wants).in_set(BileDataSystemSet::Cancel),
				loading::request_wanted.in_set(BileDataSystemSet::Request),
				pass_applied_diffs.in_set(BileDataSystemSet::PassData),
				(ownership::finish_transfers, loading::load_nodes).chain().in_set(BileDataSystemSet::Store),
			))
	}
}
