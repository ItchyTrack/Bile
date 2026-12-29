use bevy::{ecs::system::SystemParam, prelude::*};
use bile_components::storage::{CancelIo, DirtyEvent, DirtyIo, DispatchIo, Entry, PassIo, RequestIo, Storage};
use bile_data::{
	BileDataSchedule,
	BileDataSystemSet,
	CancelSchedule,
	DirtyState,
	PassDataSchedule,
	PropagateDirtySchedule,
	RequestSchedule,
	simple::{
		DataSet,
		api::{Cancels, Dirties, Failures, Passes, Removed, Requests},
		diff,
		storage::Costs,
	},
};

mod loading;

use crate::{NodeBounds, SceneNodeData, SceneNodeEntry, SceneNodeId, UnloadedNode, loader::update_wants};

/// The storage of [`SceneNodeData`]. The data of a loaded node is only stored in the components of its entity, so it is not
/// stored twice. The data of other nodes is stored in the entries of the storage. So is new data of a loaded node until the
/// entity shows it, the entity still has the old data then.
///
/// The storage is itself the requester of the nodes that the [`SceneLoader`](crate::SceneLoader)s want, and loads these nodes
/// into the world in the storage step after [`PassData`](BileDataSystemSet::PassData). Nodes that only other requesters want are not loaded.
#[derive(Resource)]
pub struct SceneStorage {
	entity: Entity, // the resource entity, is the requester of the nodes for the loaders
	core: Storage<SceneNodeData, Option<Entity>>,
	needs_loading: bool,  // if load_nodes has to run
	needs_requests: bool, // if cancel_unwanted and request_wanted have to run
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

fn read(node: &Option<Entity>, nodes: &NodeQuery) -> Option<SceneNodeEntry> { node.map(|entity| read_node(nodes, entity)) }

fn dirty(mut storage: ResMut<SceneStorage>, mut io: DirtyIo<SceneNodeData>, nodes: NodeQuery) {
	let SceneStorage { entity, core, needs_loading, needs_requests, .. } = &mut *storage;
	core.receive_dirty(
		&mut io,
		|node| read(node, &nodes),
		Some(|data, diff| {
			let Some(data) = data else { return false };
			data.apply(*diff);
			true
		}),
		|event| match event {
			DirtyEvent::Changed(_) => {
				*needs_loading = true;
				*needs_requests = true;
			}
			DirtyEvent::Failed(requester, _) => *needs_requests |= *entity == requester,
		},
	);
}

fn passes(mut storage: ResMut<SceneStorage>, mut io: PassIo<SceneNodeData>) {
	let storage = &mut *storage;
	storage.core.receive_passes(&mut io, |_| {
		storage.needs_loading = true;
		storage.needs_requests = true;
	});
}

fn cancels(
	mut storage: ResMut<SceneStorage>, mut io: CancelIo<SceneNodeData>, mut requests: Query<(Entity, &mut Cancels<SceneNodeData>)>,
	mut removed: ResMut<Removed<SceneNodeData>>,
) {
	storage.core.receive_cancels(&mut io, &mut requests, &mut removed);
}

fn requests(
	mut storage: ResMut<SceneStorage>, mut io: RequestIo<SceneNodeData>, mut requests: Query<(Entity, &mut Requests<SceneNodeData>)>,
	nodes: NodeQuery,
) {
	storage.core.receive_requests(&mut io, &mut requests, |h| read(h, &nodes));
}

fn dispatch(mut storage: ResMut<SceneStorage>, mut io: DispatchIo<SceneNodeData>, nodes: NodeQuery) {
	storage.core.dispatch(&mut io, |node| read(node, &nodes));
}

impl SceneStorage {
	fn entry(&self, id: SceneNodeId) -> Option<&Entry<SceneNodeData, Option<Entity>>> { self.core.entries.get(self.core.params.id(&id)?) }

	/// The stored data of a node, it can be dirty. `Some(None)` if the node was deleted, `None` if there is no data.
	pub(crate) fn data(&self, id: SceneNodeId, nodes: &NodeQuery) -> Option<Option<SceneNodeEntry>> { self.entry(id)?.data(|node| read(node, nodes)) }

	/// If the storage requests the node for the loaders. That is so for every node that is loaded.
	pub(crate) fn is_wanted(&self, id: SceneNodeId) -> bool { self.entry(id).is_some_and(|entry| entry.requested_by(self.entity)) }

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
		Some((entry.stored.as_ref()?.dirty_state, entry.data(|node| read(node, &self.nodes))?))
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
		bile_data::simple::configure::<SceneNodeData>(self);
		self.insert_resource(SceneStorage { entity: Entity::PLACEHOLDER, core: default(), needs_loading: false, needs_requests: false });
		let entity = self.world().resource_entity::<SceneStorage>().expect("It was just inserted");
		self.world_mut().resource_mut::<SceneStorage>().entity = entity;
		self.init_resource::<Costs<SceneNodeData>>()
			.init_resource::<diff::CostRequests<SceneNodeData>>()
			.add_systems(
				PropagateDirtySchedule,
				dirty.in_set(DataSet::<SceneNodeData>::PropagateDirty).run_if(
					|dirties: Query<&Dirties<SceneNodeData>>, failures: Query<&Failures<SceneNodeData>>| {
						dirties.iter().any(|d| !d.dirtied.is_empty()) || failures.iter().any(|f| !f.fails.is_empty())
					},
				),
			)
			.add_systems(
				CancelSchedule,
				cancels.in_set(DataSet::<SceneNodeData>::Cancel).run_if(|requests: Query<&Cancels<SceneNodeData>>, removed: Res<Removed<SceneNodeData>>| {
					!removed.0.is_empty() || requests.iter().any(|r| !r.cancels.is_empty())
				}),
			)
			.add_systems(
				RequestSchedule,
				(
					requests
						.in_set(DataSet::<SceneNodeData>::RequestCosts)
						.run_if(|requests: Query<&Requests<SceneNodeData>>| requests.iter().any(|r| !r.requests.is_empty())),
					dispatch.in_set(DataSet::<SceneNodeData>::RequestData).run_if(Costs::<SceneNodeData>::pending),
				),
			)
			.add_systems(
				PassDataSchedule,
				passes.in_set(DataSet::<SceneNodeData>::PassData).run_if(|nodes: Query<&Passes<SceneNodeData>>, appliers: Query<&diff::Passes<SceneNodeData>>| {
					nodes.iter().any(|n| !n.passes.is_empty()) || appliers.iter().any(|a| !a.passes.is_empty())
				}),
			)
			.add_systems(
				BileDataSchedule,
				(
					loading::cancel_unwanted
						.after(update_wants)
						.in_set(BileDataSystemSet::Cancel)
						.before(bile_data::setup::cancel)
						.run_if(|storage: Res<SceneStorage>| storage.needs_requests),
					loading::request_wanted
						.in_set(BileDataSystemSet::Request)
						.before(bile_data::setup::request)
						.run_if(|storage: Res<SceneStorage>| storage.needs_requests),
					loading::load_nodes
						.after(BileDataSystemSet::PassData)
						.before(BileDataSystemSet::UpdateStateTick)
						.run_if(|storage: Res<SceneStorage>| storage.needs_loading),
				),
			)
	}
}
