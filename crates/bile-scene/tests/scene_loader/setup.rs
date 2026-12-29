use std::{collections::HashSet, sync::LazyLock};

use bevy::{ecs::system::RunSystemOnce, prelude::*};
use bile_data::{ArenaId, BileDataSchedule, BileDataSystemSet, DirtyState, simple::{api as simple_api, ownership::OwnershipSet}, streaming::api as streaming_api};
use bile_math::NonZeroRegion;
use bile_scene::{
	NodeBounds,
	SceneLoader,
	SceneNodeAllocator,
	SceneNodeEntry,
	SceneNodeId,
	SceneNodeIndex,
	SceneNodeRequest,
	SceneNodes,
	store::{SceneStore, SceneStorePlugin},
};

use crate::{
	readers::{ChildrenReader, ListReader, Reader},
	source::{GivenBack, TestSource, cancel_received, dirty_test_data, pass_test_data, receive_taken, take_back},
};

// ============================ Scene ============================

// All of them are cubes that only differ in x. An unloaded node is shown instead of its children until it is split.
pub static WORLD: LazyLock<SceneNodeId> = LazyLock::new(|| id(0)); // unloaded, 0 to 200
pub static WEST: LazyLock<SceneNodeId> = LazyLock::new(|| id(1)); // unloaded, 0 to 100
pub static EAST: LazyLock<SceneNodeId> = LazyLock::new(|| id(2)); // unloaded, 100 to 200
pub static HOUSE: LazyLock<SceneNodeId> = LazyLock::new(|| id(3)); // 10 to 40
pub static DOOR: LazyLock<SceneNodeId> = LazyLock::new(|| id(4)); // in the house, 15 to 40
pub static TREE: LazyLock<SceneNodeId> = LazyLock::new(|| id(5)); // 150 to 155
pub static PLANET: LazyLock<SceneNodeId> = LazyLock::new(|| id(6)); // 1000 to 1060
pub static SURFACE: LazyLock<SceneNodeId> = LazyLock::new(|| id(7)); // unloaded, in the planet, 1000 to 1040
pub static CITY: LazyLock<SceneNodeId> = LazyLock::new(|| id(8)); // in the planet, 1000 to 1010
pub static TOWER: LazyLock<SceneNodeId> = LazyLock::new(|| id(9)); // in the city, 1002 to 1004
pub static LAKE: LazyLock<SceneNodeId> = LazyLock::new(|| id(10)); // in the planet, 1030 to 1040

fn written_scene() -> TestSource {
	TestSource {
		entries: [
			(*WORLD, entry(None, 0.0, 200, true)),
			(*WEST, entry(None, 0.0, 100, true)),
			(*EAST, entry(None, 100.0, 100, true)),
			(*HOUSE, entry(None, 10.0, 30, false)),
			(*DOOR, entry(Some(*HOUSE), 5.0, 25, false)),
			(*TREE, entry(None, 150.0, 5, false)),
			(*PLANET, entry(None, 1000.0, 60, false)),
			(*SURFACE, entry(Some(*PLANET), 0.0, 40, true)),
			(*CITY, entry(Some(*PLANET), 0.0, 10, false)),
			(*TOWER, entry(Some(*CITY), 2.0, 2, false)),
			(*LAKE, entry(Some(*PLANET), 30.0, 10, false)),
		].into(),
		children: [
			(*WORLD, vec![*WEST, *EAST]),
			(*WEST, vec![*HOUSE]),
			(*HOUSE, vec![*DOOR]),
			(*EAST, vec![*TREE]),
			(*PLANET, vec![*SURFACE]),
			(*SURFACE, vec![*CITY, *LAKE]),
			(*CITY, vec![*TOWER]),
		].into(),
		..default()
	}
}

fn id(index: u32) -> SceneNodeId {
	SceneNodeId::from_parts(index, 1)
}

pub fn at(x: f32) -> Transform {
	Transform::from_xyz(x, 0.0, 0.0)
}

pub fn region(x: i32, size: u32) -> NonZeroRegion {
	NonZeroRegion::new(IVec3::new(x, 0, 0), UVec3::splat(size)).unwrap()
}

pub fn entry(parent: Option<SceneNodeId>, x: f32, size: u32, unloaded: bool) -> SceneNodeEntry {
	SceneNodeEntry { parent, transform: at(x), bounds: region(0, size), unloaded }
}

pub fn app() -> App {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, SceneStorePlugin));
	TestSource::register(&mut app);
	app.register_required_components::<Reader, simple_api::Requests<bile_scene::SceneNodeData>>()
		.register_required_components::<Reader, simple_api::Cancels<bile_scene::SceneNodeData>>()
		.register_required_components::<Reader, simple_api::Dirtied<bile_scene::SceneNodeData>>()
		.register_required_components::<Reader, simple_api::Passed<bile_scene::SceneNodeData>>()
		.register_required_components::<Reader, simple_api::Failed<bile_scene::SceneNodeData>>()
		.register_required_components::<ListReader, streaming_api::Requests<bile_scene::SceneNodesData>>()
		.register_required_components::<ListReader, streaming_api::Cancels<bile_scene::SceneNodesData>>()
		.register_required_components::<ListReader, streaming_api::Dirtied<bile_scene::SceneNodesData>>()
		.register_required_components::<ListReader, streaming_api::Pushed<bile_scene::SceneNodesData>>()
		.register_required_components::<ListReader, streaming_api::Finished<bile_scene::SceneNodesData>>()
		.register_required_components::<ChildrenReader, streaming_api::Requests<bile_scene::SceneChildrenData>>()
		.register_required_components::<ChildrenReader, streaming_api::Cancels<bile_scene::SceneChildrenData>>()
		.register_required_components::<ChildrenReader, streaming_api::Dirtied<bile_scene::SceneChildrenData>>()
		.register_required_components::<ChildrenReader, streaming_api::Pushed<bile_scene::SceneChildrenData>>()
		.register_required_components::<ChildrenReader, streaming_api::Finished<bile_scene::SceneChildrenData>>()
		.add_systems(
			bile_data::PassDataSchedule,
			(
				(|mut nodes: Query<(&mut Reader, &mut simple_api::Passed<bile_scene::SceneNodeData>, &mut simple_api::Failed<bile_scene::SceneNodeData>)>| {
					for (mut node, mut data, mut end) in &mut nodes {
						if !data.passed.is_empty() {
							node.pass_data(&data.passed);
							data.passed.clear();
						}
						if !end.failed.is_empty() {
							node.fail(&end.failed);
							end.failed.clear();
						}
					}
				})
				.after(bile_data::simple::DataSet::<bile_scene::SceneNodeData>::PassData),
				(|mut nodes: Query<(&mut ListReader, &mut streaming_api::Pushed<bile_scene::SceneNodesData>, &mut streaming_api::Finished<bile_scene::SceneNodesData>)>| {
					for (mut node, mut data, mut end) in &mut nodes {
						if !data.pushes.is_empty() {
							node.push(&mut data.pushes);
						}
						if !end.finishes.is_empty() {
							node.finish(&end.finishes);
							end.finishes.clear();
						}
					}
				})
				.after(bile_data::streaming::DataSet::<bile_scene::SceneNodesData>::PassData),
				(|mut nodes: Query<(&mut ChildrenReader, &mut streaming_api::Pushed<bile_scene::SceneChildrenData>, &mut streaming_api::Finished<bile_scene::SceneChildrenData>)>| {
					for (mut node, mut data, mut end) in &mut nodes {
						if !data.pushes.is_empty() {
							node.push(&mut data.pushes);
						}
						if !end.finishes.is_empty() {
							node.finish(&end.finishes);
							end.finishes.clear();
						}
					}
				})
				.after(bile_data::streaming::DataSet::<bile_scene::SceneChildrenData>::PassData),
			),
		)
		.add_systems(
			bile_data::PropagateDirtySchedule,
			(
				(|mut nodes: Query<(&mut Reader, &mut simple_api::Dirtied<bile_scene::SceneNodeData>)>| {
					for (mut node, mut data) in &mut nodes {
						if !data.dirtied.is_empty() {
							node.dirty_data(&data.dirtied);
							data.dirtied.clear();
						}
					}
				})
				.after(bile_data::simple::DataSet::<bile_scene::SceneNodeData>::PropagateDirty),
				(|mut nodes: Query<(&mut ListReader, &mut streaming_api::Dirtied<bile_scene::SceneNodesData>)>| {
					for (mut node, mut data) in &mut nodes {
						if !data.dirtied.is_empty() {
							node.dirty_data(&data.dirtied);
							data.dirtied.clear();
						}
					}
				})
				.after(bile_data::streaming::DataSet::<bile_scene::SceneNodesData>::PropagateDirty),
				(|mut nodes: Query<(&mut ChildrenReader, &mut streaming_api::Dirtied<bile_scene::SceneChildrenData>)>| {
					for (mut node, mut data) in &mut nodes {
						if !data.dirtied.is_empty() {
							node.dirty_data(&data.dirtied);
							data.dirtied.clear();
						}
					}
				})
				.after(bile_data::streaming::DataSet::<bile_scene::SceneChildrenData>::PropagateDirty),
			),
		);
	app.init_resource::<GivenBack>().add_systems(
		BileDataSchedule,
		(
			(receive_taken, dirty_test_data).chain().in_set(BileDataSystemSet::PropagateDirty).before(bile_data::setup::propagate_dirty),
			take_back.in_set(OwnershipSet::<bile_scene::SceneNodeData>::default()),
			cancel_received.in_set(BileDataSystemSet::Cancel).before(bile_data::setup::cancel),
			pass_test_data.in_set(BileDataSystemSet::PassData).before(bile_data::setup::pass_data),
		));
	{
		let mut allocator = app.world_mut().resource_mut::<SceneNodeAllocator>();
		let allocated: Vec<_> = (0..11).map(|_| allocator.alloc()).collect();
		let expected = [*WORLD, *WEST, *EAST, *HOUSE, *DOOR, *TREE, *PLANET, *SURFACE, *CITY, *TOWER, *LAKE];
		assert_eq!(allocated, expected);
	}
	app.world_mut().spawn(written_scene());
	app.world_mut().spawn(SceneLoader::default());
	app
}

// ============================ Loading ============================

/// Where it starts, its size and the `max_size`.
pub type Request = (i32, u32, u32);

pub fn scene_request((x, size, max_size): Request) -> SceneNodeRequest {
	SceneNodeRequest { region: region(x, size), max_size }
}

#[derive(Component)]
pub struct OtherLoader;

pub fn spawn_other_loader(app: &mut App, request: Request) -> Entity {
	app.world_mut().spawn((OtherLoader, SceneLoader { requests: vec![scene_request(request)], ..default() })).id()
}

pub fn request(app: &mut App, requests: &[Request]) {
	let requests = requests.iter().copied().map(scene_request).collect();
	let mut loaders = app.world_mut().query_filtered::<&mut SceneLoader, Without<OtherLoader>>();
	loaders.single_mut(app.world_mut()).unwrap().requests = requests;
}

pub fn request_nodes(app: &mut App, nodes: &[SceneNodeId]) {
	let mut loaders = app.world_mut().query_filtered::<&mut SceneLoader, Without<OtherLoader>>();
	loaders.single_mut(app.world_mut()).unwrap().nodes = nodes.to_vec();
}

pub fn load(app: &mut App, requests: &[Request]) -> Vec<SceneNodeId> {
	request(app, requests);
	settle(app);
	loaded(app)
}

pub fn settle(app: &mut App) {
	for _ in 0..30 { app.update(); }
}

// ============================ Results ============================

pub fn loaded(app: &mut App) -> Vec<SceneNodeId> {
	let mut ids: Vec<SceneNodeId> = app.world_mut().query::<&SceneNodeId>().iter(app.world()).copied().collect();
	ids.sort();
	ids
}

pub fn stored(app: &mut App, id: SceneNodeId) -> Option<(DirtyState, Option<SceneNodeEntry>)> {
	app.world_mut().run_system_once(move |scene: SceneNodes| scene.get(id)).unwrap()
}

pub fn node(app: &App, id: SceneNodeId) -> Option<Entity> {
	app.world().resource::<SceneNodeIndex>().entity(id)
}

pub fn parent(app: &App, id: SceneNodeId) -> Option<Entity> {
	app.world().get::<ChildOf>(node(app, id)?).map(ChildOf::parent)
}

pub fn x(app: &App, id: SceneNodeId) -> f32 {
	app.world().get::<Transform>(node(app, id).unwrap()).unwrap().translation.x
}

pub fn world_x(app: &App, id: SceneNodeId) -> f32 {
	parent(app, id).map_or(0.0, |parent| world_x(app, *app.world().get::<SceneNodeId>(parent).unwrap())) + x(app, id)
}

pub fn bounds(app: &App, id: SceneNodeId) -> (i32, i32) {
	let region = app.world().get::<NodeBounds>(node(app, id).unwrap()).unwrap().region();
	(region.min().x, region.end().x)
}

// ============================ Editing ============================

pub fn store(app: &mut App) -> Mut<'_, SceneStore> {
	app.world_mut().query::<&mut SceneStore>().single_mut(app.world_mut()).unwrap()
}

pub fn source(app: &mut App) -> Mut<'_, TestSource> {
	app.world_mut().query::<&mut TestSource>().single_mut(app.world_mut()).unwrap()
}

/// What was passed of the node gets dirty, and the source does not pass it again.
pub fn hold_back(app: &mut App, id: SceneNodeId) {
	let mut source = source(app);
	source.slow.insert(id);
	source.diffs.push((id, None));
}

pub fn give_back(app: &mut App, id: SceneNodeId) {
	app.world_mut().resource_mut::<GivenBack>().0.push(id);
}

/// If only the nodes were ever taken from the source.
pub fn assert_given(app: &mut App, ids: &[SceneNodeId]) {
	assert_eq!(source(app).lost.keys().copied().collect::<HashSet<_>>(), ids.iter().copied().collect());
}

/// The door was in the house, now the house is in the door. Neither of them is passed. The house is listed in an unloaded node
/// in the door, so the children of the door do not show that the data of the house is old.
pub fn swap_house_and_door(app: &mut App) {
	load(app, &[(0, 100, 0)]);
	hold_back(app, *HOUSE);
	hold_back(app, *DOOR);
	let mut changed = source(app);
	changed.entries.insert(*HOUSE, entry(Some(*DOOR), 5.0, 30, false));
	changed.entries.insert(*DOOR, entry(None, 15.0, 40, false));
	changed.entries.insert(*SURFACE, entry(Some(*DOOR), 5.0, 30, true));
	changed.children.extend([(*WEST, vec![*DOOR]), (*DOOR, vec![*SURFACE]), (*SURFACE, vec![*HOUSE]), (*HOUSE, vec![])]);
}

pub fn take_swapped_house_and_door(app: &mut App) {
	swap_house_and_door(app);
	store(app).set_transform(*DOOR, at(50.0));
	settle(app);
	assert_given(app, &[*HOUSE, *DOOR]);
}
