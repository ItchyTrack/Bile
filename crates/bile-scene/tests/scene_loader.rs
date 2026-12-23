use std::collections::HashMap;

use bevy::prelude::*;
use bile_data::{
	BileDataSchedule, BileDataSystemSet, DirtyState, ParamId,
	simple::{
		api::{self as simple_api, SimpleFulfillerAPI},
		ownership::{
			api::{GainOwnershipArgs, SimpleOwnershipFulfillerAPI},
			storage::{BileRegisterOwnershipFulfiller, Storage},
		},
	},
	streaming::{
		api::{self as streaming_api, StreamId},
		gather::{self, BileRegisterGather, ProducingNodeAPI},
	},
};
use bile_math::NonZeroRegion;
use bile_scene::{
	NodeBounds, SceneLoader, SceneLoaderPlugin, SceneNodeData, SceneNodeDiff, SceneNodeEntry, SceneNodeId, SceneNodeIndex, SceneNodesData, SceneNodesDiff,
	UnloadedNode, UnloadedSizeLimit,
};
use smallvec::SmallVec;

const ROOT: SceneNodeId = SceneNodeId(1);
const PLANET: SceneNodeId = SceneNodeId(2);
const FIELD: SceneNodeId = SceneNodeId(3);
const HOUSE: SceneNodeId = SceneNodeId(4);
const TREE: SceneNodeId = SceneNodeId(5);

/// A scene that is written down, with nodes that list what is inside of them.
#[derive(Component, Default)]
struct TestSource {
	entries: HashMap<SceneNodeId, SceneNodeEntry>,
	contents: HashMap<SceneNodeId, Vec<SceneNodeId>>,
	expansions: HashMap<ParamId, SceneNodeId>,
	nodes: HashMap<SceneNodeId, ParamId>,
	pending_expansions: Vec<(StreamId, SceneNodeId)>,
	pending_nodes: Vec<(ParamId, SceneNodeId)>,
	expansion_diffs: Vec<(SceneNodeId, SceneNodesDiff)>,
	node_diffs: Vec<(SceneNodeId, Option<SceneNodeDiff>)>,
}

impl ProducingNodeAPI<SceneNodesData> for TestSource {
	fn request(&mut self, requests: &[streaming_api::RequestArgs<SceneNodesData>]) {
		for request in requests {
			self.expansions.insert(request.param_id, request.params.node_id);
			self.pending_expansions.push((request.stream_id, request.params.node_id));
		}
	}
	fn cancel(&mut self, cancels: &[streaming_api::CancelArgs]) {
		for cancel in cancels { self.expansions.remove(&cancel.param_id); }
	}
}

impl SimpleFulfillerAPI<SceneNodeData> for TestSource {
	fn cost(&self, requests: &[simple_api::CostArgs<'_, SceneNodeData>]) -> SmallVec<[Option<f32>; 4]> {
		smallvec::smallvec![Some(1.0); requests.len()]
	}
	fn request(&mut self, requests: &mut Vec<simple_api::RequestArgs<SceneNodeData>>) {
		for request in requests.drain(..) {
			self.nodes.insert(request.params, request.param_id);
			self.pending_nodes.push((request.param_id, request.params));
		}
	}
	fn cancel(&mut self, cancels: &[simple_api::CancelArgs]) {
		self.nodes.retain(|_, param_id| !cancels.iter().any(|cancel| cancel.param_id == *param_id));
	}
}

impl SimpleOwnershipFulfillerAPI<SceneNodeData> for TestSource {
	fn lose_ownership(&mut self, _: &[&SceneNodeId]) {}
	fn gain_ownership(&mut self, _: &mut Vec<GainOwnershipArgs<SceneNodeData>>) {}
}

fn dirty_test_data(source: Single<&mut TestSource>, mut expansions: gather::DataDirtier<SceneNodesData>, mut nodes: simple_api::DataDirtier<SceneNodeData>) {
	let mut source = source.into_inner();
	let last_clean_tick = expansions.current_tick();
	for (id, diff) in std::mem::take(&mut source.expansion_diffs) {
		for (&param_id, _) in source.expansions.iter().filter(|(_, expanded)| **expanded == id) {
			expansions.mark_dirty(&[streaming_api::DirtyDataArgs { param_id, last_clean_tick, diff: Some(&diff) }]);
		}
	}
	for (id, diff) in std::mem::take(&mut source.node_diffs) {
		let Some(&param_id) = source.nodes.get(&id) else { continue };
		nodes.mark_dirty(&[simple_api::DirtyDataArgs { param_id, last_clean_tick, diff: diff.as_ref() }]);
	}
}

fn pass_test_data(source: Single<(Entity, &mut TestSource)>, mut expansions: gather::DataPasser<SceneNodesData>, mut nodes: simple_api::DataPasser<SceneNodeData>) {
	let (entity, mut source) = source.into_inner();
	for (stream_id, id) in std::mem::take(&mut source.pending_expansions) {
		let mut pushes = source.contents[&id].iter()
			.map(|&data| streaming_api::StoragePushArgs { stream_id, dirty_state: DirtyState::UpToDate, data })
			.collect();
		expansions.push(entity, &mut pushes);
		expansions.finish(entity, &[stream_id]);
	}
	let mut passes = std::mem::take(&mut source.pending_nodes).into_iter()
		.map(|(param_id, id)| simple_api::StoragePassDataArgs { param_id, dirty_state: DirtyState::UpToDate, data: source.entries.get(&id).copied() })
		.collect();
	nodes.pass_data(entity, &mut passes);
}

fn entry(x: f32, size: u32, unloaded: bool, keep_children: bool) -> SceneNodeEntry {
	SceneNodeEntry { transform: Transform::from_xyz(x, 0.0, 0.0), bounds: NonZeroRegion::new(IVec3::ZERO, UVec3::splat(size)).unwrap(), unloaded, keep_children }
}

/// ROOT is split into PLANET at 0 which keeps its children, and FIELD at 100 which remains next to what comes out of it.
fn app() -> App {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, SceneLoaderPlugin))
		.register_producer_gather::<SceneNodesData, TestSource>()
		.register_ownership_fulfiller::<SceneNodeData, TestSource>()
		.add_systems(BileDataSchedule, (dirty_test_data.in_set(BileDataSystemSet::PropagateDirty), pass_test_data.in_set(BileDataSystemSet::PassData)));
	app.world_mut().spawn(TestSource {
		entries: [
			(ROOT, entry(0.0, 200, true, false)),
			(PLANET, entry(0.0, 100, true, true)),
			(FIELD, entry(100.0, 100, true, false)),
			(HOUSE, entry(10.0, 5, false, false)),
			(TREE, entry(150.0, 5, false, false)),
		].into(),
		contents: [(ROOT, vec![PLANET, FIELD]), (PLANET, vec![HOUSE]), (FIELD, vec![FIELD, TREE])].into(),
		..default()
	});
	app.world_mut().spawn(SceneLoader { root: ROOT, limits: Vec::new() });
	app
}

fn load(app: &mut App, limits: &[(i32, u32, u32)]) {
	let limits = limits.iter()
		.map(|&(x, size, max_size)| UnloadedSizeLimit { region: NonZeroRegion::new(IVec3::new(x, 0, 0), UVec3::splat(size)).unwrap(), max_size })
		.collect();
	app.world_mut().query::<&mut SceneLoader>().single_mut(app.world_mut()).unwrap().limits = limits;
	settle(app);
}

fn settle(app: &mut App) {
	for _ in 0..12 { app.update(); }
}

fn node(app: &App, id: SceneNodeId) -> Option<Entity> {
	app.world().resource::<SceneNodeIndex>().entity(id)
}

fn parent(app: &App, id: SceneNodeId) -> Option<Entity> {
	app.world().get::<ChildOf>(node(app, id)?).map(ChildOf::parent)
}

fn loaded(app: &mut App) -> Vec<u64> {
	let mut ids: Vec<u64> = app.world_mut().query::<&SceneNodeId>().iter(app.world()).map(|id| id.0).collect();
	ids.sort();
	ids
}

fn source(app: &mut App) -> Mut<'_, TestSource> {
	app.world_mut().query::<&mut TestSource>().single_mut(app.world_mut()).unwrap()
}

#[test]
fn loads_until_nothing_unloaded_is_too_large() {
	let mut app = app();
	load(&mut app, &[]);
	assert_eq!(loaded(&mut app), [1]);
	load(&mut app, &[(0, 50, 200)]);
	assert_eq!(loaded(&mut app), [1]);
	load(&mut app, &[(0, 50, 100)]);
	assert_eq!(loaded(&mut app), [2, 3]);
	load(&mut app, &[(0, 50, 0)]);
	assert_eq!(loaded(&mut app), [3, 4]);
	load(&mut app, &[(0, 50, 100), (110, 5, 0)]);
	assert_eq!(loaded(&mut app), [2, 3, 5]);
	load(&mut app, &[]);
	assert_eq!(loaded(&mut app), [1]);
}

#[test]
fn unloaded_node_keeps_its_place_next_to_its_contents() {
	let mut app = app();
	load(&mut app, &[(110, 5, 0)]);
	assert_eq!(loaded(&mut app), [2, 3, 5]);
	assert!(app.world().get::<UnloadedNode>(node(&app, FIELD).unwrap()).is_some());
	assert_eq!((parent(&app, FIELD), parent(&app, TREE)), (None, None));
}

#[test]
fn kept_children_move_with_their_group() {
	let mut app = app();
	load(&mut app, &[(0, 50, 0)]);
	let group = parent(&app, HOUSE).unwrap();
	assert_eq!(app.world().get::<Transform>(group).unwrap().translation.x, 0.0);

	// The region finds what is inside of it where the group is now
	app.world_mut().get_mut::<Transform>(group).unwrap().translation.x = 1000.0;
	settle(&mut app);
	assert_eq!(loaded(&mut app), [2, 3]);
	assert_eq!(parent(&app, PLANET), Some(group));
	load(&mut app, &[(0, 50, 100), (1000, 50, 0)]);
	assert_eq!(loaded(&mut app), [3, 4]);
	assert_eq!(parent(&app, HOUSE), Some(group));

	// Only what changed in the source is changed on the entities
	let bounds = NonZeroRegion::new(IVec3::ZERO, UVec3::splat(90)).unwrap();
	let mut changed = source(&mut app);
	changed.entries.get_mut(&PLANET).unwrap().bounds = bounds;
	changed.node_diffs = vec![(PLANET, None)];
	settle(&mut app);
	assert_eq!(app.world().get::<Transform>(group).unwrap().translation.x, 1000.0);

	let mut deleted = source(&mut app);
	deleted.entries.remove(&PLANET);
	deleted.node_diffs = vec![(PLANET, None)];
	settle(&mut app);
	assert_eq!(loaded(&mut app), [3]);
	assert!(app.world().get_entity(group).is_err());
}

#[test]
fn moved_node_keeps_its_entity() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	let house = node(&app, HOUSE).unwrap();
	let mut source = source(&mut app);
	source.contents.insert(PLANET, vec![]);
	source.contents.insert(FIELD, vec![FIELD, TREE, HOUSE]);
	source.expansion_diffs = vec![(PLANET, SceneNodesDiff::Removed(HOUSE)), (FIELD, SceneNodesDiff::Added(HOUSE))];
	let transform = Transform::from_xyz(120.0, 0.0, 0.0);
	source.entries.get_mut(&HOUSE).unwrap().transform = transform;
	source.node_diffs = vec![(HOUSE, Some(SceneNodeDiff::Transform(transform)))];
	settle(&mut app);
	assert_eq!((node(&app, HOUSE), parent(&app, HOUSE)), (Some(house), None));
	assert_eq!(app.world().get::<Transform>(house).unwrap().translation.x, 120.0);

	// Unloading the planet does not take it away, and it does not come back twice
	load(&mut app, &[(110, 5, 0)]);
	assert_eq!((loaded(&mut app), node(&app, HOUSE)), (vec![2, 3, 4, 5], Some(house)));
	load(&mut app, &[(0, 200, 0)]);
	assert_eq!((loaded(&mut app), node(&app, HOUSE)), (vec![3, 4, 5], Some(house)));
}

#[test]
fn deleted_and_changed_nodes() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	assert_eq!(loaded(&mut app), [3, 4, 5]);
	let bounds = NonZeroRegion::new(IVec3::ZERO, UVec3::splat(7)).unwrap();
	let mut source = source(&mut app);
	source.entries.remove(&HOUSE);
	source.entries.get_mut(&TREE).unwrap().bounds = bounds;
	source.node_diffs = vec![(HOUSE, None), (TREE, Some(SceneNodeDiff::Bounds(bounds)))];
	settle(&mut app);
	assert_eq!(loaded(&mut app), [3, 5]);
	assert_eq!(app.world().get::<NodeBounds>(node(&app, TREE).unwrap()).unwrap().region(), bounds);
	// The storage is up to date again, so it does not keep the diffs
	let (dirty_state, tree) = app.world().resource::<Storage<SceneNodeData>>().get(&TREE).unwrap();
	assert_eq!((dirty_state, tree.unwrap().bounds), (DirtyState::UpToDate, bounds));
}
