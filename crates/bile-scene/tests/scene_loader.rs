use std::collections::{HashMap, HashSet};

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
		api as streaming_api,
		gather::{self, BileRegisterGather, ProducingNodeAPI},
	},
};
use bile_math::NonZeroRegion;
use bile_scene::{
	NodeBounds, NodeListings, SceneLoader, SceneNodeData, SceneNodeDiff, SceneNodeEntry, SceneNodeId, SceneNodeIndex, SceneNodeRequest, SceneNodesData,
	SceneStore, SceneStorePlugin, UnloadedNode,
};
use smallvec::SmallVec;

const WORLD: SceneNodeId = SceneNodeId(1); // unloaded, 0 to 200
const WEST: SceneNodeId = SceneNodeId(2); // unloaded, 0 to 100
const EAST: SceneNodeId = SceneNodeId(3); // unloaded, 100 to 200
const HOUSE: SceneNodeId = SceneNodeId(4); // 10 to 20
const DOOR: SceneNodeId = SceneNodeId(5); // in the house, sticks out to 40
const TREE: SceneNodeId = SceneNodeId(6); // 150 to 155

/// Shows a written down scene, and splits what is too large for any of the requests.
#[derive(Component, Default)]
struct TestSource {
	entries: HashMap<SceneNodeId, SceneNodeEntry>,
	contents: HashMap<SceneNodeId, Vec<SceneNodeId>>,
	given: HashSet<SceneNodeId>,
	slow: HashSet<SceneNodeId>, // not passed yet
	listings: NodeListings,
	params: HashMap<SceneNodeId, ParamId>,
	requested: Vec<(ParamId, SceneNodeId)>,
	diffs: Vec<(SceneNodeId, Option<SceneNodeDiff>)>,
}

impl TestSource {
	fn world_transform(&self, id: SceneNodeId) -> Transform {
		let entry = self.entries[&id];
		entry.parent.map_or(Transform::IDENTITY, |parent| self.world_transform(parent)) * entry.transform
	}

	fn find_nodes(&self, request: SceneNodeRequest, all_requests: &[SceneNodeRequest]) -> Vec<SceneNodeId> {
		let mut found = Vec::new();
		let mut queue = vec![WORLD];
		while let Some(id) = queue.pop() {
			let Some(entry) = self.entries.get(&id) else { continue };
			let overlaps = |request: &SceneNodeRequest| request.overlaps(&self.world_transform(id), entry.bounds);
			let too_large = |request: &SceneNodeRequest| request.max_size < entry.bounds.size().max_element();
			if entry.unloaded && all_requests.iter().any(|request| overlaps(request) && too_large(request)) {
				queue.extend(&self.contents[&id]);
			} else if overlaps(&request) && !self.given.contains(&id) {
				found.push(id);
			}
		}
		found
	}

	fn change(&mut self, id: SceneNodeId, diff: SceneNodeDiff) {
		self.entries.get_mut(&id).unwrap().apply(diff);
		self.diffs.push((id, Some(diff)));
	}
}

impl ProducingNodeAPI<SceneNodesData> for TestSource {
	fn request(&mut self, requests: &[streaming_api::RequestArgs<SceneNodesData>]) { self.listings.request(requests); }
	fn cancel(&mut self, cancels: &[streaming_api::CancelArgs]) { self.listings.cancel(cancels); }
}

impl SimpleFulfillerAPI<SceneNodeData> for TestSource {
	fn cost(&self, requests: &[simple_api::CostArgs<'_, SceneNodeData>]) -> SmallVec<[Option<f32>; 4]> {
		requests.iter().map(|request| (!self.given.contains(request.params)).then_some(1.0)).collect()
	}
	fn request(&mut self, requests: &mut Vec<simple_api::RequestArgs<SceneNodeData>>) {
		for request in requests.drain(..) {
			self.params.insert(request.params, request.param_id);
			self.requested.push((request.param_id, request.params));
		}
	}
	fn cancel(&mut self, cancels: &[simple_api::CancelArgs]) {
		self.requested.retain(|(param_id, _)| !cancels.iter().any(|cancel| cancel.param_id == *param_id && cancel.latest == DirtyState::UpToDate));
	}
}

impl SimpleOwnershipFulfillerAPI<SceneNodeData> for TestSource {
	fn lose_ownership(&mut self, params: &[&SceneNodeId]) { self.given.extend(params.iter().copied()); }
	fn gain_ownership(&mut self, _: &mut Vec<GainOwnershipArgs<SceneNodeData>>) { unreachable!() }
}

fn dirty_test_data(mut source: Single<&mut TestSource>, mut lists: gather::DataDirtier<SceneNodesData>, mut nodes: simple_api::DataDirtier<SceneNodeData>) {
	let last_clean_tick = nodes.current_tick();
	for (id, diff) in std::mem::take(&mut source.diffs) {
		let Some(&param_id) = source.params.get(&id) else { continue };
		nodes.mark_dirty(&[simple_api::DirtyDataArgs { param_id, last_clean_tick, diff: diff.as_ref() }]);
	}
	let mut listings = std::mem::take(&mut source.listings);
	let requests: Vec<_> = listings.requests().collect();
	listings.update(&mut lists, |request| source.find_nodes(request, &requests).into_iter().collect());
	source.listings = listings;
}

fn pass_test_data(source: Single<(Entity, &mut TestSource)>, mut lists: gather::DataPasser<SceneNodesData>, mut nodes: simple_api::DataPasser<SceneNodeData>) {
	let (entity, mut source) = source.into_inner();
	let source = &mut *source;
	source.listings.answer(entity, &mut lists);
	let mut passes = source.requested.extract_if(.., |(_, id)| !source.slow.contains(id))
		.map(|(param_id, id)| simple_api::StoragePassDataArgs { param_id, dirty_state: DirtyState::UpToDate, data: source.entries.get(&id).copied() })
		.collect();
	nodes.pass_data(entity, &mut passes);
}

fn entry(parent: Option<SceneNodeId>, x: f32, size: u32, unloaded: bool) -> SceneNodeEntry {
	SceneNodeEntry { parent, transform: Transform::from_xyz(x, 0.0, 0.0), bounds: NonZeroRegion::new(IVec3::ZERO, UVec3::splat(size)).unwrap(), unloaded }
}

fn app() -> App {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, SceneStorePlugin))
		.register_producer_gather::<SceneNodesData, TestSource>()
		.register_ownership_fulfiller::<SceneNodeData, TestSource>()
		.add_systems(BileDataSchedule, (dirty_test_data.in_set(BileDataSystemSet::PropagateDirty), pass_test_data.in_set(BileDataSystemSet::PassData)));
	app.world_mut().spawn(TestSource {
		entries: [
			(WORLD, entry(None, 0.0, 200, true)),
			(WEST, entry(None, 0.0, 100, true)),
			(EAST, entry(None, 100.0, 100, true)),
			(HOUSE, entry(None, 10.0, 10, false)),
			(DOOR, entry(Some(HOUSE), 5.0, 25, false)),
			(TREE, entry(None, 150.0, 5, false)),
		].into(),
		contents: [(WORLD, vec![WEST, EAST]), (WEST, vec![HOUSE, DOOR]), (EAST, vec![TREE])].into(),
		..default()
	});
	app.world_mut().spawn(SceneLoader::default());
	app
}

/// Requests with where they start, their size and the `max_size`.
fn request(app: &mut App, requests: &[(i32, u32, u32)]) {
	let requests = requests.iter()
		.map(|&(x, size, max_size)| SceneNodeRequest { region: NonZeroRegion::new(IVec3::new(x, 0, 0), UVec3::splat(size)).unwrap(), max_size })
		.collect();
	app.world_mut().query::<&mut SceneLoader>().single_mut(app.world_mut()).unwrap().requests = requests;
}

fn load(app: &mut App, requests: &[(i32, u32, u32)]) -> Vec<SceneNodeId> {
	request(app, requests);
	settle(app);
	loaded(app)
}

fn settle(app: &mut App) {
	for _ in 0..12 { app.update(); }
}

fn loaded(app: &mut App) -> Vec<SceneNodeId> {
	let mut ids: Vec<SceneNodeId> = app.world_mut().query::<&SceneNodeId>().iter(app.world()).copied().collect();
	ids.sort_by_key(|id| id.0);
	ids
}

fn node(app: &App, id: SceneNodeId) -> Option<Entity> {
	app.world().resource::<SceneNodeIndex>().entity(id)
}

fn parent(app: &App, id: SceneNodeId) -> Option<Entity> {
	app.world().get::<ChildOf>(node(app, id)?).map(ChildOf::parent)
}

fn x(app: &App, id: SceneNodeId) -> f32 {
	app.world().get::<Transform>(node(app, id).unwrap()).unwrap().translation.x
}

fn source(app: &mut App) -> Mut<'_, TestSource> {
	app.world_mut().query::<&mut TestSource>().single_mut(app.world_mut()).unwrap()
}

fn store(app: &mut App) -> Mut<'_, SceneStore> {
	app.world_mut().query::<&mut SceneStore>().single_mut(app.world_mut()).unwrap()
}

#[test]
fn nothing_unloaded_is_too_large_for_any_request() {
	let mut app = app();
	assert_eq!(load(&mut app, &[]), []);
	assert_eq!(load(&mut app, &[(0, 50, 200)]), [WORLD]);
	assert!(app.world().get::<UnloadedNode>(node(&app, WORLD).unwrap()).is_some());
	assert_eq!(load(&mut app, &[(0, 50, 199)]), [WEST]);
	// The first request gets smaller nodes too when the second one splits the world
	assert_eq!(load(&mut app, &[(0, 200, 200), (0, 5, 100)]), [WEST, EAST]);
	assert_eq!(load(&mut app, &[(0, 200, 200), (0, 50, 0)]), [EAST, HOUSE, DOOR]);
	assert_eq!(load(&mut app, &[(0, 200, 0)]), [HOUSE, DOOR, TREE]);
	assert_eq!(load(&mut app, &[(0, 200, 200)]), [WORLD]);
	assert_eq!(load(&mut app, &[]), []);
}

#[test]
fn parents_outside_of_the_region_are_loaded() {
	let mut app = app();
	assert_eq!(load(&mut app, &[(30, 5, 0)]), [HOUSE, DOOR]);
	assert_eq!(parent(&app, DOOR), node(&app, HOUSE));
	let house = node(&app, HOUSE);
	// A region that moved is another request, the nodes that are in both stay
	assert_eq!(load(&mut app, &[(5, 10, 0)]), [HOUSE]);
	assert_eq!(node(&app, HOUSE), house);
}

#[test]
fn never_a_hole_while_loading() {
	let mut app = app();
	load(&mut app, &[(0, 200, 200)]);
	source(&mut app).slow = [HOUSE].into();
	request(&mut app, &[(0, 200, 0)]);
	for _ in 0..12 {
		app.update();
		assert!(node(&app, WORLD).is_some() && node(&app, DOOR).is_none());
	}
	source(&mut app).slow.clear();
	for _ in 0..12 {
		app.update();
		assert!(node(&app, WORLD).is_some() || [HOUSE, DOOR, TREE].iter().all(|&id| node(&app, id).is_some()));
	}
	assert_eq!(loaded(&mut app), [HOUSE, DOOR, TREE]);
}

#[test]
fn loads_while_moving_all_the_time() {
	let mut app = app();
	for step in 0..40 {
		request(&mut app, &[(step, 5, 0)]);
		app.update();
	}
	assert_eq!(loaded(&mut app), [HOUSE, DOOR]);

	// What is slow does not make everything stay that was loaded on the way
	source(&mut app).slow = [TREE].into();
	for x in [150, 0, 30, 50, 0, 30, 50] {
		request(&mut app, &[(x, 5, 0)]);
		settle(&mut app);
		assert_eq!(loaded(&mut app), [HOUSE, DOOR]);
	}
	source(&mut app).slow.clear();
	settle(&mut app);
	assert_eq!(loaded(&mut app), []);
}

#[test]
fn source_changes_nodes() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	let door = node(&app, DOOR);
	let bounds = NonZeroRegion::new(IVec3::ZERO, UVec3::splat(7)).unwrap();
	let mut changed = source(&mut app);
	changed.change(TREE, SceneNodeDiff::Bounds(bounds));
	changed.change(DOOR, SceneNodeDiff::Parent(Some(TREE)));
	changed.entries.remove(&HOUSE);
	changed.diffs.push((HOUSE, None));
	settle(&mut app);
	assert_eq!(loaded(&mut app), [DOOR, TREE]);
	assert_eq!((node(&app, DOOR), parent(&app, DOOR)), (door, node(&app, TREE)));
	assert_eq!(app.world().get::<NodeBounds>(node(&app, TREE).unwrap()).unwrap().region(), bounds);
	// The storage is up to date again, so it does not keep the diffs
	let (dirty_state, tree) = app.world().resource::<Storage<SceneNodeData>>().get(&TREE).unwrap();
	assert_eq!((dirty_state, tree.unwrap().bounds), (DirtyState::UpToDate, bounds));
}

#[test]
fn edited_nodes_stay_edited() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	let (house, door) = (node(&app, HOUSE), node(&app, DOOR));

	// Moves to where the tree is, with the door which still belongs to the source
	store(&mut app).set_transform(HOUSE, Transform::from_xyz(120.0, 0.0, 0.0));
	for _ in 0..12 {
		app.update();
		assert_eq!((node(&app, HOUSE), node(&app, DOOR)), (house, door));
	}
	assert_eq!((x(&app, HOUSE), loaded(&mut app)), (120.0, vec![HOUSE, DOOR, TREE]));

	store(&mut app).change_parent(DOOR, Some(TREE), Transform::from_xyz(1.0, 0.0, 0.0));
	store(&mut app).delete(HOUSE);
	for _ in 0..12 {
		app.update();
		assert_eq!(node(&app, DOOR), door);
	}
	assert_eq!((node(&app, DOOR), parent(&app, DOOR), x(&app, DOOR)), (door, node(&app, TREE), 1.0));
	assert_eq!(loaded(&mut app), [DOOR, TREE]);

	store(&mut app).set_transform(HOUSE, Transform::IDENTITY); // is ignored
	// Still like that after it was unloaded
	assert_eq!(load(&mut app, &[]), []);
	assert_eq!(load(&mut app, &[(0, 100, 0)]), []);
	assert_eq!(load(&mut app, &[(0, 200, 0)]), [DOOR, TREE]);
	assert_eq!((parent(&app, DOOR), x(&app, DOOR)), (node(&app, TREE), 1.0));
}

#[test]
fn edited_all_the_time() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	for step in 0..20 {
		store(&mut app).set_transform(TREE, Transform::from_xyz(150.0 + step as f32, 0.0, 0.0));
		app.update();
		assert!(node(&app, TREE).is_some());
		assert!(step < 6 || x(&app, TREE) >= 150.0 + step as f32 - 2.0);
	}
	settle(&mut app);
	assert_eq!(x(&app, TREE), 169.0);
}
