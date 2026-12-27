use std::{collections::{BTreeSet, HashMap, HashSet}, sync::LazyLock};

use bevy::{ecs::system::RunSystemOnce, prelude::*};
use bevy_trait_query::RegisterExt;
use bile_components::{AddComponentData, ComponentData, WantCommands};
use bile_data::{
	ArenaId, BileDataSchedule, BileDataSystemSet, DataType, DirtyState, ParamId, StateTick,
	async_compute::{BileAddAsyncComputeSimple, Params, SimpleSender},
	cancel_range::in_cancel_range,
	simple::{
		api::{self as simple_api, SimpleFulfillerAPI},
		ownership::{BileRegisterOwnershipFulfiller, OwnershipTaker, SimpleOwnershipFulfillerAPI},
	},
	streaming::{
		api::{self as streaming_api, StreamId},
		gather::{self, BileRegisterGather, ProducingNodeAPI},
	},
};
use bile_math::NonZeroRegion;
use bile_scene::{
	LoaderNodes, NodeBounds, SceneChildrenData, SceneLoader, SceneNodeAllocator, SceneNodeData, SceneNodeDiff, SceneNodeEntry, SceneNodeId,
	SceneNodeIndex, SceneNodeRequest, SceneNodes, SceneNodesData, SceneNodesDiff, UnloadedNode,
	store::{SceneStore, SceneStorePlugin},
};
use smallvec::SmallVec;

static WORLD: LazyLock<SceneNodeId> = LazyLock::new(|| SceneNodeId::from_parts(0, 1)); // unloaded, 0 to 200
static WEST: LazyLock<SceneNodeId> = LazyLock::new(|| SceneNodeId::from_parts(1, 1)); // unloaded, 0 to 100
static EAST: LazyLock<SceneNodeId> = LazyLock::new(|| SceneNodeId::from_parts(2, 1)); // unloaded, 100 to 200
static HOUSE: LazyLock<SceneNodeId> = LazyLock::new(|| SceneNodeId::from_parts(3, 1)); // 10 to 40
static DOOR: LazyLock<SceneNodeId> = LazyLock::new(|| SceneNodeId::from_parts(4, 1)); // in the house, 15 to 40
static TREE: LazyLock<SceneNodeId> = LazyLock::new(|| SceneNodeId::from_parts(5, 1)); // 150 to 155
static PLANET: LazyLock<SceneNodeId> = LazyLock::new(|| SceneNodeId::from_parts(6, 1)); // 1000 to 1060
static SURFACE: LazyLock<SceneNodeId> = LazyLock::new(|| SceneNodeId::from_parts(7, 1)); // unloaded, in the planet, 1000 to 1040
static CITY: LazyLock<SceneNodeId> = LazyLock::new(|| SceneNodeId::from_parts(8, 1)); // in the planet, 1000 to 1010
static TOWER: LazyLock<SceneNodeId> = LazyLock::new(|| SceneNodeId::from_parts(9, 1)); // in the city, 1002 to 1004
static LAKE: LazyLock<SceneNodeId> = LazyLock::new(|| SceneNodeId::from_parts(10, 1)); // in the planet, 1030 to 1040

/// Shows a written down scene, and splits what is too large for any of the requests.
#[derive(Component, Default)]
struct TestSource {
	entries: HashMap<SceneNodeId, SceneNodeEntry>,
	children: HashMap<SceneNodeId, Vec<SceneNodeId>>,
	given: HashMap<SceneNodeId, DirtyState>, // since when they belong to another source
	passing: Vec<TestGiven>,
	awaited: HashMap<SceneNodeId, DirtyState>, // taken, but the previous source did not pass them yet
	own_requests: HashMap<ParamId, SceneNodeId>, // for what it takes
	slow: HashSet<SceneNodeId>, // not passed yet
	slow_lists: bool,
	slow_children: bool,
	lists: HashMap<ParamId, TestList<SceneNodeRequest>>,
	children_lists: HashMap<ParamId, TestList<SceneNodeId>>,
	readers: HashMap<SceneNodeId, TestReader>,
	diffs: Vec<(SceneNodeId, Option<SceneNodeDiff>)>,
}

/// A given node that is still passed for the requests from before that.
struct TestGiven {
	id: SceneNodeId,
	param_id: ParamId,
	entry: Option<SceneNodeEntry>,
	dirty_state: DirtyState,
	awaited: Option<DirtyState>,
}

/// All the lists are only requested as [`DirtyState::UpToDate`].
struct TestList<T> {
	params: T,
	unanswered: Vec<StreamId>,
	listed: Option<HashSet<SceneNodeId>>,
	outdated: bool,
	given: Option<(SceneNodeId, DirtyState)>, // while a stream was not answered
}

#[derive(Default)]
struct TestReader {
	param_id: Option<ParamId>,
	waiting: BTreeSet<DirtyState>,
	used: bool,
}

impl TestSource {
	fn children(&self, id: SceneNodeId) -> impl Iterator<Item = SceneNodeId> {
		self.children.get(&id).into_iter().flatten().copied().filter(|id| self.entries.contains_key(id))
	}

	fn is_in(&self, id: SceneNodeId, ancestor: SceneNodeId) -> bool {
		id == ancestor || self.children.get(&ancestor).into_iter().flatten().any(|&child| self.is_in(id, child))
	}

	/// Goes on with what the other source has listed.
	fn take(&mut self, id: SceneNodeId, entry: SceneNodeEntry, awaited: DirtyState) {
		self.given.remove(&id);
		self.awaited.insert(id, awaited);
		self.entries.insert(id, entry);
		for list in self.children_lists.values_mut().filter(|list| list.params == id) { list.listed = None; }
		let requests: Vec<_> = self.lists.values().map(|list| list.params).collect();
		for (param_id, mut list) in std::mem::take(&mut self.lists) {
			let found = self.find_nodes(list.params, &requests).into_iter().filter(|&found| self.is_in(found, id));
			if let Some(listed) = &mut list.listed { listed.extend(found); }
			self.lists.insert(param_id, list);
		}
	}

	/// Also a node that was deleted, while something reads it.
	fn has(&self, id: SceneNodeId) -> bool {
		(self.entries.contains_key(&id) || self.readers.contains_key(&id)) && !self.given.contains_key(&id)
	}

	fn find_nodes(&self, request: SceneNodeRequest, all_requests: &[SceneNodeRequest]) -> Vec<SceneNodeId> {
		let mut found = Vec::new();
		let mut queue: Vec<_> = [*WORLD, *PLANET].into_iter().filter(|id| !self.given.contains_key(id)).map(|id| (id, Transform::IDENTITY)).collect();
		while let Some((id, parent_transform)) = queue.pop() {
			let entry = self.entries[&id];
			let world_transform = parent_transform * entry.transform;
			if !request.overlaps(&world_transform, entry.bounds) { continue; }
			let is_split = entry.unloaded
				&& all_requests.iter().any(|request| request.max_size < entry.bounds.size().max_element() && request.overlaps(&world_transform, entry.bounds));
			if !is_split { found.push(id); }
			if entry.unloaded && !is_split { continue; }
			queue.extend(self.children(id).filter(|child| !self.given.contains_key(child)).map(|child| (child, if entry.unloaded { parent_transform } else { world_transform })));
		}
		found
	}

	fn change(&mut self, id: SceneNodeId, diff: SceneNodeDiff) {
		self.entries.get_mut(&id).unwrap().apply(diff);
		self.diffs.push((id, Some(diff)));
	}
}

impl ProducingNodeAPI<SceneNodesData> for TestSource {
	fn request(&mut self, requests: &[streaming_api::RequestArgs<SceneNodesData>]) {
		for request in requests {
			let list = self.lists.entry(request.param_id).or_insert_with(|| TestList { params: request.params, unanswered: Vec::new(), listed: None, outdated: false, given: None });
			list.unanswered.push(request.stream_id);
		}
	}
	fn cancel(&mut self, cancels: &[streaming_api::CancelArgs]) {
		for cancel in cancels { self.lists.remove(&cancel.param_id); }
	}
}

impl streaming_api::FulfillerAPI<SceneChildrenData> for TestSource {
	fn cost(
		&self,
		_: &mut streaming_api::DynFulfillerParams<SceneChildrenData>,
		requests: &[streaming_api::CostArgs<'_, SceneChildrenData>],
	) -> SmallVec<[Option<f32>; 4]> {
		requests.iter().map(|request| self.has(*request.params).then_some(1.0)).collect()
	}
	fn request(&mut self, _: &mut streaming_api::DynFulfillerParams<SceneChildrenData>, requests: &mut Vec<streaming_api::RequestArgs<SceneChildrenData>>) {
		for request in requests.drain(..) {
			let list = self.children_lists.entry(request.param_id).or_insert_with(|| TestList { params: request.params, unanswered: Vec::new(), listed: None, outdated: false, given: None });
			list.unanswered.push(request.stream_id);
		}
	}
	fn cancel(&mut self, _: &mut streaming_api::DynFulfillerParams<SceneChildrenData>, cancels: &[streaming_api::CancelArgs]) {
		for cancel in cancels { self.children_lists.remove(&cancel.param_id); }
	}
}

impl SimpleFulfillerAPI<SceneNodeData> for TestSource {
	fn cost(&self, requests: &[simple_api::CostArgs<'_, SceneNodeData>]) -> SmallVec<[Option<f32>; 4]> {
		requests.iter().map(|request| self.has(*request.params).then_some(1.0)).collect()
	}
	fn request(&mut self, requests: &mut Vec<simple_api::RequestArgs<SceneNodeData>>) {
		for simple_api::RequestArgs { param_id, params: id, allowed_tick } in requests.drain(..) {
			let reader = self.readers.entry(id).or_default();
			reader.param_id = Some(param_id);
			reader.waiting.insert(allowed_tick);
		}
	}
	fn cancel(&mut self, cancels: &[simple_api::CancelArgs]) {
		for &simple_api::CancelArgs { param_id, latest, oldest } in cancels {
			self.readers.retain(|_, reader| {
				if reader.param_id != Some(param_id) { return true; }
				reader.waiting.retain(|&allowed_tick| !in_cancel_range(allowed_tick, latest, oldest));
				if latest == DirtyState::UpToDate && oldest.is_none() { reader.used = false; }
				reader.used || !reader.waiting.is_empty()
			});
		}
	}
}

impl SimpleOwnershipFulfillerAPI<SceneNodeData> for TestSource {
	fn lose_ownership(&mut self, params: &[SceneNodeId], earliest: u64) -> SmallVec<[ParamId; 4]> {
		let dirty_state = DirtyState::Dirty { tick: earliest };
		let mut requested = SmallVec::new();
		for &id in params {
			if !self.entries.contains_key(&id) || self.given.contains_key(&id) { continue; }
			self.given.insert(id, dirty_state);
			for (param_id, mut list) in std::mem::take(&mut self.lists) {
				if let Some(listed) = &mut list.listed {
					listed.retain(|&listed| !self.is_in(listed, id));
					list.outdated |= listed.iter().any(|&listed| self.entries[&listed].unloaded && self.is_in(id, listed));
				}
				if !list.unanswered.is_empty() { list.given = Some((id, dirty_state)); }
				self.lists.insert(param_id, list);
			}
			let awaited = self.awaited.remove(&id);
			let Some(TestReader { param_id: Some(param_id), waiting, .. }) = self.readers.remove(&id) else { continue };
			requested.push(param_id);
			if waiting.iter().any(|&allowed_tick| allowed_tick <= dirty_state) { self.passing.push(TestGiven { id, param_id, entry: self.entries.get(&id).copied(), dirty_state, awaited }); }
		}
		requested
	}
}

fn receive_taken(mut source: Single<&mut TestSource>, scene: SceneNodes) {
	let TestSource { own_requests, awaited, passing, entries, .. } = &mut **source;
	for &id in own_requests.values() {
		let Some((dirty_state, Some(entry))) = scene.get(id) else { continue };
		let is_passed = |awaited: &DirtyState| dirty_state >= *awaited;
		if awaited.get(&id).is_some_and(is_passed) {
			awaited.remove(&id);
			entries.insert(id, entry);
		}
		for given in passing.iter_mut().filter(|given| given.id == id) {
			if given.awaited.take_if(|awaited| is_passed(awaited)).is_some() { given.entry = Some(entry); }
		}
	}
}

fn list_diffs(param_id: ParamId, listed: &HashSet<SceneNodeId>, found: &HashSet<SceneNodeId>) -> Vec<(ParamId, Option<SceneNodesDiff>)> {
	let added = found.difference(listed).map(|&id| SceneNodesDiff::Added(id));
	added.chain(listed.difference(found).map(|&id| SceneNodesDiff::Removed(id))).map(|diff| (param_id, Some(diff))).collect()
}

fn dirty_test_data(
	mut source: Single<&mut TestSource>,
	mut lists: gather::DataDirtier<SceneNodesData>,
	mut children: streaming_api::DataDirtier<SceneChildrenData>,
	mut nodes: simple_api::DataDirtier<SceneNodeData>,
) {
	let dirtied_tick = nodes.current_tick();
	for (id, diff) in std::mem::take(&mut source.diffs) {
		let Some(param_id) = source.readers.get(&id).and_then(|reader| reader.param_id) else { continue };
		nodes.mark_dirty(&[simple_api::DirtyDataArgs { param_id, dirtied_tick, diff: diff.as_ref() }]);
	}

	let mut diffs = Vec::new();
	let requests: Vec<_> = source.lists.values().map(|list| list.params).collect();
	for (param_id, mut list) in std::mem::take(&mut source.lists) {
		let found: HashSet<_> = source.find_nodes(list.params, &requests).into_iter().collect();
		if std::mem::take(&mut list.outdated) {
			diffs.push((param_id, None));
		} else if let Some(listed) = &list.listed {
			diffs.extend(list_diffs(param_id, listed, &found));
		}
		list.listed = Some(found);
		source.lists.insert(param_id, list);
	}
	lists.mark_dirty(&diffs.iter().map(|&(param_id, ref diff)| streaming_api::DirtyDataArgs { param_id, dirtied_tick, diff: diff.as_ref() }).collect::<Vec<_>>());

	let mut diffs = Vec::new();
	for (param_id, mut list) in std::mem::take(&mut source.children_lists) {
		if !source.given.contains_key(&list.params) || list.listed.is_none() {
			let found: HashSet<_> = source.children(list.params).collect();
			if let Some(listed) = &list.listed { diffs.extend(list_diffs(param_id, listed, &found)); }
			list.listed = Some(found);
		}
		source.children_lists.insert(param_id, list);
	}
	children.mark_dirty(&diffs.iter().map(|&(param_id, ref diff)| streaming_api::DirtyDataArgs { param_id, dirtied_tick, diff: diff.as_ref() }).collect::<Vec<_>>());
}

fn pass_test_data(
	source: Single<(Entity, &mut TestSource)>,
	mut lists: gather::DataPasser<SceneNodesData>,
	mut children: streaming_api::DataPasser<SceneChildrenData>,
	mut nodes: simple_api::DataPasser<SceneNodeData>,
) {
	let (entity, mut source) = source.into_inner();
	let source = &mut *source;
	for list in source.lists.values_mut().filter(|_| !source.slow_lists) {
		let Some(listed) = &list.listed else { continue };
		let given = list.given.take();
		for stream_id in list.unanswered.drain(..) {
			lists.push(entity, &mut given.map(|(data, dirty_state)| streaming_api::StoragePushArgs { stream_id, dirty_state, data }).into_iter().collect());
			let pushes = listed.iter().map(|&data| streaming_api::StoragePushArgs { stream_id, dirty_state: DirtyState::UpToDate, data });
			lists.push(entity, &mut pushes.collect());
			lists.finish(entity, &[stream_id]);
		}
	}
	for list in source.children_lists.values_mut().filter(|_| !source.slow_children) {
		let Some(listed) = &list.listed else { continue };
		let dirty_state = source.given.get(&list.params).copied().unwrap_or(DirtyState::UpToDate);
		for stream_id in list.unanswered.drain(..) {
			let pushes = listed.iter().map(|&data| streaming_api::StoragePushArgs { stream_id, dirty_state, data });
			children.push(&mut pushes.collect());
			children.finish(&[stream_id]);
		}
	}
	let mut passes: Vec<_> = source.passing.extract_if(.., |given| given.awaited.is_none() && !source.slow.contains(&given.id))
		.map(|TestGiven { param_id, entry, dirty_state, .. }| simple_api::StoragePassDataArgs { param_id, dirty_state, data: entry })
		.collect();
	for (id, reader) in &mut source.readers {
		if reader.waiting.is_empty() || source.slow.contains(id) || source.awaited.contains_key(id) { continue; }
		reader.waiting.clear();
		reader.used = true;
		passes.push(simple_api::StoragePassDataArgs { param_id: reader.param_id.unwrap(), dirty_state: DirtyState::UpToDate, data: source.entries.get(id).copied() });
	}
	if !passes.is_empty() { nodes.pass_data(entity, &mut passes); }
}

fn entry(parent: Option<SceneNodeId>, x: f32, size: u32, unloaded: bool) -> SceneNodeEntry {
	SceneNodeEntry { parent, transform: Transform::from_xyz(x, 0.0, 0.0), bounds: NonZeroRegion::new(IVec3::ZERO, UVec3::splat(size)).unwrap(), unloaded }
}

/// What the [`TestSource`] takes back, when all the sources have the same requests.
#[derive(Resource, Default)]
struct GivenBack(Vec<SceneNodeId>);

fn take_back(
	mut given_back: ResMut<GivenBack>,
	mut params: ParamSet<(
		(Single<(Entity, &mut TestSource)>, SceneNodes),
		simple_api::Requester<SceneNodeData>,
		OwnershipTaker<SceneNodeData>,
	)>,
	tick: Res<StateTick>,
) {
	let ids = std::mem::take(&mut given_back.0);
	let now = DirtyState::Dirty { tick: tick.current_tick() + 1 };
	for &id in &ids {
		let entity = params.p0().0.0;
		let (param_id, _) = params.p1().request(entity, &[simple_api::StorageRequestArgs { params: &id, allowed_tick: now }])[0];
		let (source, scene) = params.p0();
		let (_, mut source) = source.into_inner();
		let (_, entry) = scene.get(id).expect("What takes a node has to know it");
		source.take(id, entry.unwrap(), now);
		source.own_requests.insert(param_id, id);
		params.p2().take(entity, &[id]);
	}
}

fn cancel_received(mut params: ParamSet<(Single<(Entity, &mut TestSource)>, simple_api::Requester<SceneNodeData>)>) {
	let (entity, mut source) = params.p0().into_inner();
	let TestSource { own_requests, awaited, passing, .. } = &mut *source;
	let cancels: Vec<_> = own_requests
		.extract_if(|_, id| !awaited.contains_key(id) && !passing.iter().any(|given| given.id == *id && given.awaited.is_some()))
		.map(|(param_id, _)| simple_api::CancelArgs { param_id, latest: DirtyState::UpToDate, oldest: None })
		.collect();
	params.p1().cancel(entity, &cancels);
}

fn give_back(app: &mut App, id: SceneNodeId) {
	app.world_mut().resource_mut::<GivenBack>().0.push(id);
}

fn app() -> App {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, SceneStorePlugin))
		.register_producer_gather::<SceneNodesData, TestSource>()
		.register_component_as::<dyn streaming_api::FulfillerAPI<SceneChildrenData>, TestSource>()
		.register_ownership_fulfiller::<SceneNodeData, TestSource>()
		.init_resource::<GivenBack>()
		.add_systems(BileDataSchedule, (
			(receive_taken, dirty_test_data).chain().in_set(BileDataSystemSet::PropagateDirty),
			take_back.after(BileDataSystemSet::PropagateDirty).before(BileDataSystemSet::Cancel),
			cancel_received.in_set(BileDataSystemSet::Cancel),
			pass_test_data.in_set(BileDataSystemSet::PassData),
		));
	{
		let mut allocator = app.world_mut().resource_mut::<SceneNodeAllocator>();
		let allocated: Vec<_> = (0..11).map(|_| allocator.alloc()).collect();
		let expected = [*WORLD, *WEST, *EAST, *HOUSE, *DOOR, *TREE, *PLANET, *SURFACE, *CITY, *TOWER, *LAKE];
		assert_eq!(allocated, expected);
	}
	app.world_mut().spawn(TestSource {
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
	});
	app.world_mut().spawn(SceneLoader::default());
	app
}

#[derive(Component)]
struct OtherLoader;

fn spawn_other_loader(app: &mut App, (x, size, max_size): (i32, u32, u32)) -> Entity {
	let region = NonZeroRegion::new(IVec3::new(x, 0, 0), UVec3::splat(size)).unwrap();
	app.world_mut().spawn((OtherLoader, SceneLoader { requests: vec![SceneNodeRequest { region, max_size }], ..default() })).id()
}

/// Requests with where they start, their size and the `max_size`.
fn request(app: &mut App, requests: &[(i32, u32, u32)]) {
	let requests = requests.iter()
		.map(|&(x, size, max_size)| SceneNodeRequest { region: NonZeroRegion::new(IVec3::new(x, 0, 0), UVec3::splat(size)).unwrap(), max_size })
		.collect();
	let mut loaders = app.world_mut().query_filtered::<&mut SceneLoader, Without<OtherLoader>>();
	loaders.single_mut(app.world_mut()).unwrap().requests = requests;
}

fn request_nodes(app: &mut App, nodes: &[SceneNodeId]) {
	let mut loaders = app.world_mut().query_filtered::<&mut SceneLoader, Without<OtherLoader>>();
	loaders.single_mut(app.world_mut()).unwrap().nodes = nodes.to_vec();
}

fn load(app: &mut App, requests: &[(i32, u32, u32)]) -> Vec<SceneNodeId> {
	request(app, requests);
	settle(app);
	loaded(app)
}

fn settle(app: &mut App) {
	for _ in 0..30 { app.update(); }
}

fn loaded(app: &mut App) -> Vec<SceneNodeId> {
	let mut ids: Vec<SceneNodeId> = app.world_mut().query::<&SceneNodeId>().iter(app.world()).copied().collect();
	ids.sort();
	ids
}

fn stored(app: &mut App, id: SceneNodeId) -> Option<(DirtyState, Option<SceneNodeEntry>)> {
	app.world_mut().run_system_once(move |scene: SceneNodes| scene.get(id)).unwrap()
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

/// What was passed of the node gets dirty, and the source does not pass it again.
fn hold_back(app: &mut App, id: SceneNodeId) {
	let mut source = source(app);
	source.slow.insert(id);
	source.diffs.push((id, None));
}

fn store(app: &mut App) -> Mut<'_, SceneStore> {
	app.world_mut().query::<&mut SceneStore>().single_mut(app.world_mut()).unwrap()
}

#[test]
fn nothing_unloaded_is_too_large_for_any_request() {
	let mut app = app();
	assert_eq!(load(&mut app, &[]), []);
	assert_eq!(load(&mut app, &[(0, 50, 200)]), [*WORLD]);
	assert!(app.world().get::<UnloadedNode>(node(&app, *WORLD).unwrap()).is_some());
	assert_eq!(load(&mut app, &[(0, 50, 199)]), [*WEST]);
	// The first request gets smaller nodes too when the second one splits the world
	assert_eq!(load(&mut app, &[(0, 200, 200), (0, 5, 100)]), [*WEST, *EAST]);
	assert_eq!(load(&mut app, &[(0, 200, 200), (0, 50, 0)]), [*EAST, *HOUSE, *DOOR]);
	assert_eq!(load(&mut app, &[(0, 200, 0)]), [*HOUSE, *DOOR, *TREE]);
	assert_eq!(load(&mut app, &[(0, 200, 200)]), [*WORLD]);
	assert_eq!(load(&mut app, &[]), []);
}

#[test]
fn nodes_are_in_their_parents() {
	let mut app = app();
	assert_eq!(load(&mut app, &[(30, 5, 0)]), [*HOUSE, *DOOR]);
	assert_eq!(parent(&app, *DOOR), node(&app, *HOUSE));
	let house = node(&app, *HOUSE);
	// A region that moved is another request, the nodes that are in both stay
	assert_eq!(load(&mut app, &[(5, 10, 0)]), [*HOUSE]);
	assert_eq!(node(&app, *HOUSE), house);
}

#[test]
fn never_a_hole_while_loading() {
	let mut app = app();
	load(&mut app, &[(0, 200, 200)]);
	source(&mut app).slow = [*HOUSE].into();
	request(&mut app, &[(0, 200, 0)]);
	for _ in 0..30 {
		app.update();
		assert!(node(&app, *WORLD).is_some() && node(&app, *DOOR).is_none());
	}
	source(&mut app).slow.clear();
	for _ in 0..30 {
		app.update();
		assert!(node(&app, *WORLD).is_some() || [*HOUSE, *DOOR, *TREE].iter().all(|&id| node(&app, id).is_some()));
	}
	assert_eq!(loaded(&mut app), [*HOUSE, *DOOR, *TREE]);
}

#[test]
fn loads_while_moving_all_the_time() {
	let mut app = app();
	for step in 0..40 {
		request(&mut app, &[(step, 5, 0)]);
		app.update();
	}
	assert_eq!(loaded(&mut app), [*HOUSE, *DOOR]);

	// Does not wait for something slow that nothing wants anymore
	source(&mut app).slow = [*TREE].into();
	assert_eq!(load(&mut app, &[(150, 5, 0)]), [*HOUSE, *DOOR]);
	assert_eq!(load(&mut app, &[(20, 5, 0)]), [*HOUSE, *DOOR]);
	load(&mut app, &[(150, 5, 0)]);
	assert_eq!(load(&mut app, &[(50, 5, 0)]), []);
	load(&mut app, &[(150, 5, 0)]);
	assert_eq!(load(&mut app, &[]), []);

	// Also not for what another loader waits for
	load(&mut app, &[(150, 5, 0)]);
	let loader = spawn_other_loader(&mut app, (1050, 5, 0));
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*PLANET]);
	app.world_mut().get_mut::<SceneLoader>(loader).unwrap().requests.clear();
	settle(&mut app);
	assert_eq!(loaded(&mut app), []);
}

#[test]
fn source_changes_nodes() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	let door = node(&app, *DOOR);
	let bounds = NonZeroRegion::new(IVec3::ZERO, UVec3::splat(7)).unwrap();
	let mut changed = source(&mut app);
	changed.change(*TREE, SceneNodeDiff::Bounds(bounds));
	changed.change(*DOOR, SceneNodeDiff::Parent(Some(*TREE)));
	changed.children.insert(*TREE, vec![*DOOR]);
	changed.entries.remove(&*HOUSE);
	changed.diffs.push((*HOUSE, None));
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*DOOR, *TREE]);
	assert_eq!((node(&app, *DOOR), parent(&app, *DOOR)), (door, node(&app, *TREE)));
	assert_eq!(app.world().get::<NodeBounds>(node(&app, *TREE).unwrap()).unwrap().region(), bounds);
	// The storage is up to date again, so it does not keep the diffs
	let (dirty_state, tree) = stored(&mut app, *TREE).unwrap();
	assert_eq!((dirty_state, tree.unwrap().bounds), (DirtyState::UpToDate, bounds));
}

#[test]
fn particular_nodes_are_loaded() {
	let mut app = app();
	request_nodes(&mut app, &[*TOWER]);
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*PLANET, *CITY, *TOWER]);
	store(&mut app).set_transform(*TOWER, Transform::from_xyz(400.0, 0.0, 0.0));
	assert_eq!(load(&mut app, &[(150, 5, 0)]), [*TREE, *PLANET, *CITY, *TOWER]);
	assert_eq!(world_x(&app, *TOWER), 1400.0);
	request_nodes(&mut app, &[]);
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*TREE]);
}

#[test]
fn unloaded_nodes_shrink_when_what_was_in_them_is_loaded() {
	let mut app = app();
	assert_eq!(load(&mut app, &[(1000, 60, 40)]), [*PLANET, *SURFACE]);
	let mut changed = source(&mut app);
	changed.slow = [*LAKE].into();
	changed.children.insert(*PLANET, vec![*SURFACE, *LAKE]);
	changed.change(*SURFACE, SceneNodeDiff::Bounds(NonZeroRegion::new(IVec3::ZERO, UVec3::splat(20)).unwrap()));
	for _ in 0..30 {
		app.update();
		assert_eq!((bounds(&app, *SURFACE), node(&app, *LAKE)), ((0, 40), None));
	}
	source(&mut app).slow.clear();
	settle(&mut app);
	assert_eq!((bounds(&app, *SURFACE), loaded(&mut app)), ((0, 20), vec![*PLANET, *SURFACE, *LAKE]));
}

#[test]
fn particular_nodes_do_not_hold_up_what_is_listed() {
	let mut app = app();
	request_nodes(&mut app, &[*WEST]);
	settle(&mut app);
	let mut changed = source(&mut app);
	changed.slow.insert(*TREE);
	changed.change(*WEST, SceneNodeDiff::Unloaded(false));
	changed.change(*HOUSE, SceneNodeDiff::Parent(Some(*WEST)));
	request_nodes(&mut app, &[*WEST, *TREE]);
	spawn_other_loader(&mut app, (0, 50, 0));
	settle(&mut app);
	assert_eq!((parent(&app, *HOUSE), node(&app, *TREE)), (node(&app, *WEST), None));
}

#[test]
fn unloads_when_only_the_loader_is_removed() {
	let mut app = app();
	let loader = spawn_other_loader(&mut app, (0, 200, 0));
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*HOUSE, *DOOR, *TREE]);
	app.world_mut().entity_mut(loader).remove::<SceneLoader>();
	settle(&mut app);
	assert_eq!(loaded(&mut app), []);
	assert!(!source(&mut app).readers.contains_key(&*TREE) && source(&mut app).lists.is_empty());
}

#[test]
fn listed_nodes_can_be_gone_before_they_are_requested() {
	for updates in 0..6 {
		let mut app = app();
		store(&mut app).set_transform(*HOUSE, Transform::from_xyz(-100.0, 0.0, 0.0));
		store(&mut app).set_transform(*PLANET, Transform::from_xyz(1010.0, 0.0, 0.0));
		settle(&mut app);
		request(&mut app, &[(-100, 10, 30)]);
		for _ in 0..updates { app.update(); }
		store(&mut app).set_transform(*HOUSE, Transform::from_xyz(60.0, 0.0, 0.0));
		store(&mut app).set_transform(*PLANET, Transform::from_xyz(-100.0, 0.0, 0.0));
		settle(&mut app);
		assert_eq!(loaded(&mut app), [*PLANET, *CITY, *TOWER], "{updates}");
	}
}

#[test]
fn nodes_are_never_scaled() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	store(&mut app).set_transform(*TREE, Transform::from_xyz(160.0, 0.0, 0.0).with_scale(Vec3::splat(2.0)));
	settle(&mut app);
	assert_eq!(app.world().get::<Transform>(node(&app, *TREE).unwrap()), Some(&Transform::from_xyz(150.0, 0.0, 0.0)));
	store(&mut app).set_transform(*TREE, Transform::from_xyz(160.0, 0.0, 0.0));
	settle(&mut app);
	assert_eq!(x(&app, *TREE), 160.0);
}

#[test]
fn another_loader_only_holds_up_its_own_nodes() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	source(&mut app).slow = [*LAKE].into();
	spawn_other_loader(&mut app, (1000, 60, 0));
	settle(&mut app);
	let bounds_after = NonZeroRegion::new(IVec3::ZERO, UVec3::splat(3)).unwrap();
	source(&mut app).change(*TREE, SceneNodeDiff::Bounds(bounds_after));
	settle(&mut app);
	assert_eq!(bounds(&app, *TREE), (0, 3));
}

#[test]
fn stays_where_it_is_until_the_new_parent_is_there() {
	let mut app = app();
	load(&mut app, &[(0, 100, 0)]);
	let nodes = [*HOUSE, *DOOR].map(|id| node(&app, id));
	let mut changed = source(&mut app);
	changed.slow = [*TREE].into();
	changed.change(*DOOR, SceneNodeDiff::Parent(Some(*TREE)));
	changed.entries.get_mut(&*WEST).unwrap().bounds = NonZeroRegion::new(IVec3::ZERO, UVec3::splat(200)).unwrap();
	changed.children.insert(*WEST, vec![*TREE]);
	changed.children.insert(*EAST, vec![]);
	changed.children.insert(*TREE, vec![*DOOR]);
	changed.change(*TREE, SceneNodeDiff::Transform(Transform::from_xyz(50.0, 0.0, 0.0)));
	changed.entries.remove(&*HOUSE);
	changed.diffs.push((*HOUSE, None));
	for _ in 0..30 {
		app.update();
		assert_eq!([*HOUSE, *DOOR].map(|id| node(&app, id)), nodes);
		assert_eq!(parent(&app, *DOOR), node(&app, *HOUSE));
	}
	source(&mut app).slow.clear();
	settle(&mut app);
	assert_eq!((loaded(&mut app), node(&app, *DOOR), parent(&app, *DOOR)), (vec![*DOOR, *TREE], nodes[1], node(&app, *TREE)));
}

/// If only the nodes were ever taken from the source.
fn assert_given(app: &mut App, ids: &[SceneNodeId]) {
	assert_eq!(source(app).given.keys().copied().collect::<HashSet<_>>(), ids.iter().copied().collect());
}

fn world_x(app: &App, id: SceneNodeId) -> f32 {
	parent(app, id).map_or(0.0, |parent| world_x(app, *app.world().get::<SceneNodeId>(parent).unwrap())) + x(app, id)
}

fn bounds(app: &App, id: SceneNodeId) -> (i32, i32) {
	let region = app.world().get::<NodeBounds>(node(app, id).unwrap()).unwrap().region();
	(region.min().x, region.end().x)
}

#[test]
fn edited_nodes_stay_edited() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	let (house, door) = (node(&app, *HOUSE), node(&app, *DOOR));

	// Moves to where the tree is, with the door which still belongs to the source
	store(&mut app).set_transform(*HOUSE, Transform::from_xyz(120.0, 0.0, 0.0));
	for _ in 0..30 {
		app.update();
		assert_eq!((node(&app, *HOUSE), node(&app, *DOOR)), (house, door));
	}
	assert_eq!((x(&app, *HOUSE), loaded(&mut app)), (120.0, vec![*HOUSE, *DOOR, *TREE]));
	assert_given(&mut app, &[*HOUSE]);

	store(&mut app).change_parent(*DOOR, Some(*TREE), Transform::from_xyz(1.0, 0.0, 0.0));
	store(&mut app).delete(*HOUSE);
	for _ in 0..30 {
		app.update();
		assert_eq!(node(&app, *DOOR), door);
	}
	assert_eq!((parent(&app, *DOOR), x(&app, *DOOR)), (node(&app, *TREE), 1.0));
	assert_eq!(bounds(&app, *TREE), (0, 26));
	assert_eq!(loaded(&mut app), [*DOOR, *TREE]);

	store(&mut app).set_transform(*HOUSE, Transform::IDENTITY); // is ignored
	store(&mut app).change_parent(*TREE, Some(*DOOR), Transform::IDENTITY);
	// Still like that after it was unloaded
	assert_eq!(load(&mut app, &[]), []);
	assert_eq!(load(&mut app, &[(0, 100, 0)]), []);
	assert_eq!(load(&mut app, &[(0, 200, 0)]), [*DOOR, *TREE]);
	assert_eq!((parent(&app, *DOOR), x(&app, *DOOR)), (node(&app, *TREE), 1.0));
}

#[test]
fn a_moved_planet_does_not_own_what_is_on_it() {
	let mut app = app();
	assert_eq!(load(&mut app, &[(1000, 60, 0)]), [*PLANET, *CITY, *TOWER, *LAKE]);
	let nodes = [*PLANET, *CITY, *TOWER, *LAKE].map(|id| node(&app, id));
	store(&mut app).set_transform(*PLANET, Transform::from_xyz(1010.0, 0.0, 0.0));
	for _ in 0..30 {
		app.update();
		assert_eq!([*PLANET, *CITY, *TOWER, *LAKE].map(|id| node(&app, id)), nodes);
	}
	assert_eq!([*PLANET, *CITY, *TOWER, *LAKE].map(|id| world_x(&app, id)), [1010.0, 1010.0, 1012.0, 1040.0]);
	assert_given(&mut app, &[*PLANET]);

	// Far away, while nothing of it is loaded
	assert_eq!(load(&mut app, &[]), []);
	store(&mut app).set_transform(*PLANET, Transform::from_xyz(5000.0, 0.0, 0.0));
	settle(&mut app);
	assert_eq!(load(&mut app, &[(1000, 100, 0)]), []);
	assert_eq!(load(&mut app, &[(5000, 60, 40)]), [*PLANET, *SURFACE]);
	assert_eq!(load(&mut app, &[(5000, 60, 0)]), [*PLANET, *CITY, *TOWER, *LAKE]);
	assert_eq!(load(&mut app, &[(5030, 5, 0)]), [*PLANET, *LAKE]);
	assert_given(&mut app, &[*PLANET]);
}

#[test]
fn planet_is_moved_while_it_is_split_differently() {
	for (before, after) in [(40, 0), (0, 40), (0, 0), (40, 40)] {
		let mut app = app();
		load(&mut app, &[(900, 300, before)]);
		store(&mut app).set_transform(*PLANET, Transform::from_xyz(1020.0, 0.0, 0.0));
		app.update();
		request(&mut app, &[(900, 300, after)]);
		for _ in 0..30 {
			app.update();
			assert!(node(&app, *PLANET).is_some());
			assert!(node(&app, *SURFACE).is_some() || [*CITY, *TOWER, *LAKE].iter().all(|&id| node(&app, id).is_some()));
		}
		assert_eq!(loaded(&mut app), if after == 0 { vec![*PLANET, *CITY, *TOWER, *LAKE] } else { vec![*PLANET, *SURFACE] });
	}
}

#[test]
fn bounds_include_moved_children() {
	let mut app = app();
	load(&mut app, &[(900, 300, 0)]);
	store(&mut app).set_transform(*TOWER, Transform::from_xyz(100.0, 0.0, 0.0));
	settle(&mut app);
	// The parents are stored too, what else is in them is not
	assert_given(&mut app, &[*PLANET, *CITY, *TOWER]);
	assert_eq!((bounds(&app, *CITY), bounds(&app, *PLANET)), ((0, 102), (0, 102)));
	assert_eq!(load(&mut app, &[(1100, 1, 0)]), [*PLANET, *CITY, *TOWER]);
	store(&mut app).set_transform(*TOWER, Transform::from_xyz(2.0, 0.0, 0.0));
	settle(&mut app);
	assert_eq!(load(&mut app, &[(1100, 1, 0)]), []);
	load(&mut app, &[(1000, 60, 0)]);
	assert_eq!((bounds(&app, *CITY), bounds(&app, *PLANET)), ((0, 10), (0, 60)));
	assert_eq!(loaded(&mut app), [*PLANET, *CITY, *TOWER, *LAKE]);

	// What the source changes is followed too
	let region = NonZeroRegion::new(IVec3::ZERO, UVec3::splat(90)).unwrap();
	source(&mut app).change(*LAKE, SceneNodeDiff::Bounds(region));
	source(&mut app).change(*SURFACE, SceneNodeDiff::Bounds(NonZeroRegion::new(IVec3::ZERO, UVec3::splat(120)).unwrap()));
	settle(&mut app);
	assert_eq!(bounds(&app, *PLANET), (0, 120));
}

#[test]
fn edits_are_shown_while_something_else_loads() {
	let mut app = app();
	load(&mut app, &[(1000, 60, 0)]);
	source(&mut app).slow = [*TREE].into();
	request(&mut app, &[(1000, 60, 0), (150, 1, 0)]);
	settle(&mut app);
	store(&mut app).set_transform(*TOWER, Transform::from_xyz(80.0, 0.0, 0.0));
	settle(&mut app);
	assert_eq!((x(&app, *TOWER), bounds(&app, *CITY), bounds(&app, *PLANET)), (80.0, (0, 82), (0, 82)));
	store(&mut app).delete(*LAKE);
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*PLANET, *CITY, *TOWER]);
}

#[test]
fn children_move_while_they_are_not_loaded() {
	let mut app = app();
	load(&mut app, &[(0, 100, 0)]);
	store(&mut app).set_transform(*HOUSE, Transform::from_xyz(20.0, 0.0, 0.0));
	settle(&mut app);
	assert_eq!(load(&mut app, &[(20, 1, 0)]), [*HOUSE]);
	assert_eq!(load(&mut app, &[]), []);
	assert!(!source(&mut app).readers.contains_key(&*DOOR));
	source(&mut app).change(*DOOR, SceneNodeDiff::Transform(Transform::IDENTITY));
	assert_eq!(load(&mut app, &[(20, 1, 0)]), [*HOUSE, *DOOR]);
}

#[test]
fn nodes_change_while_they_are_listed() {
	let mut app = app();
	store(&mut app).set_transform(*TREE, Transform::from_xyz(300.0, 0.0, 0.0));
	settle(&mut app);
	source(&mut app).slow_lists = true;
	request(&mut app, &[(200, 200, 60)]);
	settle(&mut app);
	store(&mut app).set_transform(*TREE, Transform::from_xyz(-300.0, 0.0, 0.0));
	settle(&mut app);
	source(&mut app).slow_lists = false;
	settle(&mut app);
	assert_eq!(loaded(&mut app), []);
}

#[test]
fn stored_nodes_unload() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	store(&mut app).set_transform(*HOUSE, Transform::from_xyz(300.0, 0.0, 0.0));
	store(&mut app).set_transform(*TREE, Transform::from_xyz(350.0, 0.0, 0.0));
	settle(&mut app);

	// The two are one unloaded node that belongs to the store
	let unloaded = load(&mut app, &[(200, 200, 60)]);
	let &[group] = &unloaded[..] else { panic!("{unloaded:?}") };
	let entity = node(&app, group).unwrap();
	assert!(app.world().get::<UnloadedNode>(entity).is_some());
	assert_eq!((bounds(&app, group), ![*HOUSE, *DOOR, *TREE].contains(&group)), ((300, 355), true));
	assert!(!source(&mut app).readers.contains_key(&*DOOR)); // nothing in it is read anymore
	assert!(stored(&mut app, *HOUSE).is_none());

	// It follows what is in it, also while that is not loaded
	store(&mut app).set_transform(*TREE, Transform::from_xyz(340.0, 0.0, 0.0));
	settle(&mut app);
	let &[group] = &loaded(&mut app)[..] else { panic!() };
	assert_eq!(bounds(&app, group), (300, 345));

	// Is split for all the requests, if one of them needs it
	load(&mut app, &[(200, 200, 60), (342, 1, 0)]);
	assert!(node(&app, group).is_none() && node(&app, *TREE).is_some());
	assert_eq!(load(&mut app, &[(200, 200, 0)]), [*HOUSE, *DOOR, *TREE]);
	assert_given(&mut app, &[*HOUSE, *TREE]);
	assert_eq!(load(&mut app, &[]), []);
}

#[test]
fn edited_all_the_time() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	for step in 0..20 {
		store(&mut app).set_transform(*TREE, Transform::from_xyz(150.0 + step as f32, 0.0, 0.0));
		app.update();
		assert!(node(&app, *TREE).is_some());
		assert!(step < 6 || x(&app, *TREE) >= 150.0 + step as f32 - 2.0);
	}
	settle(&mut app);
	assert_eq!(x(&app, *TREE), 169.0);
}

#[test]
fn slow_nodes_only_hold_up_their_own_edits() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	hold_back(&mut app, *HOUSE);
	store(&mut app).set_transform(*HOUSE, Transform::from_xyz(60.0, 0.0, 0.0));
	store(&mut app).change_parent(*DOOR, None, Transform::from_xyz(100.0, 0.0, 0.0));
	store(&mut app).delete(*HOUSE);
	store(&mut app).set_transform(*TREE, Transform::from_xyz(160.0, 0.0, 0.0));
	settle(&mut app);
	assert_eq!([*HOUSE, *DOOR, *TREE].map(|id| world_x(&app, id)), [10.0, 15.0, 160.0]);
	source(&mut app).slow.clear();
	settle(&mut app);
	assert_eq!((loaded(&mut app), world_x(&app, *DOOR)), (vec![*DOOR, *TREE], 100.0));
}

#[test]
fn edits_finish_after_the_node_is_unloaded() {
	let mut app = app();
	load(&mut app, &[(0, 100, 0)]);
	hold_back(&mut app, *HOUSE);
	store(&mut app).set_transform(*HOUSE, Transform::from_xyz(60.0, 0.0, 0.0));
	settle(&mut app);
	assert_eq!(load(&mut app, &[]), []);
	source(&mut app).slow.clear();
	settle(&mut app);
	assert_eq!(load(&mut app, &[(60, 1, 0)]), [*HOUSE]);
	assert_eq!(x(&app, *HOUSE), 60.0);
}

#[test]
fn stored_nodes_can_be_given_back() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	for x in [50.0, 60.0] {
		store(&mut app).set_transform(*HOUSE, Transform::from_xyz(x, 0.0, 0.0));
		settle(&mut app);
		assert_given(&mut app, &[*HOUSE]);
		give_back(&mut app, *HOUSE);
		settle(&mut app);
		assert_given(&mut app, &[]);
		assert_eq!((source(&mut app).entries[&*HOUSE].transform.translation.x, loaded(&mut app)), (x, vec![*HOUSE, *DOOR, *TREE]));
		assert_eq!(world_x(&app, *DOOR), x + 5.0);
	}
}

#[test]
fn nodes_can_be_edited_right_after_they_are_given_back() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	store(&mut app).set_transform(*HOUSE, Transform::from_xyz(50.0, 0.0, 0.0));
	settle(&mut app);
	give_back(&mut app, *HOUSE);
	app.update();
	assert_given(&mut app, &[]);
	store(&mut app).set_transform(*HOUSE, Transform::from_xyz(60.0, 0.0, 0.0));
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	assert_eq!((loaded(&mut app), world_x(&app, *DOOR)), (vec![*HOUSE, *DOOR, *TREE], 65.0));
}

/// Counts what it is told about the nodes it requested.
#[derive(Component, Default)]
struct Reader {
	dirtied: usize,
}

impl simple_api::SimpleRequesterAPI<SceneNodeData> for Reader {
	fn pass_data(&mut self, _: &[simple_api::PassDataArgs<'_, SceneNodeData>]) {}
	fn dirty_data(&mut self, dirtied: &[simple_api::DirtyDataArgs<'_, SceneNodeData>]) { self.dirtied += dirtied.len(); }
	fn fail(&mut self, _: &[simple_api::FailArgs]) { unreachable!("Every node has a source"); }
}

fn read(app: &mut App, reader: Entity, id: SceneNodeId, allowed_tick: DirtyState) -> ParamId {
	app.world_mut().run_system_once(move |mut requester: simple_api::Requester<SceneNodeData>| {
		requester.request(reader, &[simple_api::StorageRequestArgs { params: &id, allowed_tick }])[0].0
	}).unwrap()
}

fn cancel_read(app: &mut App, reader: Entity, param_id: ParamId) {
	app.world_mut().run_system_once(move |mut requester: simple_api::Requester<SceneNodeData>| {
		requester.cancel(reader, &[simple_api::CancelArgs { param_id, latest: DirtyState::UpToDate, oldest: None }]);
	}).unwrap();
}

#[test]
fn parents_stay_when_nothing_else_reads_them() {
	let mut app = app();
	app.register_component_as::<dyn simple_api::RequesterAPI<SceneNodeData>, Reader>();
	let reader = app.world_mut().spawn(Reader::default()).id();
	let param_id = read(&mut app, reader, *HOUSE, DirtyState::UpToDate);
	settle(&mut app);
	request_nodes(&mut app, &[*DOOR]);
	while node(&app, *HOUSE).is_none() { app.update(); }
	cancel_read(&mut app, reader, param_id);
	assert!(stored(&mut app, *HOUSE).is_some());
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*HOUSE, *DOOR]);
	request_nodes(&mut app, &[]);
	settle(&mut app);
	assert_eq!(loaded(&mut app), []);
}

#[test]
fn readers_know_when_an_unloaded_node_is_gone() {
	let mut app = app();
	app.register_component_as::<dyn simple_api::RequesterAPI<SceneNodeData>, Reader>();
	store(&mut app).set_transform(*HOUSE, Transform::from_xyz(300.0, 0.0, 0.0));
	store(&mut app).set_transform(*TREE, Transform::from_xyz(350.0, 0.0, 0.0));
	settle(&mut app);
	let unloaded = load(&mut app, &[(200, 200, 60)]);
	let &[group] = &unloaded[..] else { panic!("{unloaded:?}") };
	let reader = app.world_mut().spawn(Reader::default()).id();
	read(&mut app, reader, group, DirtyState::UpToDate);
	store(&mut app).delete(*HOUSE);
	store(&mut app).delete(*TREE);
	settle(&mut app);
	read(&mut app, reader, group, DirtyState::UpToDate);
	settle(&mut app);
	assert_eq!(stored(&mut app, group), Some((DirtyState::UpToDate, None)));
}

#[test]
fn diffs_are_passed_when_another_reader_cancels() {
	let mut app = app();
	app.register_component_as::<dyn simple_api::RequesterAPI<SceneNodeData>, Reader>();
	let [reader, other] = [(); 2].map(|_| app.world_mut().spawn(Reader::default()).id());
	read(&mut app, reader, *TREE, DirtyState::UpToDate);
	settle(&mut app);
	source(&mut app).change(*TREE, SceneNodeDiff::Transform(Transform::from_xyz(170.0, 0.0, 0.0)));
	app.update();
	read(&mut app, reader, *TREE, DirtyState::UpToDate);
	let param_id = read(&mut app, other, *TREE, DirtyState::UpToDate);
	cancel_read(&mut app, other, param_id);
	settle(&mut app);
	assert_eq!(stored(&mut app, *TREE).unwrap().0, DirtyState::UpToDate);
}

#[test]
fn nodes_can_be_read_without_loading_them() {
	let mut app = app();
	app.register_component_as::<dyn simple_api::RequesterAPI<SceneNodeData>, Reader>();
	let reader = app.world_mut().spawn(Reader::default()).id();
	let param_id = read(&mut app, reader, *TREE, DirtyState::UpToDate);
	settle(&mut app);
	let tree = Some((DirtyState::UpToDate, Some(entry(None, 150.0, 5, false))));
	assert_eq!((stored(&mut app, *TREE), loaded(&mut app)), (tree, vec![]));
	// It is moved into the world and back, without asking the source again
	source(&mut app).slow = [*TREE].into();
	assert_eq!((load(&mut app, &[(150, 5, 0)]), stored(&mut app, *TREE)), (vec![*TREE], tree));
	assert_eq!((load(&mut app, &[]), stored(&mut app, *TREE)), (vec![], tree));
	cancel_read(&mut app, reader, param_id);
	assert_eq!(stored(&mut app, *TREE), None);
	assert!(!source(&mut app).readers.contains_key(&*TREE));
}

#[derive(Component, Default)]
struct ListReader {
	listed: HashSet<SceneNodeId>,
	ever_listed: HashSet<SceneNodeId>,
	dirtied: usize,
	outdated: bool, // if it has to be requested again
}

impl streaming_api::SimpleRequesterAPI<SceneNodesData> for ListReader {
	fn push(&mut self, pushes: &mut Vec<streaming_api::PushArgs<SceneNodesData>>) {
		for push in pushes.drain(..) {
			self.listed.insert(push.data);
			self.ever_listed.insert(push.data);
			self.outdated |= push.dirty_state != DirtyState::UpToDate;
		}
	}
	fn finish(&mut self, _: &[streaming_api::FinishArgs]) {}
	fn dirty_data(&mut self, dirtied: &[streaming_api::DirtyDataArgs<'_, SceneNodesData>]) {
		self.dirtied += dirtied.len();
		for dirtied in dirtied {
			match dirtied.diff {
				Some(&SceneNodesDiff::Added(id)) => {
					self.listed.insert(id);
					self.ever_listed.insert(id);
				}
				Some(SceneNodesDiff::Removed(id)) => { self.listed.remove(id); }
				None => self.outdated = true,
			}
		}
	}
}

fn read_list(app: &mut App, (x, size, max_size): (i32, u32, u32)) -> Entity {
	let reader = app.world_mut().spawn(ListReader::default()).id();
	app.world_mut().run_system_once(move |mut requester: streaming_api::Requester<SceneNodesData>| {
		let params = SceneNodeRequest { region: NonZeroRegion::new(IVec3::new(x, 0, 0), UVec3::splat(size)).unwrap(), max_size };
		requester.request(reader, &[streaming_api::StorageRequestArgs { params: &params, allowed_tick: DirtyState::UpToDate }]);
	}).unwrap();
	reader
}

/// What is listed, how often it was dirtied, and if it has to be requested again.
fn list_result(app: &App, reader: Entity) -> (Vec<SceneNodeId>, usize, bool) {
	let ListReader { listed, dirtied, outdated, .. } = app.world().get(reader).unwrap();
	let mut listed: Vec<_> = listed.iter().copied().collect();
	listed.sort();
	(listed, *dirtied, *outdated)
}

#[test]
fn lists_are_not_dirtied_by_another_owner() {
	let mut app = app();
	app.register_component_as::<dyn streaming_api::RequesterAPI<SceneNodesData>, ListReader>();
	// The house could be shown as an unloaded node for the first one
	let near = read_list(&mut app, (0, 200, 60));
	let planet = read_list(&mut app, (1000, 60, 40));
	request_nodes(&mut app, &[*HOUSE, *PLANET]);
	settle(&mut app);
	let assert_same = |app: &App| {
		assert_eq!(list_result(app, near), (vec![*HOUSE, *DOOR, *TREE], 0, false));
		assert_eq!(list_result(app, planet), (vec![*PLANET, *SURFACE], 0, false));
	};
	assert_same(&app);
	for _ in 0..2 {
		// Nothing is somewhere else after these
		store(&mut app).set_transform(*HOUSE, Transform::from_xyz(10.0, 0.0, 0.0));
		store(&mut app).set_transform(*PLANET, Transform::from_xyz(1000.0, 0.0, 0.0));
		settle(&mut app);
		assert_given(&mut app, &[*HOUSE, *PLANET]);
		assert_same(&app);
		give_back(&mut app, *HOUSE);
		give_back(&mut app, *PLANET);
		settle(&mut app);
		assert_given(&mut app, &[]);
		assert_same(&app);
	}

	store(&mut app).set_transform(*HOUSE, Transform::from_xyz(300.0, 0.0, 0.0));
	settle(&mut app);
	assert_eq!(list_result(&app, near), (vec![*TREE], 2, false));
	store(&mut app).set_transform(*HOUSE, Transform::from_xyz(100.0, 0.0, 0.0));
	settle(&mut app);
	assert_eq!(list_result(&app, planet), (vec![*PLANET, *SURFACE], 0, false));
	assert!(!list_result(&app, near).2);
}

#[test]
fn nodes_taken_out_of_an_unloaded_node_are_listed() {
	let mut app = app();
	app.register_component_as::<dyn streaming_api::RequesterAPI<SceneNodesData>, ListReader>();
	let reader = read_list(&mut app, (0, 200, 200));
	settle(&mut app);
	assert_eq!(list_result(&app, reader), (vec![*WORLD], 0, false));
	store(&mut app).set_transform(*HOUSE, Transform::from_xyz(10.0, 0.0, 0.0));
	settle(&mut app);
	assert_eq!(list_result(&app, reader), (vec![*WORLD], 1, true));
	let reader = read_list(&mut app, (0, 200, 0));
	settle(&mut app);
	assert_eq!(list_result(&app, reader), (vec![*HOUSE, *DOOR, *TREE], 0, false));
}

#[test]
fn nodes_given_out_of_a_stored_unloaded_node_are_listed() {
	let mut app = app();
	app.register_component_as::<dyn streaming_api::RequesterAPI<SceneNodesData>, ListReader>();
	request_nodes(&mut app, &[*HOUSE]);
	store(&mut app).set_transform(*HOUSE, Transform::from_xyz(300.0, 0.0, 0.0));
	settle(&mut app);
	let reader = read_list(&mut app, (300, 10, 60));
	settle(&mut app);
	let (listed, dirtied, outdated) = list_result(&app, reader);
	assert_eq!((listed.len(), listed.contains(&*HOUSE), dirtied, outdated), (1, false, 0, false));
	give_back(&mut app, *HOUSE);
	settle(&mut app);
	assert!(list_result(&app, reader).2);
}

/// One source has passed its part of the list, the other one has not.
#[test]
fn lists_are_outdated_when_a_node_changes_owner_while_they_are_passed() {
	for is_taken in [true, false] {
		let mut app = app();
		app.register_component_as::<dyn streaming_api::RequesterAPI<SceneNodesData>, ListReader>();
		request_nodes(&mut app, &[*HOUSE, *PLANET]);
		settle(&mut app);
		store(&mut app).set_transform(*PLANET, Transform::from_xyz(-30.0, 0.0, 0.0));
		if is_taken { source(&mut app).slow = [*DOOR].into(); }
		store(&mut app).set_transform(*HOUSE, Transform::from_xyz(5000.0, 0.0, 0.0));
		settle(&mut app);
		assert_eq!(source(&mut app).given.contains_key(&*HOUSE), !is_taken);
		// The store has to know what is on the planet for this one
		source(&mut app).slow_children = true;
		let reader = read_list(&mut app, (0, if is_taken { 12 } else { 6000 }, 0));
		settle(&mut app);
		source(&mut app).slow.clear();
		if !is_taken { give_back(&mut app, *HOUSE); }
		settle(&mut app);
		assert_eq!(source(&mut app).given.contains_key(&*HOUSE), is_taken);
		source(&mut app).slow_children = false;
		settle(&mut app);
		assert!(list_result(&app, reader).2, "{is_taken}");
	}
}

#[test]
fn nodes_can_be_taken_before_the_lists_are_passed() {
	for slow_children in [false, true] {
		let mut app = app();
		request_nodes(&mut app, &[*HOUSE]);
		settle(&mut app);
		(source(&mut app).slow_lists, source(&mut app).slow_children) = (true, slow_children);
		request(&mut app, &[(0, 200, 0)]);
		store(&mut app).set_transform(*HOUSE, Transform::from_xyz(50.0, 0.0, 0.0));
		settle(&mut app);
		source(&mut app).slow_lists = false;
		settle(&mut app);
		source(&mut app).slow_children = false;
		settle(&mut app);
		assert_given(&mut app, &[*HOUSE]);
		assert_eq!((loaded(&mut app), x(&app, *HOUSE)), (vec![*HOUSE, *DOOR, *TREE], 50.0));
	}
}

#[derive(Component, Default)]
struct ChildrenReader {
	children: HashSet<SceneNodeId>,
	dirtied: usize,
	stale: bool,
}

impl streaming_api::SimpleRequesterAPI<SceneChildrenData> for ChildrenReader {
	fn push(&mut self, pushes: &mut Vec<streaming_api::PushArgs<SceneChildrenData>>) {
		for push in pushes.drain(..) {
			self.children.insert(push.data);
			self.stale |= push.dirty_state != DirtyState::UpToDate;
		}
	}
	fn finish(&mut self, _: &[streaming_api::FinishArgs]) {}
	fn dirty_data(&mut self, dirtied: &[streaming_api::DirtyDataArgs<'_, SceneChildrenData>]) {
		self.dirtied += dirtied.len();
		for dirtied in dirtied {
			match dirtied.diff {
				Some(&SceneNodesDiff::Added(id)) => { self.children.insert(id); }
				Some(SceneNodesDiff::Removed(id)) => { self.children.remove(id); }
				None => self.stale = true,
			}
		}
	}
}

fn read_children(app: &mut App, id: SceneNodeId, allowed_tick: DirtyState) -> Entity {
	let reader = app.world_mut().spawn(ChildrenReader::default()).id();
	app.world_mut().run_system_once(move |mut requester: streaming_api::Requester<SceneChildrenData>| {
		requester.request(reader, &[streaming_api::StorageRequestArgs { params: &id, allowed_tick }]);
	}).unwrap();
	reader
}

/// The children, how often they were dirtied, and if they have to be requested again.
fn read_result(app: &App, reader: Entity) -> (Vec<SceneNodeId>, usize, bool) {
	let ChildrenReader { children, dirtied, stale } = app.world().get(reader).unwrap();
	let mut children: Vec<_> = children.iter().copied().collect();
	children.sort();
	(children, *dirtied, *stale)
}

#[test]
fn children_are_not_dirtied_by_another_owner() {
	let mut app = app();
	app.register_component_as::<dyn streaming_api::RequesterAPI<SceneChildrenData>, ChildrenReader>();
	request_nodes(&mut app, &[*HOUSE]);
	let before = read_children(&mut app, *HOUSE, DirtyState::Dirty { tick: 0 }); // the store does not request it like this
	settle(&mut app);
	store(&mut app).set_transform(*HOUSE, Transform::from_xyz(50.0, 0.0, 0.0));
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	assert_eq!(read_result(&app, before), (vec![*DOOR], 0, false));

	// What the store changes is dirtied for what requested it from the previous source
	store(&mut app).change_parent(*TREE, Some(*HOUSE), Transform::IDENTITY);
	settle(&mut app);
	assert_eq!(read_result(&app, before), (vec![*DOOR, *TREE], 1, false));
	let after = read_children(&mut app, *HOUSE, DirtyState::UpToDate);
	settle(&mut app);
	store(&mut app).delete(*DOOR);
	settle(&mut app);
	assert_eq!(read_result(&app, before), (vec![*TREE], 2, false));
	assert_eq!(read_result(&app, after), (vec![*TREE], 1, false));

	give_back(&mut app, *HOUSE);
	settle(&mut app);
	assert_eq!(read_result(&app, before), (vec![*TREE], 2, false));
	assert_eq!(read_result(&app, after), (vec![*TREE], 1, false));
}

#[test]
fn children_can_be_requested_before_the_taken_node_is_passed() {
	let mut app = app();
	app.register_component_as::<dyn streaming_api::RequesterAPI<SceneChildrenData>, ChildrenReader>();
	load(&mut app, &[(0, 200, 0)]);
	hold_back(&mut app, *HOUSE);
	store(&mut app).set_transform(*HOUSE, Transform::from_xyz(50.0, 0.0, 0.0));
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	assert_eq!(x(&app, *HOUSE), 10.0);
	let reader = read_children(&mut app, *HOUSE, DirtyState::UpToDate);
	settle(&mut app);
	assert_eq!(read_result(&app, reader), (vec![*DOOR], 0, false));
}

#[test]
fn nodes_can_be_taken_again_before_they_are_passed() {
	let mut app = app();
	request_nodes(&mut app, &[*HOUSE]);
	settle(&mut app);
	source(&mut app).entries.get_mut(&*HOUSE).unwrap().bounds = NonZeroRegion::new(IVec3::ZERO, UVec3::splat(45)).unwrap();
	hold_back(&mut app, *HOUSE);
	store(&mut app).set_transform(*HOUSE, Transform::from_xyz(50.0, 0.0, 0.0));
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	give_back(&mut app, *HOUSE);
	settle(&mut app); // the store takes it again for the edit
	assert_given(&mut app, &[*HOUSE]);
	assert_eq!((x(&app, *HOUSE), bounds(&app, *HOUSE)), (10.0, (0, 30)));
	source(&mut app).slow.clear();
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	assert_eq!((x(&app, *HOUSE), bounds(&app, *HOUSE)), (50.0, (0, 45)));
}

fn fail(app: &mut App, id: SceneNodeId) {
	let param_id = source(app).readers.remove(&id).and_then(|reader| reader.param_id);
	let given = source(app).passing.extract_if(.., |given| given.id == id).next();
	let param_id = param_id.or(given.map(|given| given.param_id)).unwrap();
	let entity = app.world_mut().query_filtered::<Entity, With<TestSource>>().single(app.world()).unwrap();
	app.world_mut().run_system_once(move |mut failer: simple_api::DataFailer<SceneNodeData>| {
		failer.fail(entity, &[simple_api::FailArgs { param_id, earliest: None }]);
	}).unwrap();
}

#[test]
fn nodes_are_edited_when_the_previous_owner_fails() {
	let mut app = app();
	load(&mut app, &[(0, 100, 0)]);
	hold_back(&mut app, *HOUSE);
	store(&mut app).set_transform(*HOUSE, Transform::from_xyz(50.0, 0.0, 0.0));
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	assert_eq!(x(&app, *HOUSE), 10.0);
	fail(&mut app, *HOUSE);
	settle(&mut app);
	assert_eq!((x(&app, *HOUSE), loaded(&mut app)), (50.0, vec![*HOUSE, *DOOR]));
	assert_eq!(stored(&mut app, *HOUSE).unwrap().0, DirtyState::UpToDate);
}

#[test]
fn nodes_are_edited_when_the_previous_owner_fails_after_they_were_unloaded() {
	let mut app = app();
	load(&mut app, &[(0, 100, 0)]);
	hold_back(&mut app, *HOUSE);
	store(&mut app).set_transform(*HOUSE, Transform::from_xyz(50.0, 0.0, 0.0));
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	assert_eq!(load(&mut app, &[]), []);
	fail(&mut app, *HOUSE);
	assert_eq!(load(&mut app, &[(0, 100, 0)]), [*HOUSE, *DOOR]);
	assert_eq!(x(&app, *HOUSE), 50.0);
}

#[test]
fn nodes_can_be_taken_again_when_the_previous_owner_fails() {
	let mut app = app();
	load(&mut app, &[(0, 100, 0)]);
	hold_back(&mut app, *HOUSE);
	store(&mut app).set_transform(*HOUSE, Transform::from_xyz(50.0, 0.0, 0.0));
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	give_back(&mut app, *HOUSE);
	app.update();
	fail(&mut app, *HOUSE);
	source(&mut app).slow.clear(); // it gets the node from the store, and can pass that
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	assert_eq!((x(&app, *HOUSE), stored(&mut app, *HOUSE).unwrap().0), (50.0, DirtyState::UpToDate));
}

/// The door was in the house, now the house is in the door.
fn swap_house_and_door(app: &mut App) {
	load(app, &[(0, 100, 0)]);
	hold_back(app, *HOUSE);
	hold_back(app, *DOOR);
	let mut changed = source(app);
	changed.entries.insert(*HOUSE, entry(Some(*DOOR), 5.0, 30, false));
	changed.entries.insert(*DOOR, entry(None, 15.0, 40, false));
	changed.children.extend([(*WEST, vec![*DOOR]), (*DOOR, vec![*HOUSE]), (*HOUSE, vec![])]);
	store(app).set_transform(*DOOR, Transform::from_xyz(50.0, 0.0, 0.0));
	settle(app);
	assert_given(app, &[*HOUSE, *DOOR]);
}

/// For a moment each of them is in the other one.
#[test]
fn taken_nodes_can_be_passed_one_after_the_other() {
	let mut app = app();
	swap_house_and_door(&mut app);
	source(&mut app).slow.remove(&*HOUSE);
	settle(&mut app);
	source(&mut app).slow.clear();
	settle(&mut app);
	assert_eq!((world_x(&app, *DOOR), world_x(&app, *HOUSE), bounds(&app, *DOOR)), (50.0, 55.0, (0, 40)));
	assert_eq!(parent(&app, *HOUSE), node(&app, *DOOR));
}

#[test]
fn nodes_are_not_inside_of_themselves_when_the_previous_owner_fails() {
	let pass = |app: &mut App, id| { source(app).slow.remove(&id); };
	for (passed, failed, house_x) in [(*HOUSE, *DOOR, 55.0), (*DOOR, *HOUSE, 10.0)] {
		for fails_first in [false, true] {
			let mut app = app();
			swap_house_and_door(&mut app);
			if fails_first { fail(&mut app, failed) } else { pass(&mut app, passed) }
			settle(&mut app);
			if fails_first { pass(&mut app, passed) } else { fail(&mut app, failed) }
			settle(&mut app);
			assert_eq!(loaded(&mut app), [*HOUSE, *DOOR]);
			assert_eq!([*HOUSE, *DOOR].map(|id| world_x(&app, id)), [house_x, 50.0]);
			let house_parent = if failed == *DOOR { node(&app, *DOOR) } else { None };
			assert_eq!([*HOUSE, *DOOR].map(|id| parent(&app, id)), [house_parent, None]);
		}
	}
}

#[test]
fn nodes_stay_loaded_when_their_source_fails() {
	let mut app = app();
	load(&mut app, &[(150, 5, 0)]);
	let tree = node(&app, *TREE);
	hold_back(&mut app, *TREE);
	settle(&mut app);
	fail(&mut app, *TREE);
	settle(&mut app);
	assert_eq!((node(&app, *TREE), loaded(&mut app)), (tree, vec![*TREE]));
	// It is requested again, and the source has it now
	source(&mut app).slow.clear();
	source(&mut app).change(*TREE, SceneNodeDiff::Transform(Transform::from_xyz(152.0, 0.0, 0.0)));
	settle(&mut app);
	assert_eq!((node(&app, *TREE), x(&app, *TREE)), (tree, 152.0));
}

#[test]
fn nodes_are_requested_again_after_their_source_failed() {
	let mut app = app();
	source(&mut app).slow = [*TREE].into();
	assert_eq!(load(&mut app, &[(0, 200, 0)]), [*HOUSE, *DOOR]);
	fail(&mut app, *TREE);
	source(&mut app).slow.clear();
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*HOUSE, *DOOR, *TREE]);

	// Also by the store, for the bounds of the house
	store(&mut app).set_transform(*HOUSE, Transform::from_xyz(20.0, 0.0, 0.0));
	settle(&mut app);
	hold_back(&mut app, *DOOR);
	settle(&mut app);
	fail(&mut app, *DOOR);
	source(&mut app).slow.clear();
	source(&mut app).entries.get_mut(&*DOOR).unwrap().bounds = NonZeroRegion::new(IVec3::ZERO, UVec3::splat(70)).unwrap();
	settle(&mut app);
	assert_eq!(bounds(&app, *HOUSE), (0, 75));
}

#[test]
fn particular_nodes_are_edited() {
	let mut app = app();
	request_nodes(&mut app, &[*TREE]);
	settle(&mut app);
	for x in [160.0, 170.0] {
		store(&mut app).set_transform(*TREE, Transform::from_xyz(x, 0.0, 0.0));
		settle(&mut app);
		assert_eq!((world_x(&app, *TREE), stored(&mut app, *TREE).unwrap().0), (x, DirtyState::UpToDate));
	}
}

#[test]
fn children_passed_after_the_node_was_given_are_dirty() {
	let mut app = app();
	app.register_component_as::<dyn streaming_api::RequesterAPI<SceneChildrenData>, ChildrenReader>();
	load(&mut app, &[(10, 1, 0)]);
	source(&mut app).slow = [*DOOR].into();
	store(&mut app).set_transform(*HOUSE, Transform::from_xyz(50.0, 0.0, 0.0));
	settle(&mut app);
	assert_given(&mut app, &[]);
	source(&mut app).slow_children = true;
	let reader = read_children(&mut app, *HOUSE, DirtyState::UpToDate);
	source(&mut app).slow.clear();
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	source(&mut app).slow_children = false;
	settle(&mut app);
	assert_eq!(read_result(&app, reader), (vec![*DOOR], 0, true));
}

#[test]
fn unloaded_nodes_are_not_listed_until_they_are_split() {
	let mut app = app();
	app.register_component_as::<dyn streaming_api::RequesterAPI<SceneNodesData>, ListReader>();
	load(&mut app, &[(0, 10, 0), (1000, 60, 40)]);
	source(&mut app).slow_children = true;
	let reader = read_list(&mut app, (0, 10, 0));
	store(&mut app).set_transform(*PLANET, Transform::IDENTITY);
	settle(&mut app);
	source(&mut app).slow_children = false;
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*PLANET, *CITY, *TOWER]);
	assert!(!app.world().get::<ListReader>(reader).unwrap().ever_listed.contains(&*SURFACE));
}

#[test]
fn readers_do_not_disturb_each_other() {
	let mut app = app();
	app.register_component_as::<dyn simple_api::RequesterAPI<SceneNodeData>, Reader>();
	let [reader, other] = [(); 2].map(|_| app.world_mut().spawn(Reader::default()).id());
	read(&mut app, reader, *TREE, DirtyState::UpToDate);
	settle(&mut app);
	source(&mut app).diffs.push((*TREE, None));
	settle(&mut app);
	let param_id = read(&mut app, other, *TREE, DirtyState::UpToDate);
	cancel_read(&mut app, other, param_id);
	source(&mut app).diffs.push((*TREE, None));
	settle(&mut app);
	assert_eq!(app.world().get::<Reader>(reader).unwrap().dirtied, 2);
}

#[test]
fn only_diffs_that_were_applied_are_dropped() {
	let mut app = app();
	app.register_component_as::<dyn simple_api::RequesterAPI<SceneNodeData>, Reader>();
	let reader = app.world_mut().spawn(Reader::default()).id();
	read(&mut app, reader, *TREE, DirtyState::UpToDate);
	settle(&mut app);
	let to = |x| SceneNodeDiff::Transform(Transform::from_xyz(x, 0.0, 0.0));
	source(&mut app).change(*TREE, to(151.0));
	app.update();
	let tick = app.world().resource::<StateTick>().current_tick();
	source(&mut app).change(*TREE, to(152.0));
	source(&mut app).diffs.push((*TREE, None));
	source(&mut app).change(*TREE, to(153.0));
	app.update();
	read(&mut app, reader, *TREE, DirtyState::Dirty { tick });
	settle(&mut app);
	let (dirty_state, tree) = stored(&mut app, *TREE).unwrap();
	assert_eq!((dirty_state, tree.unwrap().transform.translation.x), (DirtyState::Dirty { tick }, 152.0));
}

/// Random edits and requests, compared with what the scene should be then.
#[test]
fn random_edits() {
	std::thread::scope(|scope| {
		for seed in 1..=30 { scope.spawn(move || edit_randomly(seed)); }
	});
}

fn edit_randomly(seed: u64) {
	let loaded_ids = [*HOUSE, *DOOR, *TREE, *PLANET, *CITY, *TOWER, *LAKE];
	let mut random = seed.wrapping_mul(0x9E3779B97F4A7C15);
	let mut next = |max: u64| {
		random ^= random << 13;
		random ^= random >> 7;
		random ^= random << 17;
		(random % max) as usize
	};
	let mut app = app();
	app.register_component_as::<dyn simple_api::RequesterAPI<SceneNodeData>, Reader>();
	let reader = app.world_mut().spawn(Reader::default()).id();
	let mut read_params: HashMap<SceneNodeId, ParamId> = HashMap::new();
	let mut other_loaders: Vec<(Entity, (i32, u32, u32))> = Vec::new();
	let mut scene = source(&mut app).entries.clone();
	scene.retain(|id, _| loaded_ids.contains(id));
	for step in 0..25 {
		let id = loaded_ids[next(7)];
		let transform = Transform::from_xyz(next(1200) as f32, 0.0, 0.0);
		let ancestors = |scene: &HashMap<SceneNodeId, SceneNodeEntry>, id| {
			std::iter::successors(Some(id), |id| scene.get(id)?.parent).collect::<Vec<_>>()
		};
		let is_alive = |scene: &HashMap<SceneNodeId, SceneNodeEntry>, id| ancestors(scene, id).iter().all(|id| scene.contains_key(id));
		match next(10) {
			0..5 => {
				store(&mut app).set_transform(id, transform);
				if is_alive(&scene, id) { scene.get_mut(&id).unwrap().transform = transform; }
			}
			5..9 => {
				let parent = [None, Some(loaded_ids[next(7)])][next(2)];
				store(&mut app).change_parent(id, parent, transform);
				if is_alive(&scene, id) && parent.is_none_or(|parent| is_alive(&scene, parent) && !ancestors(&scene, parent).contains(&id)) {
					(scene.get_mut(&id).unwrap().parent, scene.get_mut(&id).unwrap().transform) = (parent, transform);
				}
			}
			_ => {
				store(&mut app).delete(id);
				if is_alive(&scene, id) { scene.remove(&id); }
			}
		}
		source(&mut app).slow.clear();
		for _ in 0..next(3) { hold_back(&mut app, loaded_ids[next(7)]); }
		if next(3) == 0 {
			let id = loaded_ids[next(7)];
			let param_id = read(&mut app, reader, id, DirtyState::UpToDate);
			read_params.insert(id, param_id);
		} else if next(3) == 0 {
			let cancels: Vec<_> = read_params.drain().map(|(_, param_id)| simple_api::CancelArgs { param_id, latest: DirtyState::UpToDate, oldest: None }).collect();
			app.world_mut().run_system_once(move |mut requester: simple_api::Requester<SceneNodeData>| requester.cancel(reader, &cancels)).unwrap();
		}
		if next(3) == 0 { continue; }
		let mut random_request = || (next(1300) as i32, 1 + next(400) as u32, [0, 0, 20, 45, 200][next(5)]);
		let mut requests: Vec<_> = (0..step % 4).map(|_| random_request()).collect();
		request(&mut app, &requests);
		if step % 3 == 0 {
			let request = random_request();
			other_loaders.push((spawn_other_loader(&mut app, request), request));
		} else if next(3) == 0 && let Some((loader, _)) = other_loaders.pop() {
			app.world_mut().despawn(loader);
		}
		requests.extend(other_loaders.iter().map(|&(_, request)| request));
		for _ in 0..next(4) { app.update(); }
		if next(2) == 0 { continue; }
		source(&mut app).slow.clear();
		for _ in 0..80 { app.update(); }

		// From where to where the nodes are, in the world
		let mut ranges: HashMap<SceneNodeId, (i32, i32)> = HashMap::new();
		for &id in scene.keys().filter(|&&id| is_alive(&scene, id)) {
			let ancestors = ancestors(&scene, id);
			let start: f32 = ancestors.iter().map(|id| scene[id].transform.translation.x).sum();
			let (start, end) = (start as i32, start as i32 + scene[&id].bounds.size().x as i32);
			for id in ancestors {
				let range = ranges.entry(id).or_insert((start, end));
				*range = (range.0.min(start), range.1.max(end));
			}
		}
		let overlaps = |(min, max): (i32, i32), &(x, size, _): &(i32, u32, u32)| min < x + size as i32 && max > x;
		let mut unloaded = Vec::new();
		for id in loaded(&mut app) {
			let range = (world_x(&app, id) as i32 + bounds(&app, id).0, world_x(&app, id) as i32 + bounds(&app, id).1);
			assert!(requests.iter().any(|request| overlaps(range, request)), "{seed} {step} {id:?} is not needed");
			if app.world().get::<UnloadedNode>(node(&app, id).unwrap()).is_some() {
				assert!(requests.iter().all(|request| !overlaps(range, request) || (range.1 - range.0) as u32 <= request.2), "{seed} {step} {id:?} is too large");
				assert!(app.world().get::<Children>(node(&app, id).unwrap()).is_none());
				unloaded.push(range);
				continue;
			}
			let entry = scene.get(&id).unwrap_or_else(|| panic!("{seed} {step} {id:?} was deleted"));
			assert_eq!((parent(&app, id), x(&app, id)), (entry.parent.map(|parent| node(&app, parent).unwrap()), entry.transform.translation.x), "{seed} {step} {id:?}");
			assert!(range.0 <= ranges[&id].0 && range.1 >= ranges[&id].1, "{seed} {step} {id:?} {range:?} {:?}", ranges[&id]);
			let dirty_state = stored(&mut app, id).map(|(dirty_state, _)| dirty_state);
			assert_eq!(dirty_state, Some(DirtyState::UpToDate), "{seed} {step} {id:?}");
		}
		let mut of_loaders: Vec<SceneNodeId> = app.world_mut().query::<&LoaderNodes>().iter(app.world()).flat_map(LoaderNodes::iter).collect();
		of_loaders.sort();
		of_loaders.dedup();
		assert_eq!(of_loaders, loaded(&mut app), "{seed} {step}");
		for &id in read_params.keys().filter(|&&id| is_alive(&scene, id)) {
			let Some((dirty_state, data)) = stored(&mut app, id) else { panic!("{seed} {step} {id:?} is requested") };
			let data = data.map(|entry| (entry.parent, entry.transform));
			assert!(dirty_state != DirtyState::UpToDate || data == Some((scene[&id].parent, scene[&id].transform)), "{seed} {step} {id:?} {data:?}");
		}
		for (id, &range) in &ranges {
			let is_unloaded = unloaded.iter().any(|unloaded| unloaded.0 <= range.0 && unloaded.1 >= range.1);
			assert!(node(&app, *id).is_some() || is_unloaded || !requests.iter().any(|request| overlaps(range, request)), "{seed} {step} {id:?} is missing");
		}
	}
	assert!(source(&mut app).given.keys().all(|id| loaded_ids.contains(id)));
}

struct Mass;

#[derive(Component, Clone, Debug, PartialEq)]
struct MassComponent(SceneNodeId);

impl DataType for Mass {
	type Params = SceneNodeId;
	type Data = Option<MassComponent>;
	type Diff = ();
}

impl ComponentData for Mass {
	type Component = MassComponent;
}

async fn compute_mass(id: Params<SceneNodeId>, sender: SimpleSender<Mass>) {
	sender.pass(Some(MassComponent(*id)));
}

#[derive(Component)]
struct WantsMass;

#[test]
fn only_nodes_of_the_loader_that_wants_it_get_more_data() {
	let mut app = app();
	app.add_component_data::<Mass>().compute_simple::<Mass>().run(compute_mass);
	load(&mut app, &[(0, 200, 0)]);
	let region = NonZeroRegion::new(IVec3::ZERO, UVec3::splat(100)).unwrap();
	let loader = app.world_mut().spawn((WantsMass, SceneLoader { requests: vec![SceneNodeRequest { region, max_size: 0 }], ..default() })).id();
	settle(&mut app);
	let nodes = |app: &App, loader| {
		let mut nodes: Vec<_> = app.world().get::<LoaderNodes>(loader).unwrap().iter().collect();
		nodes.sort();
		nodes
	};
	assert_eq!((nodes(&app, loader), loaded(&mut app)), (vec![*HOUSE, *DOOR], vec![*HOUSE, *DOOR, *TREE]));
	for id in nodes(&app, loader) {
		let entity = node(&app, id).unwrap();
		app.world_mut().commands().entity(entity).want::<Mass>(id);
	}
	for _ in 0..100 {
		app.update();
		std::thread::sleep(std::time::Duration::from_millis(1));
	}
	let mass = |app: &App, id| app.world().get::<MassComponent>(node(app, id).unwrap()).cloned();
	assert_eq!([*HOUSE, *DOOR, *TREE].map(|id| mass(&app, id)), [Some(MassComponent(*HOUSE)), Some(MassComponent(*DOOR)), None]);
	app.world_mut().despawn(loader);
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*HOUSE, *DOOR, *TREE]);
}
