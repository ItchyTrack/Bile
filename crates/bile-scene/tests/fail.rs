//! What happens when a fulfiller can not provide data anymore, in each of the storages.

use bevy::{ecs::system::RunSystemOnce, prelude::*};
use bevy_trait_query::RegisterExt;
use bile_components::{AddComponentData, ComponentData, WantCommands};
use bile_data::{
	ArenaId, BileDataPlugin, DataType, DirtyState, ParamId, StateTick, cancel_range::CancelRange, setup::DirtiedTick, simple::{
		api::{
			CancelArgs, CostArgs, DataDirtier, DataFailer, DataPasser, DirtyDataArgs, FailArgs, FulfillerAPI, PassDataArgs, RequestArgs, Requester,
			RequesterAPI, SimpleFulfillerAPI, SimpleRequesterAPI, StoragePassDataArgs, StorageRequestArgs,
		},
		diff::{self, BileRegisterDiff, DiffApplyArgs, DiffApplyingNode, StorageDiffPassDataArgs},
		storage::BileAddSimpleStorage,
	},
};
use bile_scene::{SceneLoaderPlugin, SceneNodeData, SceneNodeId};
use smallvec::SmallVec;

const UP_TO_DATE: DirtyState = DirtyState::UpToDate;
const BEFORE: DirtyState = DirtyState::Dirty(DirtiedTick(5));

/// Provides the data if it has a cost.
#[derive(Component)]
struct Source {
	cost: Option<f32>,
	newest: DirtyState, // that it can provide
	requested: Vec<DirtyState>,
	param_id: Option<ParamId>, // of the last request
	canceled: usize,
}

impl<DT: DataType> SimpleFulfillerAPI<DT> for Source {
	fn cost(&self, requests: &[CostArgs<'_, DT>]) -> SmallVec<[Option<f32>; 4]> {
		requests.iter().map(|request| self.cost.filter(|_| request.allowed_tick <= self.newest)).collect()
	}
	fn request(&mut self, requests: &mut Vec<RequestArgs<DT>>) {
		self.param_id = requests.last().map(|request| request.param_id);
		self.requested.extend(requests.drain(..).map(|request| request.allowed_tick));
	}
	fn cancel(&mut self, cancels: &[CancelArgs]) { self.canceled += cancels.len(); }
}

#[derive(Component, Default)]
struct Reader {
	passed: Vec<DirtyState>,
	dirtied: Vec<DirtiedTick>,
	failed: Vec<Option<DirtiedTick>>,
}

impl<DT: DataType> SimpleRequesterAPI<DT> for Reader {
	fn pass_data(&mut self, passed: &[PassDataArgs<'_, DT>]) { self.passed.extend(passed.iter().map(|passed| passed.dirty_state)); }
	fn dirty_data(&mut self, dirtied: &[DirtyDataArgs<'_, DT>]) { self.dirtied.extend(dirtied.iter().map(|dirtied| dirtied.dirtied_tick)); }
	fn fail(&mut self, fails: &[FailArgs]) { self.failed.extend(fails.iter().map(|fail| fail.oldest)); }
}

/// Applies diffs when nothing else provides the data.
#[derive(Component, Default)]
struct Applier {
	busy: bool, // does not accept more
	last_applied_ticks: Vec<DirtiedTick>,
}

impl<DT: DataType> DiffApplyingNode<DT> for Applier {
	fn diff_cost(&self, requests: &[diff::CostArgs<'_, DT>]) -> SmallVec<[Option<f32>; 4]> { requests.iter().map(|_| (!self.busy).then_some(10.0)).collect() }
	fn apply(&mut self, requests: &mut Vec<DiffApplyArgs<DT>>) {
		self.last_applied_ticks.extend(requests.drain(..).map(|request| request.last_applied_tick));
	}
}

struct Test<DT: DataType> {
	app: App,
	params: DT::Params,
	param_id: Option<ParamId>,
	first: Entity, // the better source
	second: Entity,
}

impl<DT: DataType<Data: Default>> Test<DT> {
	fn new(params: DT::Params, add_storage: impl FnOnce(&mut App)) -> Self {
		let mut app = App::new();
		app.add_plugins(MinimalPlugins);
		add_storage(&mut app);
		app.register_component_as::<dyn FulfillerAPI<DT>, Source>().register_component_as::<dyn RequesterAPI<DT>, Reader>();
		for _ in 0..10 { app.update(); }
		let [first, second] = [1.0, 2.0].map(|cost| app.world_mut().spawn(Source { cost: Some(cost), newest: UP_TO_DATE, requested: Vec::new(), param_id: None, canceled: 0 }).id());
		Self { app, params, param_id: None, first, second }
	}

	fn request(&mut self, reader: Option<Entity>, allowed_tick: DirtyState) -> Entity {
		let reader = reader.unwrap_or_else(|| self.app.world_mut().spawn(Reader::default()).id());
		let params = self.params.clone();
		let param_id = self.app.world_mut().run_system_once(move |mut requester: Requester<DT>| {
			requester.request(reader, &[StorageRequestArgs { params: &params, allowed_tick }])[0].0
		}).unwrap();
		self.param_id = Some(param_id);
		reader
	}

	fn pass(&mut self, source: Entity, dirty_state: DirtyState) {
		let param_id = self.param_id.unwrap();
		self.app.world_mut().run_system_once(move |mut passer: DataPasser<DT>| {
			passer.pass_data(source, &mut vec![StoragePassDataArgs { param_id, dirty_state, data: default() }]);
		}).unwrap();
	}

	fn dirty(&mut self, dirtied_tick: DirtiedTick, diff: Option<DT::Diff>) {
		let param_id = self.param_id.unwrap();
		self.app.world_mut().run_system_once(move |mut dirtier: DataDirtier<DT>| {
			dirtier.mark_dirty(&[DirtyDataArgs { param_id, dirtied_tick, diff: diff.as_ref() }]);
		}).unwrap();
	}

	fn pass_diffs(&mut self, last_applied_tick: DirtiedTick) {
		let param_id = self.param_id.unwrap();
		self.app.world_mut().run_system_once(move |mut passer: diff::DataPasser<DT>| {
			passer.pass_data(&mut vec![StorageDiffPassDataArgs { param_id, last_applied_tick, data: default() }]);
		}).unwrap();
	}

	fn fail(&mut self, source: Entity, oldest: Option<DirtiedTick>) {
		let param_id = self.param_id.unwrap();
		self.app.world_mut().run_system_once(move |mut failer: DataFailer<DT>| failer.fail(source, &[FailArgs { param_id, oldest }])).unwrap();
	}

	fn set_cost(&mut self, source: Entity, cost: Option<f32>) { self.app.world_mut().get_mut::<Source>(source).unwrap().cost = cost; }

	fn source(&self, source: Entity) -> &Source { self.app.world().get(source).unwrap() }

	fn reader(&self, reader: Entity) -> &Reader { self.app.world().get(reader).unwrap() }
}

fn waiting_requests_go_to_another_fulfiller<DT: DataType<Data: Default>>(mut test: Test<DT>) {
	let (first, second) = (test.first, test.second);
	let reader = test.request(None, UP_TO_DATE);
	assert_eq!(test.source(first).requested, [UP_TO_DATE]);
	test.fail(first, None);
	assert_eq!((test.source(first).requested.len(), &test.source(second).requested[..]), (1, &[UP_TO_DATE][..]));
	test.pass(first, UP_TO_DATE); // does not provide it anymore
	assert!(test.reader(reader).passed.is_empty());
	test.pass(second, UP_TO_DATE);
	let Reader { passed, dirtied, failed } = test.reader(reader);
	assert_eq!((&passed[..], dirtied.len(), failed.len()), (&[UP_TO_DATE][..], 0, 0));
}

fn older_requests_do_not_fail<DT: DataType<Data: Default>>(mut test: Test<DT>) {
	let (first, second) = (test.first, test.second);
	let older = test.request(None, BEFORE);
	let newer = test.request(None, UP_TO_DATE);
	test.fail(first, Some(DirtiedTick(5)));
	assert_eq!(test.source(second).requested, [UP_TO_DATE]);
	test.pass(first, BEFORE);
	assert_eq!((&test.reader(older).passed[..], test.reader(newer).passed.len()), (&[BEFORE][..], 0));
	test.pass(second, UP_TO_DATE);
	assert_eq!(test.reader(newer).passed, [UP_TO_DATE]);
}

fn passed_data_gets_dirty<DT: DataType<Data: Default>>(mut test: Test<DT>) {
	let (first, second) = (test.first, test.second);
	let reader = test.request(None, UP_TO_DATE);
	test.pass(first, UP_TO_DATE);
	test.fail(first, Some(DirtiedTick(5)));
	test.fail(first, Some(DirtiedTick(5)));
	assert_eq!((&test.reader(reader).dirtied[..], test.source(second).requested.len()), (&[DirtiedTick(5)][..], 0));
	test.set_cost(first, None);
	test.request(Some(reader), BEFORE);
	assert_eq!(test.source(second).requested.len(), 0); // what was passed is still from before
	test.request(Some(reader), UP_TO_DATE);
	assert_eq!(test.source(second).requested, [UP_TO_DATE]);
	test.pass(second, UP_TO_DATE);
	test.fail(first, None); // is not where the data is from
	assert_eq!((&test.reader(reader).dirtied[..], &test.reader(reader).passed[..]), (&[DirtiedTick(5)][..], &[UP_TO_DATE; 2][..]));
	let tick = test.app.world().resource::<StateTick>().dirtied_tick();
	test.fail(second, None);
	assert_eq!(test.reader(reader).dirtied, [DirtiedTick(5), tick]);
}

/// The reader can have applied the diffs since then, but gets no more of them.
fn dirty_data_gets_dirty_again<DT: DataType<Data: Default>>(mut test: Test<DT>) {
	let reader = test.request(None, UP_TO_DATE);
	test.pass(test.first, UP_TO_DATE);
	test.dirty(DirtiedTick(4), None);
	test.fail(test.first, Some(DirtiedTick(5)));
	assert_eq!(test.reader(reader).dirtied, [DirtiedTick(4), DirtiedTick(5)]);
}

fn only_what_fails_is_requested_again<DT: DataType<Data: Default>>(mut test: Test<DT>) {
	let (first, second) = (test.first, test.second);
	let reader = test.request(None, BEFORE);
	test.set_cost(first, Some(3.0));
	test.request(Some(reader), UP_TO_DATE);
	assert_eq!([first, second].map(|source| &test.source(source).requested[..]), [&[BEFORE][..], &[UP_TO_DATE][..]]);
	test.fail(first, None);
	assert_eq!(test.source(second).requested, [UP_TO_DATE, BEFORE]);

	// Data from the other source is not dirtied
	test.request(Some(reader), BEFORE);
	test.pass(second, UP_TO_DATE);
	assert_eq!((test.reader(reader).passed.len(), test.reader(reader).dirtied.len()), (1, 0));
}

fn data_of_another_fulfiller_stays_clean<DT: DataType<Data: Default>>(mut test: Test<DT>) {
	let (first, second) = (test.first, test.second);
	let reader = test.request(None, UP_TO_DATE);
	test.set_cost(first, Some(3.0));
	test.request(Some(reader), BEFORE);
	test.pass(second, BEFORE);
	test.fail(first, Some(DirtiedTick(3)));
	assert_eq!((test.reader(reader).passed.len(), test.reader(reader).dirtied.len()), (1, 0));
	assert_eq!(test.source(second).requested, [BEFORE, UP_TO_DATE]);
}

fn only_requests_without_a_fulfiller_fail<DT: DataType<Data: Default>>(mut test: Test<DT>) {
	let (first, second) = (test.first, test.second);
	let newer = DirtyState::Dirty(DirtiedTick(6));
	test.app.world_mut().get_mut::<Source>(second).unwrap().newest = newer;
	let reader = test.request(None, newer);
	test.request(Some(reader), UP_TO_DATE);
	test.fail(first, Some(DirtiedTick(5)));
	assert_eq!((&test.reader(reader).failed[..], &test.source(second).requested[..]), (&[Some(DirtiedTick(6))][..], &[newer][..]));
	test.pass(second, newer);
	assert_eq!(test.reader(reader).passed, [newer]);
}

/// The newer one would have a fulfiller, but the requester can not know that the older one waits for it too.
fn nothing_waits_without_a_fulfiller<DT: DataType<Data: Default>>(mut test: Test<DT>) {
	let (first, second) = (test.first, test.second);
	let reader = test.request(None, BEFORE);
	test.set_cost(first, Some(3.0));
	test.request(Some(reader), DirtyState::Dirty(DirtiedTick(6)));
	test.set_cost(second, None);
	test.fail(first, None);
	assert_eq!(test.reader(reader).failed, [None]);
	assert_eq!(test.source(second).canceled, 1);
}

fn what_failed_is_canceled_for_readers_of_older_data<DT: DataType<Data: Default>>(mut test: Test<DT>) {
	let (first, second) = (test.first, test.second);
	let older = DirtyState::Dirty(DirtiedTick(3));
	let reader = test.request(None, older);
	test.pass(first, older);
	test.request(Some(reader), BEFORE);
	test.set_cost(first, Some(3.0));
	test.request(Some(reader), UP_TO_DATE);
	test.set_cost(second, None);
	test.fail(first, None);
	assert_eq!((&test.reader(reader).failed[..], test.source(second).canceled), (&[None][..], 1));
	test.set_cost(second, Some(1.0));
	test.request(Some(reader), UP_TO_DATE);
	assert_eq!(test.source(second).requested, [UP_TO_DATE; 2]);
}

fn the_earliest_failure_counts<DT: DataType<Data: Default>>(mut test: Test<DT>) {
	let (first, second) = (test.first, test.second);
	let reader = test.request(None, BEFORE);
	test.request(Some(reader), UP_TO_DATE);
	let param_id = test.param_id.unwrap();
	let fail = |test: &mut Test<DT>| {
		test.app.world_mut().run_system_once(move |mut failer: DataFailer<DT>| {
			failer.fail(first, &[Some(DirtiedTick(8)), Some(DirtiedTick(5))].map(|oldest| FailArgs { param_id, oldest }));
		}).unwrap();
	};
	fail(&mut test);
	assert_eq!(test.source(second).requested, [UP_TO_DATE]); // only once
	test.request(Some(reader), DirtyState::Dirty(DirtiedTick(9)));
	assert_eq!(test.source(first).requested.len(), 3);
	test.pass(first, DirtyState::Dirty(DirtiedTick(9)));
	fail(&mut test);
	assert_eq!(test.reader(reader).dirtied, [DirtiedTick(5)]);
}

fn fulfillers_do_not_wait_for_themselves<DT: DataType<Data: Default>>(mut test: Test<DT>) {
	let (first, second) = (test.first, test.second);
	test.app.world_mut().entity_mut(second).insert(Reader::default());
	test.request(Some(second), BEFORE);
	test.fail(first, None);
	assert_eq!((test.source(second).requested.len(), &test.reader(second).failed[..]), (0, &[None][..]));
	test.set_cost(first, None);
	test.request(Some(second), BEFORE); // it can still ask itself
	assert_eq!(test.source(second).requested, [BEFORE]);
}

/// The first one still owes the second one older data, that waits for it to pass newer data to the third one.
fn fulfillers_do_not_wait_for_each_other<DT: DataType<Data: Default>>(mut test: Test<DT>) {
	let (first, second) = (test.first, test.second);
	test.app.world_mut().entity_mut(second).insert(Reader::default());
	test.request(Some(second), BEFORE);
	test.set_cost(first, None);
	let third = test.app.world_mut().spawn((Source { cost: None, newest: UP_TO_DATE, requested: Vec::new(), param_id: None, canceled: 0 }, Reader::default())).id();
	test.request(Some(third), UP_TO_DATE);
	test.set_cost(second, None);
	test.set_cost(third, Some(1.0));
	test.fail(first, None);
	assert_eq!((test.source(third).requested.len(), &test.reader(second).failed[..]), (0, &[None][..]));
	assert_eq!(test.reader(third).failed, []);
}

/// The first one fails for both at once, and each of them could ask the other one.
fn fulfillers_that_fail_together_do_not_wait_for_each_other<DT: DataType<Data: Default>>(mut test: Test<DT>) {
	let (first, second) = (test.first, test.second);
	test.app.world_mut().entity_mut(second).insert(Reader::default());
	let third = test.app.world_mut().spawn((Source { cost: Some(3.0), newest: BEFORE, requested: Vec::new(), param_id: None, canceled: 0 }, Reader::default())).id();
	test.request(Some(second), BEFORE);
	test.request(Some(third), UP_TO_DATE);
	test.fail(first, None);
	assert_eq!((&test.source(second).requested[..], &test.source(third).requested[..]), (&[UP_TO_DATE][..], &[][..]));
	assert_eq!((&test.reader(second).failed[..], &test.reader(third).failed[..]), (&[None][..], &[][..]));
}

fn fulfillers_can_wait_for_newer_data_of_another_one<DT: DataType<Data: Default>>(mut test: Test<DT>) {
	let (first, second) = (test.first, test.second);
	test.app.world_mut().entity_mut(second).insert(Reader::default());
	test.set_cost(second, None);
	let third = test.app.world_mut().spawn(Source { cost: Some(0.0), newest: UP_TO_DATE, requested: Vec::new(), param_id: None, canceled: 0 }).id();
	test.request(Some(second), UP_TO_DATE);
	test.set_cost(third, None);
	test.set_cost(second, Some(2.0));
	let reader = test.request(None, BEFORE);
	test.fail(first, None);
	assert_eq!((test.source(third).requested.len(), &test.source(second).requested[..]), (1, &[BEFORE][..]));
	assert_eq!(test.reader(reader).failed, []);
}

fn data_stays_when_there_is_no_newer<DT: DataType<Data: Default>>(mut test: Test<DT>) {
	let (first, second) = (test.first, test.second);
	test.set_cost(second, None);
	let reader = test.request(None, UP_TO_DATE);
	test.pass(first, UP_TO_DATE);
	test.dirty(5, None);
	test.request(Some(reader), UP_TO_DATE);
	test.fail(first, None);
	assert_eq!(test.reader(reader).failed, [None]);
	test.set_cost(first, None);
	test.request(Some(reader), BEFORE); // would panic if it was not stored
}

fn requesters_fail_when_nothing_else_has_the_data<DT: DataType<Data: Default>>(mut test: Test<DT>) {
	let (first, second) = (test.first, test.second);
	test.set_cost(second, None);
	let reader = test.request(None, BEFORE);
	test.request(Some(reader), UP_TO_DATE);
	let older = test.request(None, BEFORE);
	test.fail(first, Some(5));
	assert_eq!((&test.reader(reader).failed[..], test.reader(older).failed.len()), (&[Some(DirtiedTick(5))][..], 0));
	test.pass(first, BEFORE);
	assert_eq!([reader, older].map(|reader| test.reader(reader).passed.len()), [1, 1]);

	test.request(Some(reader), UP_TO_DATE);
	test.fail(first, None);
	assert_eq!((&test.reader(reader).failed[..], test.reader(older).failed.len()), (&[Some(DirtiedTick(5)), None][..], 0));
	assert_eq!((test.source(second).requested.len(), test.source(first).canceled), (0, 0));
}

struct Number;

impl DataType for Number {
	type Params = u32;
	type Data = u32;
	type Diff = ();
}

struct Name;

#[derive(Component, Clone)]
struct NameComponent;

impl DataType for Name {
	type Params = u32;
	type Data = Option<NameComponent>;
	type Diff = ();
}

impl ComponentData for Name {
	type Component = NameComponent;
}

/// What fails for one reader does not cancel the diffs that are applied for another one.
fn diffs_are_applied_after_the_source_failed<DT: DataType<Data: Default, Diff = ()>>(mut test: Test<DT>) {
	let applier = test.app.world_mut().spawn(Applier::default()).id();
	test.set_cost(test.second, None);
	test.request(None, UP_TO_DATE);
	test.pass(test.first, UP_TO_DATE);
	test.dirty(4, Some(()));
	let [older, newer] = [BEFORE, UP_TO_DATE].map(|allowed_tick| test.request(None, allowed_tick));
	test.fail(test.first, None);
	assert_eq!((test.reader(older).failed.len(), &test.reader(newer).failed[..]), (0, &[None][..]));
	assert_eq!(test.app.world().get::<Applier>(applier).unwrap().last_applied_ticks, [DirtiedTick(4)]);
	test.pass_diffs(4);
	assert_eq!([older, newer].map(|reader| test.reader(reader).passed.len()), [1, 0]);
}

/// The applied diffs are also for the reader of older data, even if the one that they were requested for cancels.
fn applied_diffs_do_not_fail<DT: DataType<Data: Default, Diff = ()>>(mut test: Test<DT>) {
	let (first, second) = (test.first, test.second);
	let applier = test.app.world_mut().spawn(Applier::default()).id();
	test.request(None, UP_TO_DATE);
	test.pass(first, UP_TO_DATE);
	let param_id = test.param_id.unwrap();
	test.dirty(DirtiedTick(4), Some(()));
	test.set_cost(first, None);
	let older = test.request(None, BEFORE);
	test.set_cost(second, None);
	let newer = test.request(None, UP_TO_DATE);
	test.app.world_mut().get_mut::<Applier>(applier).unwrap().busy = true;
	test.fail(second, None);
	assert_eq!([older, newer].map(|reader| test.reader(reader).failed.len()), [0, 0]);
	test.app.world_mut().run_system_once(move |mut requester: Requester<DT>| {
		requester.cancel(newer, &[CancelArgs { param_id, range: CancelRange::ALL }]);
	}).unwrap();
	test.pass_diffs(4);
	assert_eq!([older, newer].map(|reader| test.reader(reader).passed.len()), [1, 0]);
}

/// The diffs are applied for a request of older data, or are not all that the data lacks.
fn applied_diffs_that_are_not_enough_fail<DT: DataType<Data: Default, Diff = ()>>(mut test: Test<DT>, applied_for: DirtyState, dirtied: Option<u64>) {
	let (first, second) = (test.first, test.second);
	let applier = test.app.world_mut().spawn(Applier::default()).id();
	test.request(None, UP_TO_DATE);
	test.pass(first, UP_TO_DATE);
	test.dirty(4, Some(()));
	test.set_cost(first, None);
	test.set_cost(second, None);
	test.request(None, applied_for);
	assert_eq!(test.app.world().get::<Applier>(applier).unwrap().last_applied_ticks, [4]);
	if let Some(dirtied_tick) = dirtied { test.dirty(dirtied_tick, None); }
	test.set_cost(second, Some(1.0));
	let reader = test.request(None, DirtyState::Dirty { tick: 7 });
	test.app.world_mut().get_mut::<Applier>(applier).unwrap().busy = true;
	test.fail(second, None);
	assert_eq!(test.reader(reader).failed, [None]);
}

/// The data gets dirty in the tick 10, also after the diffs are applied to it.
fn diffs_are_applied_to_data_that_failed<DT: DataType<Data: Default, Diff = ()>>(mut test: Test<DT>) {
	let (first, second) = (test.first, test.second);
	let applier = test.app.world_mut().spawn(Applier::default()).id();
	test.request(None, UP_TO_DATE);
	test.pass(first, UP_TO_DATE);
	test.dirty(4, Some(()));
	test.set_cost(first, None);
	test.set_cost(second, None);
	let [older, newer] = [BEFORE, UP_TO_DATE].map(|allowed_tick| test.request(None, allowed_tick));
	test.app.world_mut().get_mut::<Applier>(applier).unwrap().busy = true;
	test.fail(first, None);
	assert_eq!((test.reader(older).failed.len(), &test.reader(newer).failed[..]), (0, &[None][..]));
	test.pass_diffs(4);
	assert_eq!([older, newer].map(|reader| test.reader(reader).passed.len()), [1, 0]);
	assert!(test.reader(older).passed[0] >= BEFORE);
}

/// The data that lacks something later already, also if that has a diff.
fn applied_diffs_are_not_newer_than_the_failure<DT: DataType<Data: Default, Diff = ()>>(mut test: Test<DT>, later: Option<()>) {
	let first = test.first;
	test.app.world_mut().spawn(Applier::default());
	test.set_cost(test.second, None);
	let reader = test.request(None, UP_TO_DATE);
	test.pass(first, UP_TO_DATE);
	test.dirty(4, Some(()));
	test.set_cost(first, None);
	test.request(Some(reader), BEFORE);
	test.dirty(8, later);
	test.set_cost(first, Some(1.0));
	let newer = test.request(None, DirtyState::Dirty { tick: 7 });
	test.fail(first, Some(5));
	test.pass_diffs(4);
	assert_eq!((&test.reader(reader).passed[1..], test.reader(newer).passed.len()), (&[BEFORE][..], 0));
}

/// The data that is passed lacks the change in tick 8 that has no diff, whichever of the `dirtied` ticks was told first.
fn diffs_do_not_hide_what_has_no_diff<DT: DataType<Data: Default, Diff = ()>>(mut test: Test<DT>, dirtied: [u64; 2]) {
	let (first, second) = (test.first, test.second);
	let applier = test.app.world_mut().spawn(Applier::default()).id();
	test.request(None, UP_TO_DATE);
	test.pass(first, UP_TO_DATE);
	for dirtied_tick in dirtied { test.dirty(dirtied_tick, None); }
	test.set_cost(first, None);
	let newer = DirtyState::Dirty { tick: 8 };
	test.request(None, newer);
	test.dirty(8, Some(()));
	test.pass(second, newer);
	test.set_cost(second, Some(20.0)); // more than the diffs
	test.request(None, UP_TO_DATE);
	assert!(test.app.world().get::<Applier>(applier).unwrap().last_applied_ticks.is_empty());
	assert_eq!(test.source(second).requested, [newer, UP_TO_DATE]);
}

/// The data is passed dirty already, nothing told what it lacks.
fn diffs_are_not_applied_to_data_that_was_passed_dirty<DT: DataType<Data: Default, Diff = ()>>(mut test: Test<DT>) {
	let (first, second) = (test.first, test.second);
	let applier = test.app.world_mut().spawn(Applier::default()).id();
	test.request(None, BEFORE);
	test.pass(first, BEFORE);
	test.dirty(8, Some(()));
	test.set_cost(first, None);
	test.set_cost(second, Some(20.0)); // more than the diffs
	test.request(None, UP_TO_DATE);
	assert!(test.app.world().get::<Applier>(applier).unwrap().last_applied_ticks.is_empty());
	assert_eq!(test.source(second).requested, [UP_TO_DATE]);
}

/// The diff in tick 4 is told after the failure.
fn data_can_be_passed_after_a_late_diff<DT: DataType<Data: Default, Diff = ()>>(mut test: Test<DT>) {
	let (first, second) = (test.first, test.second);
	let reader = test.request(None, UP_TO_DATE);
	test.pass(first, UP_TO_DATE);
	test.set_cost(first, None);
	test.fail(first, Some(5));
	test.dirty(4, Some(()));
	test.request(Some(reader), BEFORE);
	test.pass(second, BEFORE);
	assert_eq!(test.reader(reader).passed, [UP_TO_DATE, BEFORE]);
}

#[test]
fn applied_diffs_do_not_fail_in_the_simple_storage() {
	applied_diffs_do_not_fail(Test::<Number>::new(1, |app| { app.add_plugins(BileDataPlugin).add_simple_storage::<Number>().register_diff_applier::<Number, Applier>(); }));
}

#[test]
fn applied_diffs_do_not_fail_in_the_component_storage() {
	applied_diffs_do_not_fail(Test::<Name>::new(1, |app| { app.add_plugins(BileDataPlugin).add_component_data::<Name>().register_diff_applier::<Name, Applier>(); }));
}

#[test]
fn applied_diffs_that_are_not_enough_fail_in_the_simple_storage() {
	for (applied_for, dirtied) in [(BEFORE, None), (UP_TO_DATE, Some(6))] {
		let test = Test::<Number>::new(1, |app| { app.add_plugins(BileDataPlugin).add_simple_storage::<Number>().register_diff_applier::<Number, Applier>(); });
		applied_diffs_that_are_not_enough_fail(test, applied_for, dirtied);
	}
}

#[test]
fn applied_diffs_that_are_not_enough_fail_in_the_component_storage() {
	for (applied_for, dirtied) in [(BEFORE, None), (UP_TO_DATE, Some(6))] {
		let test = Test::<Name>::new(1, |app| { app.add_plugins(BileDataPlugin).add_component_data::<Name>().register_diff_applier::<Name, Applier>(); });
		applied_diffs_that_are_not_enough_fail(test, applied_for, dirtied);
	}
}

#[test]
fn applied_diffs_are_not_newer_than_the_failure_in_the_simple_storage() {
	for later in [None, Some(())] {
		let test = Test::<Number>::new(1, |app| { app.add_plugins(BileDataPlugin).add_simple_storage::<Number>().register_diff_applier::<Number, Applier>(); });
		applied_diffs_are_not_newer_than_the_failure(test, later);
	}
}

#[test]
fn diffs_do_not_hide_what_has_no_diff_in_the_simple_storage() {
	for dirtied in [[5, 8], [8, 5]] {
		let test = Test::<Number>::new(1, |app| { app.add_plugins(BileDataPlugin).add_simple_storage::<Number>().register_diff_applier::<Number, Applier>(); });
		diffs_do_not_hide_what_has_no_diff(test, dirtied);
	}
}

#[test]
fn diffs_are_not_applied_to_data_that_was_passed_dirty_in_the_simple_storage() {
	diffs_are_not_applied_to_data_that_was_passed_dirty(Test::<Number>::new(1, |app| { app.add_plugins(BileDataPlugin).add_simple_storage::<Number>().register_diff_applier::<Number, Applier>(); }));
}

#[test]
fn data_can_be_passed_after_a_late_diff_in_the_simple_storage() {
	data_can_be_passed_after_a_late_diff(Test::<Number>::new(1, |app| { app.add_plugins(BileDataPlugin).add_simple_storage::<Number>().register_diff_applier::<Number, Applier>(); }));
}

#[test]
fn diffs_are_applied_to_data_that_failed_in_the_simple_storage() {
	diffs_are_applied_to_data_that_failed(Test::<Number>::new(1, |app| { app.add_plugins(BileDataPlugin).add_simple_storage::<Number>().register_diff_applier::<Number, Applier>(); }));
}

#[test]
fn diffs_are_applied_after_the_source_failed_in_the_simple_storage() {
	diffs_are_applied_after_the_source_failed(Test::<Number>::new(1, |app| { app.add_plugins(BileDataPlugin).add_simple_storage::<Number>().register_diff_applier::<Number, Applier>(); }));
}

#[test]
fn applied_diffs_are_not_newer_than_the_failure_in_the_component_storage() {
	for later in [None, Some(())] {
		let test = Test::<Name>::new(1, |app| { app.add_plugins(BileDataPlugin).add_component_data::<Name>().register_diff_applier::<Name, Applier>(); });
		applied_diffs_are_not_newer_than_the_failure(test, later);
	}
}

#[test]
fn diffs_do_not_hide_what_has_no_diff_in_the_component_storage() {
	for dirtied in [[5, 8], [8, 5]] {
		let test = Test::<Name>::new(1, |app| { app.add_plugins(BileDataPlugin).add_component_data::<Name>().register_diff_applier::<Name, Applier>(); });
		diffs_do_not_hide_what_has_no_diff(test, dirtied);
	}
}

#[test]
fn diffs_are_not_applied_to_data_that_was_passed_dirty_in_the_component_storage() {
	diffs_are_not_applied_to_data_that_was_passed_dirty(Test::<Name>::new(1, |app| { app.add_plugins(BileDataPlugin).add_component_data::<Name>().register_diff_applier::<Name, Applier>(); }));
}

#[test]
fn data_can_be_passed_after_a_late_diff_in_the_component_storage() {
	data_can_be_passed_after_a_late_diff(Test::<Name>::new(1, |app| { app.add_plugins(BileDataPlugin).add_component_data::<Name>().register_diff_applier::<Name, Applier>(); }));
}

#[test]
fn diffs_are_applied_to_data_that_failed_in_the_component_storage() {
	diffs_are_applied_to_data_that_failed(Test::<Name>::new(1, |app| { app.add_plugins(BileDataPlugin).add_component_data::<Name>().register_diff_applier::<Name, Applier>(); }));
}

#[test]
fn diffs_are_applied_after_the_source_failed_in_the_component_storage() {
	diffs_are_applied_after_the_source_failed(Test::<Name>::new(1, |app| { app.add_plugins(BileDataPlugin).add_component_data::<Name>().register_diff_applier::<Name, Applier>(); }));
}

#[test]
fn components_are_forgotten_after_their_source_failed() {
	let mut test = Test::<Name>::new(1, |app| { app.add_plugins(BileDataPlugin).add_component_data::<Name>(); });
	let first = test.first;
	test.set_cost(test.second, None);
	let entity = test.app.world_mut().commands().spawn_empty().want::<Name>(1).id();
	test.app.update();
	test.param_id = test.source(first).param_id;
	test.fail(first, None);
	test.app.world_mut().despawn(entity);
	test.app.update();
	let previous = test.param_id;
	test.request(None, UP_TO_DATE);
	assert_ne!(test.param_id, previous);
}

#[test]
fn components_are_requested_again() {
	let mut test = Test::<Name>::new(1, |app| { app.add_plugins(BileDataPlugin).add_component_data::<Name>(); });
	let (first, second) = (test.first, test.second);
	test.set_cost(second, None);
	test.app.world_mut().commands().spawn_empty().want::<Name>(1);
	test.app.update();
	assert_eq!(test.source(first).requested.len(), 1);
	test.param_id = test.source(first).param_id;
	test.fail(first, None);
	test.app.update();
	assert_eq!(test.source(first).requested.len(), 2);
}

macro_rules! test_storages {
	($($test:ident),* $(,)?) => {
		mod simple_storage {
			use super::*;
			$(#[test] fn $test() { super::$test(Test::<Number>::new(1, |app| { app.add_plugins(BileDataPlugin).add_simple_storage::<Number>(); })); })*
		}
		mod component_storage {
			use super::*;
			$(#[test] fn $test() { super::$test(Test::<Name>::new(1, |app| { app.add_plugins(BileDataPlugin).add_component_data::<Name>(); })); })*
		}
		mod scene_storage {
			use super::*;
			$(#[test] fn $test() { super::$test(Test::<SceneNodeData>::new(SceneNodeId::from_parts(0, 1), |app| { app.add_plugins(SceneLoaderPlugin); })); })*
		}
	};
}

test_storages!(
	waiting_requests_go_to_another_fulfiller,
	older_requests_do_not_fail,
	passed_data_gets_dirty,
	dirty_data_gets_dirty_again,
	only_what_fails_is_requested_again,
	data_of_another_fulfiller_stays_clean,
	only_requests_without_a_fulfiller_fail,
	nothing_waits_without_a_fulfiller,
	what_failed_is_canceled_for_readers_of_older_data,
	the_earliest_failure_counts,
	fulfillers_do_not_wait_for_themselves,
	fulfillers_do_not_wait_for_each_other,
	fulfillers_that_fail_together_do_not_wait_for_each_other,
	fulfillers_can_wait_for_newer_data_of_another_one,
	data_stays_when_there_is_no_newer,
	requesters_fail_when_nothing_else_has_the_data,
);
