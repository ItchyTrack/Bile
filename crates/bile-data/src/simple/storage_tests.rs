//! Human written unit tests. Stay away AI!

use std::collections::{BTreeMap, HashMap};

use bevy::prelude::*;

use crate::{
    ArenaId,
    BileDataPlugin,
    DataType,
    DirtiedTick,
    DirtyState,
    ParamId,
    cancel_range::CancelRange,
    run_state_update,
    simple::{fulfiller_api, requester_api, requester_api::RequesterParamId, storage::BileAddSimpleStorage},
};

struct IntDT;

impl DataType for IntDT {
    type Params = u32;
    type Data = u32;
    type Diff = i32;
}

struct RequesterRequest { requester_index: usize, param_id: RequesterParamId, params: u32, allowed_tick: DirtyState }
struct RequesterCancel { requester_index: usize, param_id: RequesterParamId, range: CancelRange }
struct FulfillerCost { fulfiller_index: usize, cost: Option<f32> }
struct FulfillerPassData { fulfiller_index: usize, params: u32, dirty_state: DirtyState, data: u32 }
struct FulfillerDirty { fulfiller_index: usize, params: u32, diff: Option<i32> }
struct FulfillerFail { fulfiller_index: usize, params: u32, oldest: Option<DirtiedTick> }

#[derive(Debug, PartialEq)]
struct FulfillerCostRequest { params: u32, allowed_tick: DirtyState }
#[derive(Debug, PartialEq)]
struct FulfillerRequest { fulfiller_index: usize, params: u32, allowed_tick: DirtyState }
#[derive(Debug, PartialEq)]
struct FulfillerCancel { fulfiller_index: usize, params: u32, range: CancelRange }
#[derive(Debug, PartialEq)]
struct RequesterPassData { requester_index: usize, param_id: RequesterParamId, dirty_state: DirtyState, data: u32 }
#[derive(Debug, PartialEq)]
struct RequesterDirty { requester_index: usize, param_id: RequesterParamId, diff: Option<i32> }
#[derive(Debug, PartialEq)]
struct RequesterFail { requester_index: usize, param_id: RequesterParamId, oldest: Option<DirtiedTick> }

#[derive(Resource)]
struct TestCase {
	requester_count: usize,
	fulfiller_count: usize,
	requester_requests: BTreeMap<u32, Vec<RequesterRequest>>,
	requester_cancels: BTreeMap<u32, Vec<RequesterCancel>>,
	fulfiller_costs: BTreeMap<u32, Vec<FulfillerCost>>,
	fulfiller_passes: BTreeMap<u32, Vec<FulfillerPassData>>,
	fulfiller_dirties: BTreeMap<u32, Vec<FulfillerDirty>>,
	fulfiller_failures: BTreeMap<u32, Vec<FulfillerFail>>,
	expected_fulfiller_cost_requests: BTreeMap<u32, Vec<FulfillerCostRequest>>,
	expected_fulfiller_requests: BTreeMap<u32, Vec<FulfillerRequest>>,
	expected_fulfiller_cancels: BTreeMap<u32, Vec<FulfillerCancel>>,
	expected_requester_passes: BTreeMap<u32, Vec<RequesterPassData>>,
	expected_requester_dirties: BTreeMap<u32, Vec<RequesterDirty>>,
	expected_requester_failures: BTreeMap<u32, Vec<RequesterFail>>,
}

#[derive(Resource)]
struct TestState {
	tick: u32,
	requesters: Vec<Entity>,
	fulfillers: Vec<Entity>,
	storage_param_ids: HashMap<u32, ParamId>,
	storage_params_by_id: HashMap<ParamId, u32>,
}

fn push_inputs(
	mut test_case: ResMut<TestCase>,
	mut state: ResMut<TestState>,
	mut requester_requests: Query<&mut requester_api::Requests<IntDT>>,
	mut requester_cancels: Query<&mut requester_api::Cancels<IntDT>>,
	mut fulfiller_passes: Query<&mut fulfiller_api::Passes<IntDT>>,
	mut fulfiller_dirties: Query<&mut fulfiller_api::Dirties<IntDT>>,
	mut fulfiller_failures: Query<&mut fulfiller_api::Failures<IntDT>>,
) {
	let test_case = &mut *test_case;
	let state = &mut *state;
	let tick = state.tick;
	for requester_request in test_case.requester_requests.remove(&tick).unwrap_or_default() {
		requester_requests.get_mut(state.requesters[requester_request.requester_index]).unwrap().push(requester_api::RequestArgs {
			param_id: requester_request.param_id,
			params: requester_request.params,
			allowed_tick: requester_request.allowed_tick,
		});
	}
	for requester_cancel in test_case.requester_cancels.remove(&tick).unwrap_or_default() {
		requester_cancels.get_mut(state.requesters[requester_cancel.requester_index]).unwrap().push(requester_api::CancelArgs { param_id: requester_cancel.param_id, range: requester_cancel.range });
	}
	for fulfiller_pass in test_case.fulfiller_passes.remove(&tick).unwrap_or_default() {
		let param_id = state.storage_param_ids[&fulfiller_pass.params];
		fulfiller_passes.get_mut(state.fulfillers[fulfiller_pass.fulfiller_index]).unwrap().push(fulfiller_api::PassDataArgs {
			param_id,
			dirty_state: fulfiller_pass.dirty_state,
			data: fulfiller_pass.data,
		});
	}
	for fulfiller_dirty in test_case.fulfiller_dirties.remove(&tick).unwrap_or_default() {
		let param_id = state.storage_param_ids[&fulfiller_dirty.params];
		fulfiller_dirties.get_mut(state.fulfillers[fulfiller_dirty.fulfiller_index]).unwrap().push(fulfiller_api::DirtyDataArgs { param_id, diff: fulfiller_dirty.diff });
	}
	for fulfiller_fail in test_case.fulfiller_failures.remove(&tick).unwrap_or_default() {
		let param_id = state.storage_param_ids[&fulfiller_fail.params];
		fulfiller_failures.get_mut(state.fulfillers[fulfiller_fail.fulfiller_index]).unwrap().push(fulfiller_api::FailArgs { param_id, oldest: fulfiller_fail.oldest });
	}
}

fn handle_costs(
	mut test_case: ResMut<TestCase>,
	mut state: ResMut<TestState>,
	cost_requests: Res<fulfiller_api::CostRequests<IntDT>>,
	mut costs: Query<&mut fulfiller_api::Costs<IntDT>>,
) {
	let test_case = &mut *test_case;
	let state = &mut *state;
	let tick = state.tick;
	let mut expected = test_case.expected_fulfiller_cost_requests.remove(&tick).unwrap_or_default();
	for cost_request in cost_requests.iter() {
		state.storage_param_ids.insert(cost_request.params, cost_request.param_id);
		state.storage_params_by_id.insert(cost_request.param_id, cost_request.params);
		let item = FulfillerCostRequest { params: cost_request.params, allowed_tick: cost_request.allowed_tick };
		let index = expected.iter().position(|candidate| candidate == &item).expect("unexpected fulfiller_cost_requests");
		expected.swap_remove(index);
	}
	assert!(expected.is_empty(), "tick {tick} missing fulfiller_cost_requests: {expected:?}");
	for fulfiller_cost in test_case.fulfiller_costs.remove(&tick).unwrap_or_default() {
		costs.get_mut(state.fulfillers[fulfiller_cost.fulfiller_index]).unwrap().push(fulfiller_cost.cost);
	}
}

fn check_outputs(
	mut test_case: ResMut<TestCase>,
	mut state: ResMut<TestState>,
	mut fulfiller_requests: Query<&mut fulfiller_api::Requests<IntDT>>,
	mut fulfiller_cancels: Query<&mut fulfiller_api::Cancels<IntDT>>,
	mut requester_passed: Query<&mut requester_api::Passed<IntDT>>,
	mut requester_dirtied: Query<&mut requester_api::Dirtied<IntDT>>,
	mut requester_failed: Query<&mut requester_api::Failed<IntDT>>,
) {
	let test_case = &mut *test_case;
	let state = &mut *state;
	let tick = state.tick;

	let mut expected_fulfiller_requests = test_case.expected_fulfiller_requests.remove(&tick).unwrap_or_default();
	let mut expected_fulfiller_cancels = test_case.expected_fulfiller_cancels.remove(&tick).unwrap_or_default();
	for (fulfiller_index, &fulfiller) in state.fulfillers.iter().enumerate() {
		for request in fulfiller_requests.get_mut(fulfiller).unwrap().drain(..) {
			let item = FulfillerRequest { fulfiller_index, params: request.params, allowed_tick: request.allowed_tick };
			let index = expected_fulfiller_requests.iter().position(|candidate| candidate == &item).expect("unexpected fulfiller_requests");
			expected_fulfiller_requests.swap_remove(index);
		}
		for cancel in fulfiller_cancels.get_mut(fulfiller).unwrap().drain(..) {
			let item = FulfillerCancel { fulfiller_index, params: state.storage_params_by_id[&cancel.param_id], range: cancel.range };
			let index = expected_fulfiller_cancels.iter().position(|candidate| candidate == &item).expect("unexpected fulfiller_cancels");
			expected_fulfiller_cancels.swap_remove(index);
		}
	}
	assert!(expected_fulfiller_requests.is_empty(), "tick {tick} missing fulfiller_requests: {expected_fulfiller_requests:?}");
	assert!(expected_fulfiller_cancels.is_empty(), "tick {tick} missing fulfiller_cancels: {expected_fulfiller_cancels:?}");

	let mut expected_requester_passes = test_case.expected_requester_passes.remove(&tick).unwrap_or_default();
	let mut expected_requester_dirties = test_case.expected_requester_dirties.remove(&tick).unwrap_or_default();
	let mut expected_requester_failures = test_case.expected_requester_failures.remove(&tick).unwrap_or_default();
	for (requester_index, &requester) in state.requesters.iter().enumerate() {
		for passed in requester_passed.get_mut(requester).unwrap().drain(..) {
			let item = RequesterPassData { requester_index, param_id: passed.param_id, dirty_state: passed.dirty_state, data: passed.data };
			let index = expected_requester_passes.iter().position(|candidate| candidate == &item).expect("unexpected requester_passes");
			expected_requester_passes.swap_remove(index);
		}
		for dirtied in requester_dirtied.get_mut(requester).unwrap().drain(..) {
			let item = RequesterDirty { requester_index, param_id: dirtied.param_id, diff: dirtied.diff };
			let index = expected_requester_dirties.iter().position(|candidate| candidate == &item).expect("unexpected requester_dirties");
			expected_requester_dirties.swap_remove(index);
		}
		for failed in requester_failed.get_mut(requester).unwrap().drain(..) {
			let item = RequesterFail { requester_index, param_id: failed.param_id, oldest: failed.oldest };
			let index = expected_requester_failures.iter().position(|candidate| candidate == &item).expect("unexpected requester_failures");
			expected_requester_failures.swap_remove(index);
		}
	}
	assert!(expected_requester_passes.is_empty(), "tick {tick} missing requester_passes: {expected_requester_passes:?}");
	assert!(expected_requester_dirties.is_empty(), "tick {tick} missing requester_dirties: {expected_requester_dirties:?}");
	assert!(expected_requester_failures.is_empty(), "tick {tick} missing requester_failures: {expected_requester_failures:?}");

	state.tick += 1;
}

impl TestCase {
	fn new(requester_count: usize, fulfiller_count: usize) -> Self {
		Self {
			requester_count,
			fulfiller_count,
			requester_requests: BTreeMap::new(),
			requester_cancels: BTreeMap::new(),
			fulfiller_costs: BTreeMap::new(),
			fulfiller_passes: BTreeMap::new(),
			fulfiller_dirties: BTreeMap::new(),
			fulfiller_failures: BTreeMap::new(),
			expected_fulfiller_cost_requests: BTreeMap::new(),
			expected_fulfiller_requests: BTreeMap::new(),
			expected_fulfiller_cancels: BTreeMap::new(),
			expected_requester_passes: BTreeMap::new(),
			expected_requester_dirties: BTreeMap::new(),
			expected_requester_failures: BTreeMap::new(),
		}
	}

	fn add_requester_request(&mut self, tick: u32, requester_index: usize, param_id: RequesterParamId, params: u32, allowed_tick: DirtyState) {
		self.requester_requests.entry(tick).or_default().push(RequesterRequest { requester_index, param_id, params, allowed_tick });
	}
	fn add_requester_cancel(&mut self, tick: u32, requester_index: usize, param_id: RequesterParamId, range: CancelRange) {
		self.requester_cancels.entry(tick).or_default().push(RequesterCancel { requester_index, param_id, range });
	}
	fn add_fulfiller_cost(&mut self, tick: u32, fulfiller_index: usize, cost: Option<f32>) {
		self.fulfiller_costs.entry(tick).or_default().push(FulfillerCost { fulfiller_index, cost });
	}
	fn add_fulfiller_pass_data(&mut self, tick: u32, fulfiller_index: usize, params: u32, dirty_state: DirtyState, data: u32) {
		self.fulfiller_passes.entry(tick).or_default().push(FulfillerPassData { fulfiller_index, params, dirty_state, data });
	}
	fn add_fulfiller_dirty(&mut self, tick: u32, fulfiller_index: usize, params: u32, diff: Option<i32>) {
		self.fulfiller_dirties.entry(tick).or_default().push(FulfillerDirty { fulfiller_index, params, diff });
	}
	fn add_fulfiller_fail(&mut self, tick: u32, fulfiller_index: usize, params: u32, oldest: Option<DirtiedTick>) {
		self.fulfiller_failures.entry(tick).or_default().push(FulfillerFail { fulfiller_index, params, oldest });
	}

	fn add_expected_fulfiller_cost_request(&mut self, tick: u32, params: u32, allowed_tick: DirtyState) {
		self.expected_fulfiller_cost_requests.entry(tick).or_default().push(FulfillerCostRequest { params, allowed_tick });
	}
	fn add_expected_fulfiller_request(&mut self, tick: u32, fulfiller_index: usize, params: u32, allowed_tick: DirtyState) {
		self.expected_fulfiller_requests.entry(tick).or_default().push(FulfillerRequest { fulfiller_index, params, allowed_tick });
	}
	fn add_expected_fulfiller_cancel(&mut self, tick: u32, fulfiller_index: usize, params: u32, range: CancelRange) {
		self.expected_fulfiller_cancels.entry(tick).or_default().push(FulfillerCancel { fulfiller_index, params, range });
	}
	fn add_expected_requester_pass_data(&mut self, tick: u32, requester_index: usize, param_id: RequesterParamId, dirty_state: DirtyState, data: u32) {
		self.expected_requester_passes.entry(tick).or_default().push(RequesterPassData { requester_index, param_id, dirty_state, data });
	}
	fn add_expected_requester_dirty(&mut self, tick: u32, requester_index: usize, param_id: RequesterParamId, diff: Option<i32>) {
		self.expected_requester_dirties.entry(tick).or_default().push(RequesterDirty { requester_index, param_id, diff });
	}
	fn add_expected_requester_fail(&mut self, tick: u32, requester_index: usize, param_id: RequesterParamId, oldest: Option<DirtiedTick>) {
		self.expected_requester_failures.entry(tick).or_default().push(RequesterFail { requester_index, param_id, oldest });
	}

	fn run(self) {
		let Some(max_tick) = [
			self.requester_requests.last_key_value().map(|(&t, _)| t),
			self.requester_cancels.last_key_value().map(|(&t, _)| t),
			self.fulfiller_costs.last_key_value().map(|(&t, _)| t),
			self.fulfiller_passes.last_key_value().map(|(&t, _)| t),
			self.fulfiller_dirties.last_key_value().map(|(&t, _)| t),
			self.fulfiller_failures.last_key_value().map(|(&t, _)| t),
			self.expected_fulfiller_cost_requests.last_key_value().map(|(&t, _)| t),
			self.expected_fulfiller_requests.last_key_value().map(|(&t, _)| t),
			self.expected_fulfiller_cancels.last_key_value().map(|(&t, _)| t),
			self.expected_requester_passes.last_key_value().map(|(&t, _)| t),
			self.expected_requester_dirties.last_key_value().map(|(&t, _)| t),
			self.expected_requester_failures.last_key_value().map(|(&t, _)| t),
		]
		.into_iter()
		.flatten()
		.max()
		else {
			return;
		};

		let mut app = App::new();
		app.add_plugins(BileDataPlugin);
		app.add_simple_storage::<IntDT>();

		let world = app.world_mut();
		let requesters: Vec<Entity> = (0..self.requester_count)
			.map(|_| world.spawn((
				requester_api::Requests::<IntDT>::default(),
				requester_api::Cancels::<IntDT>::default(),
				requester_api::Passed::<IntDT>::default(),
				requester_api::Dirtied::<IntDT>::default(),
				requester_api::Failed::<IntDT>::default(),
			)).id())
			.collect();
		let fulfillers: Vec<Entity> = (0..self.fulfiller_count)
			.map(|_| world.spawn((
				fulfiller_api::Costs::<IntDT>::default(),
				fulfiller_api::Requests::<IntDT>::default(),
				fulfiller_api::Cancels::<IntDT>::default(),
				fulfiller_api::Passes::<IntDT>::default(),
				fulfiller_api::Dirties::<IntDT>::default(),
				fulfiller_api::Failures::<IntDT>::default(),
			)).id())
			.collect();

		app.insert_resource(self);
		app.insert_resource(TestState {
			tick: 0,
			requesters,
			fulfillers,
			storage_param_ids: HashMap::new(),
			storage_params_by_id: HashMap::new(),
		});
		app.add_systems(Update, push_inputs.before(run_state_update));
		app.add_systems(Update, handle_costs.in_set(fulfiller_api::DataSet::<IntDT>::RequestCosts));
		app.add_systems(Last, check_outputs);

		for _ in 0..=max_tick {
			app.update();
		}
	}
}

#[test]
fn request_spam() {
	let param_id_42 = RequesterParamId(ParamId::from_parts(0, 1));
	let param_id_69 = RequesterParamId(ParamId::from_parts(1, 1));
	let param_id_0 = RequesterParamId(ParamId::from_parts(2, 1));
	let mut test_case = TestCase::new(1, 1);
	test_case.add_requester_request(0, 0, param_id_42, 42, DirtyState::Dirty(DirtiedTick(10)));
	test_case.add_requester_request(0, 0, param_id_42, 42, DirtyState::Dirty(DirtiedTick(10)));
	test_case.add_requester_request(0, 0, param_id_69, 69, DirtyState::UpToDate);
	test_case.add_requester_request(0, 0, param_id_0, 0, DirtyState::Dirty(DirtiedTick(5)));
	test_case.add_requester_request(0, 0, param_id_0, 0, DirtyState::Dirty(DirtiedTick(10)));
	test_case.add_fulfiller_cost(0, 0, Some(0.5));
	test_case.add_fulfiller_cost(0, 0, Some(0.4));
	test_case.add_fulfiller_cost(0, 0, Some(0.3));
	test_case.add_fulfiller_cost(0, 0, Some(0.2));
	test_case.add_expected_fulfiller_cost_request(0, 42, DirtyState::Dirty(DirtiedTick(10)));
	test_case.add_expected_fulfiller_cost_request(0, 69, DirtyState::UpToDate);
	test_case.add_expected_fulfiller_cost_request(0, 0, DirtyState::Dirty(DirtiedTick(5)));
	test_case.add_expected_fulfiller_cost_request(0, 0, DirtyState::Dirty(DirtiedTick(10)));
	test_case.add_expected_fulfiller_request(0, 0, 42, DirtyState::Dirty(DirtiedTick(10)));
	test_case.add_expected_fulfiller_request(0, 0, 69, DirtyState::UpToDate);
	test_case.add_expected_fulfiller_request(0, 0, 0, DirtyState::Dirty(DirtiedTick(5)));
	test_case.add_expected_fulfiller_request(0, 0, 0, DirtyState::Dirty(DirtiedTick(10)));
	test_case.run();
}
