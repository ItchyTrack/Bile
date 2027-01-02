//! Human written unit tests. Stay away AI!

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
};

use bevy::prelude::*;

use crate::{
    BileDataPlugin,
    DataType,
    DirtiedTick,
    DirtyState,
    ParamId,
    ParamIdAllocator,
    cancel_range::CancelRange,
    simple::{fulfiller_api, requester_api, requester_api::RequesterParamId, storage::BileAddSimpleStorage},
};

struct IntDT;

impl DataType for IntDT {
    type Params = u32;
    type Data = u32;
    type Diff = i32;
}

struct RequesterRequest { requester_index: usize, params: u32, allowed_tick: DirtyState }
struct RequesterCancel { requester_index: usize, params: u32, range: CancelRange }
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
struct RequesterPassData { requester_index: usize, params: u32, dirty_state: DirtyState, data: u32 }
#[derive(Debug, PartialEq)]
struct RequesterDirty { requester_index: usize, params: u32, diff: Option<i32> }
#[derive(Debug, PartialEq)]
struct RequesterFail { requester_index: usize, params: u32, oldest: Option<DirtiedTick> }

struct Fuzzer {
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

impl Fuzzer {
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

	fn add_requester_request(&mut self, tick: u32, requester_index: usize, params: u32, allowed_tick: DirtyState) {
		self.requester_requests.entry(tick).or_default().push(RequesterRequest { requester_index, params, allowed_tick });
	}
	fn add_requester_cancel(&mut self, tick: u32, requester_index: usize, params: u32, range: CancelRange) {
		self.requester_cancels.entry(tick).or_default().push(RequesterCancel { requester_index, params, range });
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
	fn add_expected_requester_pass_data(&mut self, tick: u32, requester_index: usize, params: u32, dirty_state: DirtyState, data: u32) {
		self.expected_requester_passes.entry(tick).or_default().push(RequesterPassData { requester_index, params, dirty_state, data });
	}
	fn add_expected_requester_dirty(&mut self, tick: u32, requester_index: usize, params: u32, diff: Option<i32>) {
		self.expected_requester_dirties.entry(tick).or_default().push(RequesterDirty { requester_index, params, diff });
	}
	fn add_expected_requester_fail(&mut self, tick: u32, requester_index: usize, params: u32, oldest: Option<DirtiedTick>) {
		self.expected_requester_failures.entry(tick).or_default().push(RequesterFail { requester_index, params, oldest });
	}

	fn run(mut self) {
		fn check_item<T: std::fmt::Debug + PartialEq>(tick: u32, queue: &str, expected: &mut Vec<T>, item: T) {
			if let Some(index) = expected.iter().position(|candidate| candidate == &item) {
				expected.swap_remove(index);
			} else {
				panic!("tick {tick} unexpected {queue}: {item:?}");
			}
		}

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

		let mut requester_param_ids: Vec<ParamIdAllocator<u32>> = (0..self.requester_count).map(|_| default()).collect();
		let storage_param_ids: Arc<Mutex<HashMap<u32, ParamId>>> = default();
		let storage_params_by_id: Arc<Mutex<HashMap<ParamId, u32>>> = default();
		let pending_costs: Arc<Mutex<Vec<FulfillerCost>>> = default();
		let pending_expected_cost_requests: Arc<Mutex<(u32, Vec<FulfillerCostRequest>)>> = default();

		{
			let fulfillers = fulfillers.clone();
			let storage_param_ids = Arc::clone(&storage_param_ids);
			let storage_params_by_id = Arc::clone(&storage_params_by_id);
			let pending_costs = Arc::clone(&pending_costs);
			let pending_expected_cost_requests = Arc::clone(&pending_expected_cost_requests);
			app.add_systems(
				Update,
				(move |cost_requests: Res<fulfiller_api::CostRequests<IntDT>>, mut costs: Query<&mut fulfiller_api::Costs<IntDT>>| {
					let mut storage_param_ids = storage_param_ids.lock().unwrap();
					let mut storage_params_by_id = storage_params_by_id.lock().unwrap();
					let (tick, expected_cost_requests) = &mut *pending_expected_cost_requests.lock().unwrap();
					for cost_request in cost_requests.iter() {
						storage_param_ids.insert(cost_request.params, cost_request.param_id);
						storage_params_by_id.insert(cost_request.param_id, cost_request.params);
						check_item(*tick, "fulfiller_cost_requests", expected_cost_requests, FulfillerCostRequest { params: cost_request.params, allowed_tick: cost_request.allowed_tick });
					}
					for fulfiller_cost in pending_costs.lock().unwrap().drain(..) {
						costs.get_mut(fulfillers[fulfiller_cost.fulfiller_index]).unwrap().push(fulfiller_cost.cost);
					}
				})
				.in_set(fulfiller_api::DataSet::<IntDT>::RequestCosts),
			);
		}

		for tick in 0..=max_tick {
			*pending_expected_cost_requests.lock().unwrap() = (tick, self.expected_fulfiller_cost_requests.remove(&tick).unwrap_or_default());
			let world = app.world_mut();
			for requester_request in self.requester_requests.remove(&tick).unwrap_or_default() {
				let param_id = RequesterParamId(requester_param_ids[requester_request.requester_index].allocate_owned(requester_request.params).0);
				world.get_mut::<requester_api::Requests<IntDT>>(requesters[requester_request.requester_index]).unwrap().push(requester_api::RequestArgs {
					param_id,
					params: requester_request.params,
					allowed_tick: requester_request.allowed_tick,
				});
			}
			for requester_cancel in self.requester_cancels.remove(&tick).unwrap_or_default() {
				let param_id = RequesterParamId(requester_param_ids[requester_cancel.requester_index].id(&requester_cancel.params).expect("unknown requester params"));
				world.get_mut::<requester_api::Cancels<IntDT>>(requesters[requester_cancel.requester_index]).unwrap().push(requester_api::CancelArgs { param_id, range: requester_cancel.range });
			}
			if let Some(costs) = self.fulfiller_costs.remove(&tick) {
				pending_costs.lock().unwrap().extend(costs);
			}
			for fulfiller_pass in self.fulfiller_passes.remove(&tick).unwrap_or_default() {
				let param_id = storage_param_ids.lock().unwrap()[&fulfiller_pass.params];
				world.get_mut::<fulfiller_api::Passes<IntDT>>(fulfillers[fulfiller_pass.fulfiller_index]).unwrap().push(fulfiller_api::PassDataArgs {
					param_id,
					dirty_state: fulfiller_pass.dirty_state,
					data: fulfiller_pass.data,
				});
			}
			for fulfiller_dirty in self.fulfiller_dirties.remove(&tick).unwrap_or_default() {
				let param_id = storage_param_ids.lock().unwrap()[&fulfiller_dirty.params];
				world.get_mut::<fulfiller_api::Dirties<IntDT>>(fulfillers[fulfiller_dirty.fulfiller_index]).unwrap().push(fulfiller_api::DirtyDataArgs { param_id, diff: fulfiller_dirty.diff });
			}
			for fulfiller_fail in self.fulfiller_failures.remove(&tick).unwrap_or_default() {
				let param_id = storage_param_ids.lock().unwrap()[&fulfiller_fail.params];
				world.get_mut::<fulfiller_api::Failures<IntDT>>(fulfillers[fulfiller_fail.fulfiller_index]).unwrap().push(fulfiller_api::FailArgs { param_id, oldest: fulfiller_fail.oldest });
			}

			app.update();
			assert!(pending_costs.lock().unwrap().is_empty(), "tick {tick}: unconsumed fulfiller costs");
			{
				let (_, expected_cost_requests) = &*pending_expected_cost_requests.lock().unwrap();
				assert!(expected_cost_requests.is_empty(), "tick {tick} missing fulfiller_cost_requests: {expected_cost_requests:?}");
			}

			let mut expected_fulfiller_requests = self.expected_fulfiller_requests.remove(&tick).unwrap_or_default();
			let mut expected_fulfiller_cancels = self.expected_fulfiller_cancels.remove(&tick).unwrap_or_default();
			let storage_params_by_id = storage_params_by_id.lock().unwrap();
			for (fulfiller_index, &fulfiller) in fulfillers.iter().enumerate() {
				let world = app.world_mut();
				for request in world.get_mut::<fulfiller_api::Requests<IntDT>>(fulfiller).unwrap().drain(..) {
					check_item(tick, "fulfiller_requests", &mut expected_fulfiller_requests, FulfillerRequest { fulfiller_index, params: request.params, allowed_tick: request.allowed_tick });
				}
				for cancel in world.get_mut::<fulfiller_api::Cancels<IntDT>>(fulfiller).unwrap().drain(..) {
					check_item(tick, "fulfiller_cancels", &mut expected_fulfiller_cancels, FulfillerCancel { fulfiller_index, params: storage_params_by_id[&cancel.param_id], range: cancel.range });
				}
			}
			// drop(storage_params_by_id);
			assert!(expected_fulfiller_requests.is_empty(), "tick {tick} missing fulfiller_requests: {expected_fulfiller_requests:?}");
			assert!(expected_fulfiller_cancels.is_empty(), "tick {tick} missing fulfiller_cancels: {expected_fulfiller_cancels:?}");

			let mut expected_requester_passes = self.expected_requester_passes.remove(&tick).unwrap_or_default();
			let mut expected_requester_dirties = self.expected_requester_dirties.remove(&tick).unwrap_or_default();
			let mut expected_requester_failures = self.expected_requester_failures.remove(&tick).unwrap_or_default();
			for (requester_index, &requester) in requesters.iter().enumerate() {
				let world = app.world_mut();
				let param_ids = &requester_param_ids[requester_index];
				for passed in world.get_mut::<requester_api::Passed<IntDT>>(requester).unwrap().drain(..) {
					check_item(tick, "requester_passes", &mut expected_requester_passes, RequesterPassData { requester_index, params: *param_ids.get(passed.param_id.0).unwrap(), dirty_state: passed.dirty_state, data: passed.data });
				}
				for dirtied in world.get_mut::<requester_api::Dirtied<IntDT>>(requester).unwrap().drain(..) {
					check_item(tick, "requester_dirties", &mut expected_requester_dirties, RequesterDirty { requester_index, params: *param_ids.get(dirtied.param_id.0).unwrap(), diff: dirtied.diff });
				}
				for failed in world.get_mut::<requester_api::Failed<IntDT>>(requester).unwrap().drain(..) {
					check_item(tick, "requester_failures", &mut expected_requester_failures, RequesterFail { requester_index, params: *param_ids.get(failed.param_id.0).unwrap(), oldest: failed.oldest });
				}
			}
			assert!(expected_requester_passes.is_empty(), "tick {tick} missing requester_passes: {expected_requester_passes:?}");
			assert!(expected_requester_dirties.is_empty(), "tick {tick} missing requester_dirties: {expected_requester_dirties:?}");
			assert!(expected_requester_failures.is_empty(), "tick {tick} missing requester_failures: {expected_requester_failures:?}");
		}
	}
}

#[test]
fn request_spam() {
	let mut fuzzer = Fuzzer::new(1, 1);
	fuzzer.add_requester_request(0, 0, 42, DirtyState::Dirty(DirtiedTick(10)));
	fuzzer.add_requester_request(0, 0, 42, DirtyState::Dirty(DirtiedTick(10)));
	fuzzer.add_requester_request(0, 0, 69, DirtyState::UpToDate);
	fuzzer.add_requester_request(0, 0, 0, DirtyState::Dirty(DirtiedTick(5)));
	fuzzer.add_requester_request(0, 0, 0, DirtyState::Dirty(DirtiedTick(10)));
	fuzzer.add_fulfiller_cost(0, 0, Some(0.5));
	fuzzer.add_fulfiller_cost(0, 0, Some(0.4));
	fuzzer.add_fulfiller_cost(0, 0, Some(0.3));
	fuzzer.add_fulfiller_cost(0, 0, Some(0.2));
	fuzzer.add_expected_fulfiller_cost_request(0, 42, DirtyState::Dirty(DirtiedTick(10)));
	fuzzer.add_expected_fulfiller_cost_request(0, 69, DirtyState::UpToDate);
	fuzzer.add_expected_fulfiller_cost_request(0, 0, DirtyState::Dirty(DirtiedTick(5)));
	fuzzer.add_expected_fulfiller_cost_request(0, 0, DirtyState::Dirty(DirtiedTick(10)));
	fuzzer.add_expected_fulfiller_request(0, 0, 42, DirtyState::Dirty(DirtiedTick(10)));
	fuzzer.add_expected_fulfiller_request(0, 0, 69, DirtyState::UpToDate);
	fuzzer.add_expected_fulfiller_request(0, 0, 0, DirtyState::Dirty(DirtiedTick(5)));
	fuzzer.add_expected_fulfiller_request(0, 0, 0, DirtyState::Dirty(DirtiedTick(10)));
	fuzzer.run();
}
