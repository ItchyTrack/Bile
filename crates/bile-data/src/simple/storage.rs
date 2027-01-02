//! In-memory storage for the simple API.
use bevy::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use small_map::FxSmallMap;
use smallvec::SmallVec;

use super::{diff, fulfiller_api as fulfiller, requester_api as requester};
use crate::{
	DataType, DirtyState, IdMap, ParamId, ParamIdAllocator, PropagateDirtySchedule, StateTick, cancel_range::{CancelRange, cancel_sorted}, simple::fulfiller_api::RequestArgs,
};

struct RequesterHolds {
	requester_param_id: requester::RequesterParamId,
	waiting_ticks: SmallVec<[DirtyState; 2]>,
	used_ticks: SmallVec<[DirtyState; 1]>,
}

impl RequesterHolds {
	fn mark_satisfied(&mut self, state: DirtyState) -> bool {
		if self.waiting_ticks.first().is_none_or(|&w| w > state) {
			return false;
		}
		let count = self.waiting_ticks.partition_point(|&w| w <= state);
		// A single answer may cover several independently cancellable holds.
		for tick in self.waiting_ticks.drain(..count) {
			if let Err(pos) = self.used_ticks.binary_search(&tick) {
				self.used_ticks.insert(pos, tick);
			}
		}
		true
	}
}

struct CachedData<DT: DataType> {
	data: DT::Data,
	dirty_state: DirtyState,
	fulfiller: Entity,
	diffs: diff::ParamDiffState<DT>,
}

struct ParamState<DT: DataType> {
	cached: Option<CachedData<DT>>,
	requesters: FxSmallMap<2, Entity, RequesterHolds>,
	fulfillers: FxSmallMap<2, Entity, SmallVec<[DirtyState; 2]>>,
}

impl<DT: DataType> Default for ParamState<DT> {
	fn default() -> Self { Self { cached: None, requesters: default(), fulfillers: default() } }
}

#[derive(Resource)]
pub struct Storage<DT: DataType> {
	param_ids: ParamIdAllocator<DT::Params>,
	param_states: IdMap<ParamId, ParamState<DT>>,
	requester_params: FxHashMap<Entity, IdMap<requester::RequesterParamId, ParamId>>,
	queued_cost_requests: FxHashSet<(ParamId, DirtyState)>,
	diff_cost_indices: Vec<usize>,
}

impl<DT: DataType> Default for Storage<DT> {
	fn default() -> Self {
		Self {
			param_ids: default(),
			param_states: default(),
			requester_params: default(),
			queued_cost_requests: default(),
			diff_cost_indices: default(),
		}
	}
}

impl<DT: DataType> Storage<DT> {
	pub fn get(&self, params: &DT::Params) -> Option<(DirtyState, DT::Data)> {
		let cached = self.param_states.get(self.param_ids.id(params)?)?.cached.as_ref()?;
		Some((cached.dirty_state, cached.data.clone()))
	}
}

fn cancels<DT: DataType>(
	mut storage: ResMut<Storage<DT>>,
	mut fulfiller_cancels: Query<&mut fulfiller::Cancels<DT>>,
	mut requester_cancels: Query<(Entity, &mut requester::Cancels<DT>)>,
) {
	let storage = &mut *storage;
	for (requester, mut cancels) in &mut requester_cancels {
		for requester::CancelArgs { param_id: requester_param_id, range } in cancels.drain(..) {
			let Some(requester_map) = storage.requester_params.get_mut(&requester) else { continue };
			let param_id = if range.is_all() { requester_map.remove(requester_param_id) } else { requester_map.get(requester_param_id).copied() };
			if requester_map.is_empty() {
				storage.requester_params.remove(&requester);
			}
			let Some(param_id) = param_id else { continue };
			let Some(param_state) = storage.param_states.get_mut(param_id) else { continue };
			// A failure may already have removed the last waiting hold.
			if let Some(holds) = param_state.requesters.get_mut(&requester) {
				holds.waiting_ticks.retain(|tick| !range.contains(*tick));
				holds.used_ticks.retain(|tick| !range.contains(*tick));
				if holds.waiting_ticks.is_empty() && holds.used_ticks.is_empty() {
					param_state.requesters.remove(&requester);
				}
			} else if !param_state.requesters.is_empty() {
				continue;
			}
			if param_state.requesters.is_empty() {
				for (&fulfiller, _) in param_state.fulfillers.iter() {
					if let Ok(mut cancels) = fulfiller_cancels.get_mut(fulfiller) {
						cancels.push(fulfiller::CancelArgs { param_id, range: CancelRange::ALL });
					}
				}
				storage.param_states.remove(param_id);
				storage.param_ids.remove(param_id);
				continue;
			}
			param_state.fulfillers.retain(|&fulfiller, waiting_ticks| {
				let keep = param_state.cached.as_ref().filter(|c| c.fulfiller == fulfiller).map(|c| c.dirty_state);
				let mut out_cancels = fulfiller_cancels.get_mut(fulfiller).ok();
				cancel_sorted(
					waiting_ticks,
					range,
					keep,
					|tick| !param_state.requesters.iter().any(|(_, holds)| holds.waiting_ticks.binary_search(&tick).is_ok()),
					|sub_range| {
						if let Some(cancels) = &mut out_cancels {
							cancels.push(fulfiller::CancelArgs { param_id, range: sub_range });
						}
					},
				);
				!waiting_ticks.is_empty() || keep.is_some()
			});
			if let Some(cached) = &mut param_state.cached {
				cached.diffs.cancel(|wanted| {
					range.contains(*wanted) && !param_state.requesters.iter().any(|(_, holds)| holds.waiting_ticks.first().is_some_and(|w| w <= wanted))
				});
			}
		}
	}
}

fn requests<DT: DataType>(
	mut storage: ResMut<Storage<DT>>,
	mut cost_requests: ResMut<fulfiller::CostRequests<DT>>,
	mut diff_cost_requests: ResMut<diff::CostRequests<DT>>,
	mut requester_passed: Query<&mut requester::Passed<DT>>,
	mut requester_requests: Query<(Entity, &mut requester::Requests<DT>)>,
) {
	let storage = &mut *storage;
	for (requester, mut requests) in &mut requester_requests {
		for requester::RequestArgs { param_id: requester_param_id, params, allowed_tick } in requests.drain(..) {
			let (param_id, _) = storage.param_ids.allocate(&params);
			storage.requester_params.entry(requester).or_default().insert(requester_param_id, param_id);
			let param_state = storage.param_states.get_or_default(param_id);
			if param_state.requesters.get(&requester).is_none() {
				param_state.requesters.insert(requester, RequesterHolds { requester_param_id, waiting_ticks: default(), used_ticks: default() });
			}
			let holds = param_state.requesters.get_mut(&requester).unwrap();
			if let Err(pos) = holds.waiting_ticks.binary_search(&allowed_tick) {
				holds.waiting_ticks.insert(pos, allowed_tick);
			}
			if let Some(cached) = &param_state.cached && holds.mark_satisfied(cached.dirty_state) {
				if let Ok(mut passed) = requester_passed.get_mut(requester) {
					passed.push(requester::PassDataArgs { param_id: requester_param_id, dirty_state: cached.dirty_state, data: cached.data.clone() });
				}
			} else if !param_state.fulfillers.iter().any(|(_, ticks)| ticks.binary_search(&allowed_tick).is_ok())
				&& storage.queued_cost_requests.insert((param_id, allowed_tick))
			{
				let cost_request = fulfiller::CostRequestArgs { param_id, params, allowed_tick };
				if let Some(cached) = &param_state.cached && let Some(candidate) = cached.diffs.candidate(&cost_request) {
					storage.diff_cost_indices.push(cost_requests.len());
					diff_cost_requests.push(candidate);
				}
				cost_requests.push(cost_request);
			}
		}
	}
}

fn passes<DT: DataType>(
	mut storage: ResMut<Storage<DT>>,
	mut fulfiller_passes: Query<(Entity, &mut fulfiller::Passes<DT>)>,
	mut diff_passes: Query<(Entity, &mut diff::Passes<DT>)>,
	mut requester_passed: Query<&mut requester::Passed<DT>>,
) {
	let storage = &mut *storage;
	let mut delivered_param_ids = Vec::new();
	for (fulfiller, mut passes) in &mut fulfiller_passes {
		for fulfiller::PassDataArgs { param_id, dirty_state, data } in passes.drain(..) {
			let Some(param_state) = storage.param_states.get_mut(param_id) else { continue };
			let Some(waiting_ticks) = param_state.fulfillers.get_mut(&fulfiller) else { continue };
			waiting_ticks.drain(..waiting_ticks.partition_point(|&w| w <= dirty_state));
			if let Some(cached) = &param_state.cached && cached.dirty_state >= dirty_state {
				if waiting_ticks.is_empty() && cached.fulfiller != fulfiller {
					param_state.fulfillers.remove(&fulfiller);
				}
				continue;
			}
			if let Some(cached) = &mut param_state.cached {
				if cached.fulfiller != fulfiller && param_state.fulfillers.get(&cached.fulfiller).is_some_and(SmallVec::is_empty) {
					param_state.fulfillers.remove(&cached.fulfiller);
				}
				cached.data = data;
				cached.dirty_state = dirty_state;
				cached.fulfiller = fulfiller;
				cached.diffs.rebase(dirty_state);
			} else {
				param_state.cached = Some(CachedData { data, dirty_state, fulfiller, diffs: default() });
			}
			delivered_param_ids.push(param_id);
		}
	}
	for (fulfiller, mut passes) in &mut diff_passes {
		for pass in passes.drain(..) {
			let Some(cached) = storage.param_states.get_mut(pass.param_id).and_then(|s| s.cached.as_mut()) else { continue };
			if let Some(dirty_state) = cached.diffs.accept_pass(fulfiller, pass.last_applied_tick, cached.dirty_state) {
				cached.data = pass.data;
				cached.dirty_state = dirty_state;
				delivered_param_ids.push(pass.param_id);
			}
		}
	}
	delivered_param_ids.sort_unstable();
	delivered_param_ids.dedup();
	for param_id in delivered_param_ids {
		let param_state = &mut storage.param_states[param_id];
		let cached = param_state.cached.as_ref().unwrap();
		// SmallMap exposes mutable values through retain. Keep every requester.
		param_state.requesters.retain(|&requester, holds| {
			if holds.mark_satisfied(cached.dirty_state) && let Ok(mut passed) = requester_passed.get_mut(requester) {
				passed.push(requester::PassDataArgs { param_id: holds.requester_param_id, dirty_state: cached.dirty_state, data: cached.data.clone() });
			}
			true
		});
	}
}

/// Invalidations and failures apply from the current tick onward. Storage does not retry failed requests;
/// it dirties any snapshot from the failed fulfiller and notifies affected waiting requesters.
fn dirty<DT: DataType>(
	mut storage: ResMut<Storage<DT>>,
	mut fulfiller_dirties: Query<&mut fulfiller::Dirties<DT>>,
	mut fulfiller_failures: Query<(Entity, &mut fulfiller::Failures<DT>)>,
	mut requester_dirtied: Query<&mut requester::Dirtied<DT>>,
	mut requester_failed: Query<&mut requester::Failed<DT>>,
	state_tick: Res<StateTick>,
) {
	let storage = &mut *storage;
	let dirtied_tick = state_tick.dirtied_tick();
	for mut dirties in &mut fulfiller_dirties {
		for fulfiller::DirtyDataArgs { param_id, mut diff } in dirties.drain(..) {
			let Some(param_state) = storage.param_states.get_mut(param_id) else { continue };
			if let Some(cached) = &mut param_state.cached {
				cached.dirty_state = cached.dirty_state.min(DirtyState::Dirty(dirtied_tick));
				cached.diffs.record_dirty(dirtied_tick, diff.as_ref());
			}
			let mut requesters = param_state.requesters.iter().peekable();
			while let Some((&requester, holds)) = requesters.next() {
				if let Ok(mut dirtied) = requester_dirtied.get_mut(requester) {
					let diff = if requesters.peek().is_none() { diff.take() } else { diff.clone() };
					dirtied.push(requester::DirtyDataArgs { param_id: holds.requester_param_id, diff });
				}
			}
		}
	}
	for (fulfiller, mut failures) in &mut fulfiller_failures {
		failures.sort_by_key(|failure| (failure.param_id, failure.oldest));
		failures.dedup_by_key(|failure| failure.param_id);
		for failure in failures.drain(..) {
			let param_id = failure.param_id;
			let Some(param_state) = storage.param_states.get_mut(param_id) else { continue };
			let Some(waiting_ticks) = param_state.fulfillers.get_mut(&fulfiller) else { continue };
			waiting_ticks.retain(|tick| !failure.oldest.is_none_or(|t| *tick > t));
			if waiting_ticks.is_empty() {
				param_state.fulfillers.remove(&fulfiller);
			}
			if let Some(cached) = &mut param_state.cached && cached.fulfiller == fulfiller
			{
				cached.dirty_state = cached.dirty_state.min(DirtyState::Dirty(dirtied_tick));
				cached.diffs.record_dirty(dirtied_tick, None);
				for (&requester, holds) in param_state.requesters.iter() {
					if let Ok(mut dirtied) = requester_dirtied.get_mut(requester) {
						dirtied.push(requester::DirtyDataArgs { param_id: holds.requester_param_id, diff: None });
					}
				}
			}
			let cached_diffs = param_state.cached.as_ref().map(|c| &c.diffs);
			let fulfillers = &param_state.fulfillers;
			param_state.requesters.retain(|&requester, holds| {
				let mut first_failed: Option<DirtyState> = None;
				holds.waiting_ticks.retain(|&mut w| {
					let in_flight = fulfillers.iter().any(|(_, ticks)| ticks.binary_search(&w).is_ok())
						|| cached_diffs.is_some_and(|diffs| diffs.is_in_flight(w));
					if failure.oldest.is_none_or(|t| w > t) && !in_flight {
						first_failed.get_or_insert(w);
						false
					} else {
						true
					}
				});
				if let Some(first_failed) = first_failed {
					let max_kept_below = holds
						.waiting_ticks
						.iter()
						.filter_map(|&w| match w {
							DirtyState::Dirty(t) if w < first_failed => Some(t),
							_ => None,
						})
						.max();
					let oldest = failure.oldest.max(max_kept_below);
					if let Ok(mut failed) = requester_failed.get_mut(requester) {
						failed.push(requester::FailArgs { param_id: holds.requester_param_id, oldest });
					}
				}
				!holds.waiting_ticks.is_empty() || !holds.used_ticks.is_empty()
			});
		}
	}
}

/// Drain bids in request order and move the winning request to the fulfiller.
fn dispatch<DT: DataType>(
	mut storage: ResMut<Storage<DT>>,
	mut cost_requests: ResMut<fulfiller::CostRequests<DT>>,
	mut diff_cost_requests: ResMut<diff::CostRequests<DT>>,
	mut fulfiller_costs: Query<(Entity, &mut fulfiller::Costs<DT>)>,
	mut diff_costs: Query<(Entity, &mut diff::Costs<DT>)>,
	mut fulfiller_requests: Query<&mut fulfiller::Requests<DT>>,
	mut diff_requests: Query<&mut diff::Requests<DT>>,
) {
	let storage = &mut *storage;
	for (_, costs) in &fulfiller_costs {
		assert_eq!(costs.len(), cost_requests.len(), "expected one cost per request for {}", std::any::type_name::<DT>());
	}
	for (_, costs) in &diff_costs {
		assert_eq!(costs.len(), diff_cost_requests.len(), "expected one cost per diff request");
	}

	storage.queued_cost_requests.clear();
	let mut diff_slots = storage.diff_cost_indices.drain(..).enumerate().peekable();
	let mut diff_candidates = diff_cost_requests.drain(..);
	for (i, cost_request) in cost_requests.drain(..).enumerate() {
		let diff_bid = diff_slots.next_if(|&(_, slot)| slot == i).map(|(pos, _)| (pos, diff_candidates.next().unwrap()));
		let (param_id, allowed_tick) = (cost_request.param_id, cost_request.allowed_tick);
		let Some(param_state) = storage.param_states.get_mut(param_id) else { continue };
		let best_fulfiller = fulfiller_costs
			.iter()
			.filter_map(|(fulfiller, costs)| Some((costs[i]?, fulfiller)))
			.min_by(|a, b| a.0.total_cmp(&b.0));
		if let Some((pos, candidate)) = diff_bid
			&& let Some((cost, fulfiller)) = diff_costs.iter().filter_map(|(e, costs)| Some((costs[pos]?, e))).min_by(|a, b| a.0.total_cmp(&b.0))
			&& best_fulfiller.is_none_or(|(best, _)| cost < best)
		{
			let cached = param_state.cached.as_mut().expect("diff candidate has a base");
			let data = cached.data.clone();
			let request = cached.diffs.start(fulfiller, candidate, data);
			diff_requests.get_mut(fulfiller).unwrap().push(request);
		} else if let Some((_, fulfiller)) = best_fulfiller {
			if let Some(waiting_ticks) = param_state.fulfillers.get_mut(&fulfiller) {
				if let Err(pos) = waiting_ticks.binary_search(&allowed_tick) {
					waiting_ticks.insert(pos, allowed_tick);
				}
			} else {
				param_state.fulfillers.insert(fulfiller, smallvec::smallvec![allowed_tick]);
			}
			fulfiller_requests.get_mut(fulfiller).unwrap().push(RequestArgs { param_id: cost_request.param_id, params: cost_request.params, allowed_tick: cost_request.allowed_tick });
		} else {
			panic!("No fulfiller of {} can fulfill the request", std::any::type_name::<DT>());
		}
	}
	for (_, mut costs) in &mut fulfiller_costs {
		costs.clear();
	}
	for (_, mut costs) in &mut diff_costs {
		costs.clear();
	}
}

pub trait BileAddSimpleStorage {
	fn add_simple_storage<DT: DataType>(&mut self) -> &mut Self;
}

impl BileAddSimpleStorage for App {
	fn add_simple_storage<DT: DataType>(&mut self) -> &mut Self {
		if !self.is_plugin_added::<fulfiller::FulfillerApiPlugin<DT>>() {
			self.add_plugins(fulfiller::FulfillerApiPlugin::<DT>::default());
		}
		if !self.is_plugin_added::<requester::RequesterApiPlugin<DT>>() {
			self.add_plugins(requester::RequesterApiPlugin::<DT>::default());
		}
		if !self.is_plugin_added::<diff::DiffApiPlugin<DT>>() {
			self.add_plugins(diff::DiffApiPlugin::<DT>::default());
		}
		self.init_resource::<Storage<DT>>()
			.configure_sets(
				Update,
				(
					requester::DataSet::<DT>::Cancel.before(fulfiller::DataSet::<DT>::Cancel),
					requester::DataSet::<DT>::Request.before(fulfiller::DataSet::<DT>::RequestCosts),
					fulfiller::DataSet::<DT>::PassData.before(requester::DataSet::<DT>::PassData),
				),
			)
			.configure_sets(
				PropagateDirtySchedule,
				fulfiller::DataSet::<DT>::PropagateDirty.before(requester::DataSet::<DT>::PropagateDirty),
			)
			.add_systems(
				PropagateDirtySchedule,
				dirty::<DT>
					.in_set(fulfiller::DataSet::<DT>::PropagateDirty)
					.run_if(|fulfiller_dirties: Query<&fulfiller::Dirties<DT>>, fulfiller_failures: Query<&fulfiller::Failures<DT>>| {
						fulfiller_dirties.iter().any(|d| !d.is_empty()) || fulfiller_failures.iter().any(|f| !f.is_empty())
					}),
			)
			.add_systems(
				Update,
				(
					cancels::<DT>
						.in_set(requester::DataSet::<DT>::Cancel)
						.run_if(|requester_cancels: Query<&requester::Cancels<DT>>| requester_cancels.iter().any(|c| !c.is_empty())),
					requests::<DT>
						.in_set(requester::DataSet::<DT>::Request)
						.run_if(|requester_requests: Query<&requester::Requests<DT>>| requester_requests.iter().any(|r| !r.is_empty())),
					dispatch::<DT>.in_set(fulfiller::DataSet::<DT>::ReturnCosts).run_if(fulfiller::CostRequests::<DT>::pending),
					passes::<DT>
						.in_set(fulfiller::DataSet::<DT>::PassData)
						.run_if(|fulfiller_passes: Query<&fulfiller::Passes<DT>>, diff_passes: Query<&diff::Passes<DT>>| {
							fulfiller_passes.iter().any(|p| !p.is_empty()) || diff_passes.iter().any(|p| !p.is_empty())
						}),
				),
			)
	}
}
