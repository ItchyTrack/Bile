//! In-memory storage for the simple API.
use bevy::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use small_map::FxSmallMap;
use smallvec::SmallVec;

use super::{diff, fulfiller_api as fulfiller, requester_api as requester};
use crate::{
	DataType,
	DirtyNotifier,
	DirtyState,
	IdMap,
	ParamId,
	ParamIdAllocator,
	PropagateDirtySchedule,
	StateTick,
	cancel_range::{CancelRange, cancel_sorted},
};

struct Interest {
	local: requester::RequesterParamId,
	waiting: SmallVec<[DirtyState; 2]>,
	used: SmallVec<[DirtyState; 1]>,
}

impl Interest {
	fn answer(&mut self, state: DirtyState) -> bool {
		let count = self.waiting.partition_point(|&w| w <= state);
		if count == 0 {
			return false;
		}
		// A single answer may cover several independently cancellable holds.
		for tick in self.waiting.drain(..count) {
			if let Err(pos) = self.used.binary_search(&tick) {
				self.used.insert(pos, tick);
			}
		}
		true
	}
}

struct Stored<DT: DataType> {
	data: DT::Data,
	dirty_state: DirtyState,
	source: Entity,
}

struct Entry<DT: DataType> {
	stored: Option<Stored<DT>>,
	requesters: FxSmallMap<2, Entity, Interest>,
	fulfillers: FxSmallMap<2, Entity, SmallVec<[DirtyState; 2]>>,
}

impl<DT: DataType> Default for Entry<DT> {
	fn default() -> Self { Self { stored: None, requesters: default(), fulfillers: default() } }
}

impl<DT: DataType> Entry<DT> {
	fn in_flight(&self, tick: DirtyState) -> bool { self.fulfillers.iter().any(|(_, ticks)| ticks.binary_search(&tick).is_ok()) }
}

#[derive(Resource)]
pub struct Storage<DT: DataType> {
	pub params: ParamIdAllocator<DT::Params>,
	entries: IdMap<ParamId, Entry<DT>>,
	requester_params: FxHashMap<Entity, IdMap<requester::RequesterParamId, ParamId>>,
	diffs: diff::DiffManager<DT>,
	queued: FxHashSet<(ParamId, DirtyState)>,
	diff_indices: Vec<usize>,
}

impl<DT: DataType> Default for Storage<DT> {
	fn default() -> Self {
		Self {
			params: default(),
			entries: default(),
			requester_params: default(),
			diffs: default(),
			queued: default(),
			diff_indices: default(),
		}
	}
}

impl<DT: DataType> Storage<DT> {
	pub fn get(&self, params: &DT::Params) -> Option<(DirtyState, DT::Data)> {
		let stored = self.entries.get(self.params.id(params)?)?.stored.as_ref()?;
		Some((stored.dirty_state, stored.data.clone()))
	}

	fn queue(&mut self, costs: &mut fulfiller::CostRequests<DT>, diff_costs: &mut diff::CostRequests<DT>, id: ParamId, tick: DirtyState) {
		if !self.queued.insert((id, tick)) {
			return;
		}
		let index = costs.len();
		let arg = fulfiller::CostArgs { param_id: id, params: self.params.get(id).unwrap().clone(), allowed_tick: tick };
		if self.entries[id].stored.is_some()
			&& let Some(candidate) = self.diffs.candidate(&arg)
		{
			self.diff_indices.push(index);
			diff_costs.push(candidate);
		}
		costs.push(arg);
	}

	fn cancel(
		&mut self, fulfillers: &mut Query<&mut fulfiller::Cancels<DT>>, entity: Entity, cancel: fulfiller::CancelArgs,
	) {
		let fulfiller::CancelArgs { param_id, range } = cancel;
		let Some(entry) = self.entries.get_mut(param_id) else { return };
		// A failure may already have removed the last waiting interest.
		if let Some(interest) = entry.requesters.get_mut(&entity) {
			interest.waiting.retain(|tick| !range.contains(*tick));
			interest.used.retain(|tick| !range.contains(*tick));
			if interest.waiting.is_empty() && interest.used.is_empty() {
				entry.requesters.remove(&entity);
			}
		} else if !entry.requesters.is_empty() {
			return;
		}
		let mut send = |entity, range| {
			if let Ok(mut inbox) = fulfillers.get_mut(entity) {
				inbox.push(fulfiller::CancelArgs { param_id, range });
			}
		};
		if entry.requesters.is_empty() {
			for (&source, _) in entry.fulfillers.iter() {
				send(source, CancelRange::ALL);
			}
			self.diffs.clear_param(param_id);
			self.entries.remove(param_id);
			self.params.remove(param_id);
			return;
		}
		entry.fulfillers.retain(|&source, ticks| {
			let keep = entry.stored.as_ref().filter(|s| s.source == source).map(|s| s.dirty_state);
			cancel_sorted(
				ticks,
				range,
				keep,
				|tick| !entry.requesters.iter().any(|(_, r)| r.waiting.binary_search(&tick).is_ok()),
				|sub| send(source, sub),
			);
			!ticks.is_empty() || keep.is_some()
		});
		self.diffs.cancel(param_id, |wanted| range.contains(*wanted) && !entry.requesters.iter().any(|(_, r)| r.waiting.iter().any(|w| w <= wanted)));
	}
}

fn cancels<DT: DataType>(
	mut storage: ResMut<Storage<DT>>, mut fulfillers: Query<&mut fulfiller::Cancels<DT>>, mut requests: Query<(Entity, &mut requester::Cancels<DT>)>,
) {
	for (entity, mut column) in &mut requests {
		for requester::CancelArgs { param_id: local, range } in column.drain(..) {
			let param_id = {
				let Some(mapped) = storage.requester_params.get_mut(&entity) else { continue };
				let param_id = if range.is_all() { mapped.remove(local) } else { mapped.get(local).copied() };
				if mapped.is_empty() {
					storage.requester_params.remove(&entity);
				}
				param_id
			};
			if let Some(param_id) = param_id {
				storage.cancel(&mut fulfillers, entity, fulfiller::CancelArgs { param_id, range });
			}
		}
	}
}

fn requests<DT: DataType>(
	mut storage: ResMut<Storage<DT>>, mut costs: ResMut<fulfiller::CostRequests<DT>>, mut diff_costs: ResMut<diff::CostRequests<DT>>,
	mut replies: Query<&mut requester::Passed<DT>>, mut requests: Query<(Entity, &mut requester::Requests<DT>)>,
) {
	for (entity, mut column) in &mut requests {
		for requester::RequestArgs { param_id: local, params, allowed_tick: tick } in column.drain(..) {
			let (id, _) = storage.params.allocate(&params);
			storage.requester_params.entry(entity).or_default().insert(local, id);
			let entry = storage.entries.get_or_default(id);
			if entry.requesters.get(&entity).is_none() {
				entry.requesters.insert(entity, Interest { local, waiting: default(), used: default() });
			}
			let interest = entry.requesters.get_mut(&entity).unwrap();
			if let Err(pos) = interest.waiting.binary_search(&tick) {
				interest.waiting.insert(pos, tick);
			}
			if let Some(stored) = &entry.stored
				&& interest.answer(stored.dirty_state)
			{
				if let Ok(mut replies) = replies.get_mut(entity) {
					replies.push(requester::PassDataArgs { param_id: local, dirty_state: stored.dirty_state, data: stored.data.clone() });
				}
			} else if !entry.in_flight(tick) {
				storage.queue(&mut costs, &mut diff_costs, id, tick);
			}
		}
	}
}

fn passes<DT: DataType>(
	mut storage: ResMut<Storage<DT>>, mut fulfillers: Query<(Entity, &mut fulfiller::Passes<DT>)>, mut appliers: Query<(Entity, &mut diff::Passes<DT>)>,
	mut replies: Query<&mut requester::Passed<DT>>,
) {
	let storage = &mut *storage;
	let mut delivered = Vec::new();
	for (source, mut output) in &mut fulfillers {
		for fulfiller::PassDataArgs { param_id, dirty_state, data } in output.drain(..) {
			let Some(entry) = storage.entries.get_mut(param_id) else { continue };
			let Some(ticks) = entry.fulfillers.get_mut(&source) else { continue };
			ticks.drain(..ticks.partition_point(|&w| w <= dirty_state));
			if let Some(stored) = &entry.stored
				&& stored.dirty_state >= dirty_state
			{
				if ticks.is_empty() && stored.source != source {
					entry.fulfillers.remove(&source);
				}
				continue;
			}
			if let Some(old) = entry.stored.replace(Stored { data, dirty_state, source })
				&& old.source != source
				&& entry.fulfillers.get(&old.source).is_some_and(SmallVec::is_empty)
			{
				entry.fulfillers.remove(&old.source);
			}
			storage.diffs.rebase(param_id, dirty_state);
			delivered.push(param_id);
		}
	}
	for (source, mut applier) in &mut appliers {
		for pass in applier.drain(..) {
			let Some(stored) = storage.entries.get_mut(pass.param_id).and_then(|e| e.stored.as_mut()) else { continue };
			if let Some(state) = storage.diffs.accept_pass(source, pass.param_id, pass.last_applied_tick, stored.dirty_state) {
				stored.data = pass.data;
				stored.dirty_state = state;
				delivered.push(pass.param_id);
			}
		}
	}
	delivered.sort_unstable();
	delivered.dedup();
	for id in delivered {
		let entry = &mut storage.entries[id];
		let stored = entry.stored.as_ref().unwrap();
		// SmallMap exposes mutable values through retain. Keep every subscription.
		entry.requesters.retain(|&entity, interest| {
			if interest.answer(stored.dirty_state)
				&& let Ok(mut replies) = replies.get_mut(entity)
			{
				replies.push(requester::PassDataArgs { param_id: interest.local, dirty_state: stored.dirty_state, data: stored.data.clone() });
			}
			true
		});
	}
}

/// Invalidations and failures apply from the current tick onward. Storage does not retry failed requests;
/// it dirties any snapshot from the failed source and notifies affected waiting requesters.
fn dirty<DT: DataType>(
	mut storage: ResMut<Storage<DT>>, mut dirties: Query<&mut fulfiller::Dirties<DT>>, mut failures: Query<(Entity, &mut fulfiller::Failures<DT>)>,
	mut replies: Query<&mut requester::Dirtied<DT>>, mut failed_replies: Query<&mut requester::Failed<DT>>, tick: Res<StateTick>,
	mut work: DirtyNotifier,
) {
	let storage = &mut *storage;
	let dirtied_tick = tick.dirtied_tick();
	for mut output in &mut dirties {
		for fulfiller::DirtyDataArgs { param_id: id, mut diff } in output.drain(..) {
			let Some(entry) = storage.entries.get_mut(id) else { continue };
			if let Some(stored) = &mut entry.stored {
				stored.dirty_state = stored.dirty_state.min(DirtyState::Dirty(dirtied_tick));
				storage.diffs.record_dirty(id, dirtied_tick, diff.as_ref());
			}
			let mut readers = entry.requesters.iter().peekable();
			while let Some((&entity, interest)) = readers.next() {
				if let Ok(mut replies) = replies.get_mut(entity) {
					let diff = if readers.peek().is_none() { diff.take() } else { diff.clone() };
					replies.push(requester::DirtyDataArgs { param_id: interest.local, diff });
					work.notify();
				}
			}
		}
	}
	for (source, mut failures) in &mut failures {
		failures.sort_by_key(|args| (args.param_id, args.oldest));
		failures.dedup_by_key(|args| args.param_id);
		for args in failures.drain(..) {
			let id = args.param_id;
			let Some(entry) = storage.entries.get_mut(id) else { continue };
			let Some(ticks) = entry.fulfillers.get_mut(&source) else { continue };
			ticks.retain(|tick| !args.oldest.is_none_or(|t| *tick > t));
			if ticks.is_empty() {
				entry.fulfillers.remove(&source);
			}
			if let Some(stored) = &mut entry.stored
				&& stored.source == source
			{
				stored.dirty_state = stored.dirty_state.min(DirtyState::Dirty(dirtied_tick));
				storage.diffs.record_dirty(id, dirtied_tick, None);
				for (&entity, interest) in entry.requesters.iter() {
					if let Ok(mut replies) = replies.get_mut(entity) {
						replies.push(requester::DirtyDataArgs { param_id: interest.local, diff: None });
						work.notify();
					}
				}
			}
			let diffs = &storage.diffs;
			let fulfillers = &entry.fulfillers;
			entry.requesters.retain(|&entity, interest| {
				let mut first_failed: Option<DirtyState> = None;
				interest.waiting.retain(|&mut w| {
					let in_flight = fulfillers.iter().any(|(_, ticks)| ticks.binary_search(&w).is_ok()) || diffs.is_in_flight(id, w);
					if args.oldest.is_none_or(|t| w > t) && !in_flight {
						first_failed = Some(first_failed.map_or(w, |old| old.min(w)));
						false
					} else {
						true
					}
				});
				if let Some(first_failed) = first_failed {
					let max_kept_below = interest
						.waiting
						.iter()
						.filter_map(|&w| match w {
							DirtyState::Dirty(t) if w < first_failed => Some(t),
							_ => None,
						})
						.max();
					let oldest = args.oldest.max(max_kept_below);
					if let Ok(mut out) = failed_replies.get_mut(entity) {
						out.push(requester::FailArgs { param_id: interest.local, oldest });
					}
				}
				!interest.waiting.is_empty() || !interest.used.is_empty()
			});
		}
	}
}

/// Drain bids in request order and move the winning request to the source.
fn dispatch<DT: DataType>(
	mut storage: ResMut<Storage<DT>>, mut costs: ResMut<fulfiller::CostRequests<DT>>, mut diff_costs: ResMut<diff::CostRequests<DT>>,
	mut fulfillers: Query<(Entity, &mut fulfiller::Costs<DT>)>, mut appliers: Query<(Entity, &mut diff::Costs<DT>)>,
	mut requests: Query<&mut fulfiller::Requests<DT>>, mut diff_requests: Query<&mut diff::Requests<DT>>,
) {
	let storage = &mut *storage;
	for (_, node) in &fulfillers {
		assert_eq!(node.len(), costs.len(), "expected one cost per request for {}", std::any::type_name::<DT>());
	}
	for (_, node) in &appliers {
		assert_eq!(node.len(), diff_costs.len(), "expected one cost per diff request");
	}

	storage.queued.clear();
	let mut diff_slots = storage.diff_indices.drain(..).enumerate().peekable();
	let mut diff_candidates = diff_costs.drain(..);
	for (i, arg) in costs.drain(..).enumerate() {
		let diff = diff_slots.next_if(|&(_, slot)| slot == i).map(|(pos, _)| (pos, diff_candidates.next().unwrap()));
		let (id, tick) = (arg.param_id, arg.allowed_tick);
		let Some(entry) = storage.entries.get_mut(id) else { continue };
		let regular = fulfillers
			.iter()
			.filter_map(|(entity, node)| Some((node[i]?, entity)))
			.min_by(|a, b| a.0.total_cmp(&b.0));
		if let Some((pos, candidate)) = diff
			&& let Some((cost, entity)) = appliers.iter().filter_map(|(e, node)| Some((node[pos]?, e))).min_by(|a, b| a.0.total_cmp(&b.0))
			&& regular.is_none_or(|(best, _)| cost < best)
		{
			let data = entry.stored.as_ref().expect("diff candidate has a base").data.clone();
			let request = storage.diffs.start(entity, candidate, data);
			diff_requests.get_mut(entity).unwrap().push(request);
		} else if let Some((_, entity)) = regular {
			if let Some(ticks) = entry.fulfillers.get_mut(&entity) {
				if let Err(pos) = ticks.binary_search(&tick) {
					ticks.insert(pos, tick);
				}
			} else {
				entry.fulfillers.insert(entity, smallvec::smallvec![tick]);
			}
			requests.get_mut(entity).unwrap().push(arg);
		} else {
			panic!("No fulfiller of {} can fulfill the request", std::any::type_name::<DT>());
		}
	}
	for (_, mut node) in &mut fulfillers {
		node.clear();
	}
	for (_, mut node) in &mut appliers {
		node.clear();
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
					.run_if(|dirties: Query<&fulfiller::Dirties<DT>>, failures: Query<&fulfiller::Failures<DT>>| {
						dirties.iter().any(|d| !d.is_empty()) || failures.iter().any(|f| !f.is_empty())
					}),
			)
			.add_systems(
				Update,
				(
					cancels::<DT>
						.in_set(requester::DataSet::<DT>::Cancel)
						.run_if(|requests: Query<&requester::Cancels<DT>>| requests.iter().any(|r| !r.is_empty())),
					requests::<DT>
						.in_set(requester::DataSet::<DT>::Request)
						.run_if(|requests: Query<&requester::Requests<DT>>| requests.iter().any(|r| !r.is_empty())),
					dispatch::<DT>.in_set(fulfiller::DataSet::<DT>::ReturnCosts).run_if(fulfiller::CostRequests::<DT>::pending),
					passes::<DT>
						.in_set(fulfiller::DataSet::<DT>::PassData)
						.run_if(|nodes: Query<&fulfiller::Passes<DT>>, appliers: Query<&diff::Passes<DT>>| {
							nodes.iter().any(|n| !n.is_empty()) || appliers.iter().any(|a| !a.is_empty())
						}),
				),
			)
	}
}
