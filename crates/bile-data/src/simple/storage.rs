//! In-memory storage for the simple API.
use bevy::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use small_map::FxSmallMap;
use smallvec::SmallVec;

use super::{api::*, diff};
use crate::{
	CancelSchedule,
	DataType,
	DirtyState,
	DirtyWork,
	IdMap,
	ParamId,
	ParamIdAllocator,
	PassDataSchedule,
	PropagateDirtySchedule,
	RequestSchedule,
	StateTick,
	cancel_range::{CancelRange, cancel_sorted},
	simple::DataSet,
};

resource_column!(Costs<DT>, pub requests: CostArgs<DT>);

impl<DT: DataType> Costs<DT> {
	pub fn pending(costs: Res<Self>) -> bool { !costs.requests.is_empty() }
}

struct Interest {
	local: RequesterParamId,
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
	requester_params: FxHashMap<Entity, IdMap<RequesterParamId, ParamId>>,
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

	fn queue(&mut self, costs: &mut Costs<DT>, diff_costs: &mut diff::CostRequests<DT>, id: ParamId, tick: DirtyState) {
		if !self.queued.insert((id, tick)) {
			return;
		}
		let index = costs.requests.len();
		let arg = CostArgs { param_id: id, params: self.params.get(id).unwrap().clone(), allowed_tick: tick };
		if self.entries[id].stored.is_some()
			&& let Some(candidate) = self.diffs.candidate(&arg)
		{
			self.diff_indices.push(index);
			diff_costs.requests.push(candidate);
		}
		costs.requests.push(arg);
	}

	fn cancel(&mut self, fulfillers: &mut Query<&mut FulfillerCancels<DT>>, entity: Entity, cancel: CancelArgs) {
		let CancelArgs { param_id, range } = cancel;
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
				inbox.cancels.push(CancelArgs { param_id, range });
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
	mut storage: ResMut<Storage<DT>>, mut fulfillers: Query<&mut FulfillerCancels<DT>>, mut requests: Query<(Entity, &mut Cancels<DT>)>,
	mut removed: ResMut<Removed<DT>>,
) {
	for entity in removed.0.drain(..) {
		let Some(mut mapped) = storage.requester_params.remove(&entity) else { continue };
		for (_, param_id) in mapped.drain() {
			storage.cancel(&mut fulfillers, entity, CancelArgs { param_id, range: CancelRange::ALL });
		}
	}
	for (entity, mut column) in &mut requests {
		for RequesterCancelArgs { param_id: local, range } in column.cancels.drain(..) {
			let param_id = {
				let Some(mapped) = storage.requester_params.get_mut(&entity) else { continue };
				let param_id = if range.is_all() { mapped.remove(local) } else { mapped.get(local).copied() };
				if mapped.is_empty() {
					storage.requester_params.remove(&entity);
				}
				param_id
			};
			if let Some(param_id) = param_id {
				storage.cancel(&mut fulfillers, entity, CancelArgs { param_id, range });
			}
		}
	}
}

fn requests<DT: DataType>(
	mut storage: ResMut<Storage<DT>>, mut costs: ResMut<Costs<DT>>, mut diff_costs: ResMut<diff::CostRequests<DT>>,
	mut replies: Query<&mut Passed<DT>>, mut requests: Query<(Entity, &mut Requests<DT>)>,
) {
	for (entity, mut column) in &mut requests {
		for StorageRequestArgs { param_id: local, params, allowed_tick: tick } in column.requests.drain(..) {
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
					replies.passed.push(PassDataArgs { param_id: local, dirty_state: stored.dirty_state, data: stored.data.clone() });
				}
			} else if !entry.in_flight(tick) {
				storage.queue(&mut costs, &mut diff_costs, id, tick);
			}
		}
	}
}

fn passes<DT: DataType>(
	mut storage: ResMut<Storage<DT>>, mut fulfillers: Query<(Entity, &mut Passes<DT>)>, mut appliers: Query<(Entity, &mut diff::Passes<DT>)>,
	mut replies: Query<&mut Passed<DT>>,
) {
	let storage = &mut *storage;
	let mut delivered = Vec::new();
	for (source, mut output) in &mut fulfillers {
		for StoragePassDataArgs { param_id, dirty_state, data } in output.passes.drain(..) {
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
		for pass in applier.passes.drain(..) {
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
				replies.passed.push(PassDataArgs { param_id: interest.local, dirty_state: stored.dirty_state, data: stored.data.clone() });
			}
			true
		});
	}
}

/// Invalidations and failures apply from the current tick onward. Storage does not retry failed requests;
/// it dirties any snapshot from the failed source and notifies affected waiting requesters.
fn dirty<DT: DataType>(
	mut storage: ResMut<Storage<DT>>, mut dirties: Query<&mut Dirties<DT>>, mut failures: Query<(Entity, &mut Failures<DT>)>,
	mut replies: Query<&mut Dirtied<DT>>, mut failed_replies: Query<&mut Failed<DT>>, tick: Res<StateTick>, work: Res<DirtyWork>,
) {
	let storage = &mut *storage;
	let dirtied_tick = tick.dirtied_tick();
	let mut notified = false;
	for mut output in &mut dirties {
		for DirtyDataArgs { param_id: id, mut diff } in output.dirtied.drain(..) {
			let Some(entry) = storage.entries.get_mut(id) else { continue };
			if let Some(stored) = &mut entry.stored {
				stored.dirty_state = stored.dirty_state.min(DirtyState::Dirty(dirtied_tick));
				storage.diffs.record_dirty(id, dirtied_tick, diff.as_ref());
			}
			let mut readers = entry.requesters.iter().peekable();
			while let Some((&entity, interest)) = readers.next() {
				if let Ok(mut replies) = replies.get_mut(entity) {
					let diff = if readers.peek().is_none() { diff.take() } else { diff.clone() };
					replies.dirtied.push(RequesterDirtyDataArgs { param_id: interest.local, diff });
					notified = true;
				}
			}
		}
	}
	for (source, mut failures) in &mut failures {
		failures.fails.sort_by_key(|args| (args.param_id, args.oldest));
		failures.fails.dedup_by_key(|args| args.param_id);
		for args in failures.fails.drain(..) {
			let id = args.param_id;
			let Some(entry) = storage.entries.get_mut(id) else { continue };
			let Some(ticks) = entry.fulfillers.get_mut(&source) else { continue };
			ticks.retain(|tick| !args.fails(*tick));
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
						replies.dirtied.push(RequesterDirtyDataArgs { param_id: interest.local, diff: None });
						notified = true;
					}
				}
			}
			let diffs = &storage.diffs;
			let fulfillers = &entry.fulfillers;
			entry.requesters.retain(|&entity, interest| {
				let mut first_failed: Option<DirtyState> = None;
				interest.waiting.retain(|&mut w| {
					let in_flight = fulfillers.iter().any(|(_, ticks)| ticks.binary_search(&w).is_ok()) || diffs.is_in_flight(id, w);
					if args.fails(w) && !in_flight {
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
						out.failed.push(RequesterFailArgs { param_id: interest.local, oldest });
					}
				}
				!interest.waiting.is_empty() || !interest.used.is_empty()
			});
		}
	}
	if notified {
		work.propagate_again();
	}
}

/// Drain bids in request order and move the winning request to the source.
fn dispatch<DT: DataType>(
	mut storage: ResMut<Storage<DT>>, mut costs: ResMut<Costs<DT>>, mut diff_costs: ResMut<diff::CostRequests<DT>>,
	mut fulfillers: Query<(Entity, &mut FulfillerCosts<DT>)>, mut appliers: Query<(Entity, &mut diff::Costs<DT>)>,
	mut requests: Query<&mut FulfillerRequests<DT>>, mut diff_requests: Query<&mut diff::Requests<DT>>,
) {
	let storage = &mut *storage;
	for (_, node) in &fulfillers {
		assert_eq!(node.costs.len(), costs.requests.len(), "expected one cost per request for {}", std::any::type_name::<DT>());
	}
	for (_, node) in &appliers {
		assert_eq!(node.costs.len(), diff_costs.requests.len(), "expected one cost per diff request");
	}

	storage.queued.clear();
	let mut diff_slots = storage.diff_indices.drain(..).enumerate().peekable();
	let mut diff_candidates = diff_costs.requests.drain(..);
	for (i, arg) in costs.requests.drain(..).enumerate() {
		let diff = diff_slots.next_if(|&(_, slot)| slot == i).map(|(pos, _)| (pos, diff_candidates.next().unwrap()));
		let (id, tick) = (arg.param_id, arg.allowed_tick);
		let Some(entry) = storage.entries.get_mut(id) else { continue };
		let regular = fulfillers
			.iter()
			.filter_map(|(entity, node)| Some((node.costs[i]?, entity)))
			.min_by(|a, b| a.0.total_cmp(&b.0));
		if let Some((pos, candidate)) = diff
			&& let Some((cost, entity)) = appliers.iter().filter_map(|(e, node)| Some((node.costs[pos]?, e))).min_by(|a, b| a.0.total_cmp(&b.0))
			&& regular.is_none_or(|(best, _)| cost < best)
		{
			let data = entry.stored.as_ref().expect("diff candidate has a base").data.clone();
			let request = storage.diffs.start(entity, candidate, data);
			diff_requests.get_mut(entity).unwrap().requests.push(request);
		} else if let Some((_, entity)) = regular {
			if let Some(ticks) = entry.fulfillers.get_mut(&entity) {
				if let Err(pos) = ticks.binary_search(&tick) {
					ticks.insert(pos, tick);
				}
			} else {
				entry.fulfillers.insert(entity, smallvec::smallvec![tick]);
			}
			requests.get_mut(entity).unwrap().requests.push(arg);
		} else {
			panic!("No fulfiller of {} can fulfill the request", std::any::type_name::<DT>());
		}
	}
	for (_, mut node) in &mut fulfillers {
		node.costs.clear();
	}
	for (_, mut node) in &mut appliers {
		node.costs.clear();
	}
}

pub trait BileAddSimpleStorage {
	fn add_simple_storage<DT: DataType>(&mut self) -> &mut Self;
}

impl BileAddSimpleStorage for App {
	fn add_simple_storage<DT: DataType>(&mut self) -> &mut Self {
		super::configure::<DT>(self);
		self.init_resource::<Storage<DT>>()
			.init_resource::<Costs<DT>>()
			.init_resource::<diff::CostRequests<DT>>()
			.add_systems(
				PropagateDirtySchedule,
				dirty::<DT>.in_set(DataSet::<DT>::PropagateDirty).run_if(|dirties: Query<&Dirties<DT>>, failures: Query<&Failures<DT>>| {
					dirties.iter().any(|d| !d.dirtied.is_empty()) || failures.iter().any(|f| !f.fails.is_empty())
				}),
			)
			.add_systems(
				CancelSchedule,
				cancels::<DT>.in_set(DataSet::<DT>::Cancel).run_if(|requests: Query<&Cancels<DT>>, removed: Res<Removed<DT>>| {
					!removed.0.is_empty() || requests.iter().any(|r| !r.cancels.is_empty())
				}),
			)
			.add_systems(
				RequestSchedule,
				(
					requests::<DT>
						.in_set(DataSet::<DT>::RequestCosts)
						.run_if(|requests: Query<&Requests<DT>>| requests.iter().any(|r| !r.requests.is_empty())),
					dispatch::<DT>.in_set(DataSet::<DT>::RequestData).run_if(Costs::<DT>::pending),
				),
			)
			.add_systems(
				PassDataSchedule,
				passes::<DT>.in_set(DataSet::<DT>::PassData).run_if(|nodes: Query<&Passes<DT>>, appliers: Query<&diff::Passes<DT>>| {
					nodes.iter().any(|n| !n.passes.is_empty()) || appliers.iter().any(|a| !a.passes.is_empty())
				}),
			)
	}
}
