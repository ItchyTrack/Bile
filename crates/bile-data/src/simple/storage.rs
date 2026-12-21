use std::collections::BTreeSet;
use std::marker::PhantomData;

use small_map::{FxSmallMap, FxSmallSet};
use smallvec::SmallVec;
use tracy_client::span;

use bevy::{ecs::system::SystemParam, prelude::*};
use bevy_trait_query::{One, RegisterExt};

use crate::dyn_system_params::{DynParam, RegisterDynParam};
use crate::id::IdMap;
use crate::params::ParamIdAllocator;
use crate::{cancel_range::{for_each_unheld_range, in_cancel_range}, BileDataSchedule, BileDataSystemSet, DataType, DirtyState, ParamId};
use super::api::{
	StorageRequestArgs, CancelArgs, DirtyDataArgs, DynFulfillerParams, DynRequesterParams, DynStorageFulfillerParams, DynStorageRequesterParams, FulfillerAPI,
	PassDataArgs, CostArgs, RequestArgs, RequesterAPI, StorageFulfillerAPI, StorageFulfillerParams, StoragePassDataArgs, StorageRequesterAPI, StorageRequesterParams
};
use super::diff as diff_api;

// ============================ Storage Requests ============================

// The bookkeeping of the requests a storage got, for any storage to use
pub struct StorageRequests<DT: DataType> {
	params: ParamIdAllocator<DT::Params>,
	requests: IdMap<ParamId, Requests<DT>>,
	applied: Vec<ParamId>, // The diffs were applied right away, the requesters that wait get the data in the PassData stage
	fell_short: Vec<(ParamId, DirtyState)>, // What the data of a diff applier is too old for, they are requested again in the Request stage
}

struct Requests<DT: DataType> {
	requesters: FxSmallMap<2, Entity, (BTreeSet<DirtyState>, Option<DirtyState>)>, // Requester -> The dirty states it waits for, and the wanted dirty state it uses
	fulfillers: FxSmallMap<2, Entity, (BTreeSet<DirtyState>, Option<DirtyState>)>, // Fulfiller -> What was passed on to it that no data of it satisfied yet, and the freshest of that its last data satisfied. It keeps that.
	diffing: Option<(Entity, Option<DirtyState>, Vec<(u64, Option<DT::Diff>)>)>, // The diff fulfiller that passes the data later, what it was asked for (None if newer data replaced what it works on), and the dirties it was given
	dirties: Option<Vec<(u64, Option<DT::Diff>)>>, // Every other dirty the stored data lacks, by tick. None if that is not known
	source: Option<Entity>, // The fulfiller the stored data came from. It keeps something, or its nodes would drop data that is still used.
	has_below: u64, // The stored data was passed as having every dirty below this tick
	applied_through: Option<u64>, // The tick of the last diff that was applied to the stored data, an older diff can not be applied after it
}

impl<DT: DataType> Default for StorageRequests<DT> {
	fn default() -> Self {
		Self {
			params: ParamIdAllocator::default(),
			requests: IdMap::default(),
			applied: Vec::new(),
			fell_short: Vec::new(),
		}
	}
}

impl<DT: DataType> Default for Requests<DT> {
	fn default() -> Self {
		Self {
			requesters: FxSmallMap::default(),
			fulfillers: FxSmallMap::default(),
			diffing: None,
			dirties: None,
			source: None,
			has_below: 0,
			applied_through: None,
		}
	}
}

impl<DT: DataType> StorageRequests<DT> {
	pub fn allocate(&mut self, params: &DT::Params) -> ParamId {
		let (id, inserted) = self.params.allocate(params);
		if inserted {
			self.requests.insert(id, Requests::default());
		}
		id
	}
	pub fn id(&self, params: &DT::Params) -> Option<ParamId> {
		self.params.id(params)
	}
	pub fn params(&self, param_id: ParamId) -> Option<&DT::Params> {
		self.params.get(param_id)
	}
	pub fn remove_entry(&mut self, param_id: ParamId) {
		self.params.remove(param_id);
		self.requests.remove(param_id);
	}
	pub fn is_requested(&self, param_id: ParamId) -> bool {
		self.requests.get(param_id).is_some_and(|r| !r.requesters.is_empty())
	}
	pub fn request(&mut self, requester: Entity, param_id: ParamId, allowed_tick: DirtyState, served: Option<DirtyState>) {
		let requests = self.requests.get_mut(param_id).expect("param_id must be allocated");
		if let Some((waiting, usage)) = requests.requesters.get_mut(&requester) {
			if let Some(dirty_state) = served {
				let mut wanted = allowed_tick;
				while waiting.first().is_some_and(|w| *w <= dirty_state) {
					if let Some(w) = waiting.pop_first() { wanted = wanted.max(w); }
				}
				*usage = Some(wanted);
			} else {
				waiting.insert(allowed_tick);
			}
		} else {
			let mut waiting = BTreeSet::new();
			let usage = if served.is_some() {
				Some(allowed_tick)
			} else {
				waiting.insert(allowed_tick);
				None
			};
			requests.requesters.insert(requester, (waiting, usage));
		}
	}
	pub fn is_in_flight(&self, param_id: ParamId, allowed_tick: DirtyState) -> bool {
		self.requests.get(param_id).is_some_and(|requests| {
			requests.fulfillers.iter().any(|(_, (passed_on, _))| passed_on.contains(&allowed_tick))
				|| requests.diffing.as_ref().is_some_and(|&(_, wanted, _)| wanted == Some(allowed_tick))
		})
	}
	pub fn is_waited(&self, param_id: ParamId, allowed_tick: DirtyState) -> bool {
		self.requests.get(param_id).is_some_and(|requests| {
			requests.requesters.iter().any(|(_, (waiting, _))| waiting.contains(&allowed_tick))
		})
	}
	pub fn passed_on(&mut self, param_id: ParamId, allowed_tick: DirtyState, fulfiller: Entity) {
		let fulfillers = &mut self.requests.get_mut(param_id).expect("param_id must be allocated").fulfillers;
		if let Some((passed_on, _)) = fulfillers.get_mut(&fulfiller) {
			passed_on.insert(allowed_tick);
		} else {
			let mut passed_on = BTreeSet::new();
			passed_on.insert(allowed_tick);
			fulfillers.insert(fulfiller, (passed_on, None));
		}
	}
	// The first diffs were given to a diff applier that passes the data later
	pub fn diffing(&mut self, param_id: ParamId, allowed_tick: DirtyState, diff_fulfiller: Entity, diffs: usize) {
		let requests = self.requests.get_mut(param_id).expect("The diffs came from here");
		let handed = requests.dirties.as_mut().expect("The diffs came from here").drain(..diffs).collect();
		requests.diffing = Some((diff_fulfiller, Some(allowed_tick), handed));
	}
	// The diffs that bring the stored data to a state the request allows. These are the first dirties, whole ticks up to
	// the first dirty without a diff. None while a diff applier works on the data, one is enough.
	pub fn diffs(&self, param_id: ParamId, allowed_tick: DirtyState) -> Option<SmallVec<[DT::Diff; 1]>> {
		let dirties = self.requests.get(param_id).filter(|requests| requests.diffing.is_none())?.dirties.as_ref()?;
		let blocked = dirties.iter().find(|(_, diff)| diff.is_none()).map(|&(tick, _)| tick);
		let (applicable, rest) = dirties.split_at(dirties.partition_point(|&(tick, _)| blocked.is_none_or(|blocked| tick < blocked)));
		if applicable.is_empty() || !state(rest).satisfies(allowed_tick) { return None; }
		Some(applicable.iter().map(|(_, diff)| diff.clone().expect("It is before the first dirty without a diff")).collect())
	}
	// The first diffs were applied right away. Returns the state of the data now.
	pub fn applied(&mut self, param_id: ParamId, diffs: usize) -> DirtyState {
		let requests = self.requests.get_mut(param_id).expect("The diffs came from here");
		let dirties = requests.dirties.as_mut().expect("The diffs came from here");
		requests.applied_through = dirties.drain(..diffs).last().map(|(tick, _)| tick);
		self.applied.push(param_id);
		state(dirties)
	}
	pub fn take_applied(&mut self) -> Vec<ParamId> { std::mem::take(&mut self.applied) }
	pub fn take_fell_short(&mut self) -> Vec<(ParamId, DirtyState)> { std::mem::take(&mut self.fell_short) }
	pub fn swap_applied(&mut self, out: &mut Vec<ParamId>) {
		out.clear();
		std::mem::swap(&mut self.applied, out);
	}
	pub fn swap_fell_short(&mut self, out: &mut Vec<(ParamId, DirtyState)>) {
		out.clear();
		std::mem::swap(&mut self.fell_short, out);
	}
	// A fulfiller passed data, even if it is older than the stored data. Returns the state the data has, or None if it is
	// not to be stored: the params are not requested, or the fulfiller was not asked.
	pub fn answered(&mut self, fulfiller: Entity, param_id: ParamId, dirty_state: DirtyState) -> Option<DirtyState> {
		let requests = self.requests.get_mut(param_id)?;
		let (passed_on, used) = requests.fulfillers.get_mut(&fulfiller)?;
		let mut wanted = None;
		while passed_on.first().is_some_and(|w| *w <= dirty_state) {
			wanted = passed_on.pop_first();
		}
		if let Some(wanted) = wanted { *used = Some(wanted); }
		Some(dirty_state)
	}
	// A diff fulfiller passed data. Returns the state the data has, or None if it is not to be stored:
	// the params are not requested, the diff fulfiller was not asked, or newer data replaced what it worked on.
	pub fn diff_answered(&mut self, fulfiller: Entity, param_id: ParamId) -> Option<DirtyState> {
		let requests = self.requests.get_mut(param_id)?;
		if !requests.diffing.as_ref().is_some_and(|&(diff_fulfiller, ..)| diff_fulfiller == fulfiller) {
			return None;
		}
		// It lacks the dirties it was not given, the state it was passed with means nothing
		let (_, wanted, handed) = requests.diffing.take().expect("It was just found");
		let dirties = requests.dirties.as_mut().expect("The diffs came from here");
		// An older diff that came meanwhile can not be applied after the ones it was given
		if let Some(&(last, _)) = handed.last() {
			requests.applied_through = Some(last);
			for (_, diff) in dirties.iter_mut().filter(|(tick, _)| *tick <= last) { *diff = None; }
		}
		let dirty_state = state(dirties);
		let wanted = wanted?;
		// A diff applier passes its data once. So what the data is too old for is requested again.
		if !dirty_state.satisfies(wanted) {
			self.fell_short.push((param_id, wanted));
		}
		Some(dirty_state)
	}
	// New data of the fulfiller was stored. Returns the requesters that waited for something it satisfies
	pub fn pass_data(&mut self, fulfiller: Entity, param_id: ParamId, dirty_state: DirtyState) -> Option<SmallVec<[Entity; 2]>> {
		let requests = self.requests.get_mut(param_id)?;
		// Not for what a diff applier passed, that is still the data of the fulfiller it came from
		if requests.fulfillers.contains_key(&fulfiller) {
			requests.source = Some(fulfiller);
			requests.has_below = match dirty_state { DirtyState::Dirty { tick } => tick, DirtyState::UpToDate => 0 };
			requests.applied_through = None;
		}
		// A diff applier works on older data, what it passes is dropped and what this is not enough for is requested again
		if let Some((_, wanted, handed)) = &mut requests.diffing && let Some(wanted) = wanted.take() {
			self.fell_short.push((param_id, wanted));
			put_back(requests.dirties.as_mut().expect("The diffs came from here"), std::mem::take(handed));
		}
		match (&mut requests.dirties, dirty_state) {
			(dirties, DirtyState::UpToDate) => *dirties = Some(Vec::new()),
			(Some(dirties), DirtyState::Dirty { tick }) => {
				dirties.retain(|&(dirty_tick, _)| dirty_tick >= tick);
				// It lacks a dirty that did not arrive here, no diff is applied past that
				if dirties.first().is_none_or(|&(first, _)| first > tick) { dirties.insert(0, (tick, None)); }
			}
			(None, _) => {}
		}
		self.satisfied(param_id, dirty_state)
	}
	// Returns the requesters that waited for something the stored data satisfies
	pub fn satisfied(&mut self, param_id: ParamId, dirty_state: DirtyState) -> Option<SmallVec<[Entity; 2]>> {
		let requests = self.requests.get_mut(param_id)?;
		// The freshest request of a requester the data satisfies is what it uses
		let mut out: SmallVec<[Entity; 2]> = SmallVec::new();
		requests.requesters.retain(|&requester, (waiting, usage)| {
			let mut wanted = None;
			while waiting.first().is_some_and(|w| *w <= dirty_state) {
				wanted = waiting.pop_first();
			}
			if let Some(wanted) = wanted {
				*usage = Some(wanted);
				out.push(requester);
			}
			true
		});
		Some(out)
	}
	// Returns the requesters that hold the data
	pub fn dirty_data(&mut self, param_id: ParamId, last_clean_tick: u64, diff: Option<&DT::Diff>) -> Option<impl Iterator<Item = Entity> + '_> {
		let requests = self.requests.get_mut(param_id)?;
		if let Some(dirties) = &mut requests.dirties && last_clean_tick >= requests.has_below {
			// A diff can not be applied after a newer one
			let diff = diff.filter(|_| requests.applied_through.is_none_or(|applied_through| last_clean_tick > applied_through));
			dirties.insert(dirties.partition_point(|&(tick, _)| tick <= last_clean_tick), (last_clean_tick, diff.cloned()));
		}
		Some(requests.requesters.iter().map(|(&entity, _)| entity))
	}
	// If the stored data was passed as having the dirty already, it came late
	pub fn has_dirty(&self, param_id: ParamId, last_clean_tick: u64) -> bool {
		self.requests.get(param_id).is_some_and(|requests| last_clean_tick < requests.has_below)
	}
	// Appends what to cancel at which fulfiller into `out`. The entry becomes unrequested when `is_requested(param_id)` is false.
	pub fn cancel_into(
		&mut self,
		requester: Entity,
		param_id: ParamId,
		latest: DirtyState,
		oldest: Option<u64>,
		out: &mut SmallVec<[(Entity, DirtyState, Option<u64>); 8]>,
	) {
		let Some(requests) = self.requests.get_mut(param_id) else { return; };
		let Some((waiting, usage)) = requests.requesters.get_mut(&requester) else { return; };
		let prev_len = waiting.len();
		waiting.retain(|w| !in_cancel_range(*w, latest, oldest));
		let waited = waiting.len() != prev_len;
		let used = usage.is_some_and(|usage| in_cancel_range(usage, latest, oldest));
		if used { *usage = None; }
		if !waited && !used { return; }
		if waiting.is_empty() && usage.is_none() { requests.requesters.remove(&requester); }
		if requests.requesters.is_empty() {
			let fulfillers = std::mem::take(&mut requests.fulfillers);
			let diffing = requests.diffing.take();
			requests.dirties = None;
			requests.source = None;
			requests.has_below = 0;
			requests.applied_through = None;
			out.extend(
				fulfillers.into_iter()
					.map(|(fulfiller, _)| fulfiller)
					.chain(diffing.map(|(diff_fulfiller, ..)| diff_fulfiller))
					.map(|fulfiller| (fulfiller, DirtyState::UpToDate, None)),
			);
			return;
		}
		// Only what was passed on and nobody waits for anymore. A request served from the storage never reached the
		// fulfillers, so they keep their last state, or they would drop data that is still used.
		let Requests { requesters, fulfillers, diffing, dirties, source, .. } = requests;
		let unwaited = |dirty_state: &DirtyState| in_cancel_range(*dirty_state, latest, oldest) && !requesters.iter().any(|(_, (waiting, _))| waiting.contains(dirty_state));
		if fulfillers.iter().any(|(_, (passed_on, used))| used.is_some() || !passed_on.iter().all(unwaited)) {
			let mut cancelled: SmallVec<[DirtyState; 8]> = SmallVec::new();
			let mut cancel_ranges: SmallVec<[(DirtyState, Option<u64>); 8]> = SmallVec::new();
			fulfillers.retain(|&fulfiller, (passed_on, used)| {
				cancelled.clear();
				cancelled.extend(passed_on.iter().copied().filter(unwaited));
				if *source == Some(fulfiller) && used.is_none() && cancelled.len() == passed_on.len() { cancelled.clear(); }
				let held = passed_on.iter().copied().filter(|dirty_state| !cancelled.contains(dirty_state)).chain(*used);
				cancel_ranges.clear();
				for_each_unheld_range(held, latest, oldest, |l, o| {
					if cancelled.iter().any(|&dirty_state| in_cancel_range(dirty_state, l, o)) {
						cancel_ranges.push((l, o));
					}
				});
				// What can not be cancelled without what it keeps stays in flight
				passed_on.retain(|&dirty_state| !cancel_ranges.iter().any(|&(l, o)| in_cancel_range(dirty_state, l, o)));
				out.extend(cancel_ranges.drain(..).map(|(l, o)| (fulfiller, l, o)));
				!passed_on.is_empty() || used.is_some()
			});
		}
		if let Some((diff_fulfiller, Some(wanted), _)) = *diffing && unwaited(&wanted) {
			out.push((diff_fulfiller, latest, oldest));
			put_back(dirties.as_mut().expect("The diffs came from here"), diffing.take().expect("It was just found").2);
		}
	}

	pub fn retract_fulfiller(&mut self, from: Entity, param_id: ParamId) -> (bool, bool, Vec<DirtyState>) {
		let Some(requests) = self.requests.get_mut(param_id) else { return (false, false, Vec::new()); };
		if requests.source == Some(from) { requests.source = None; }
		let removed = requests.fulfillers.remove(&from);
		let had_up_to_date = removed.as_ref().is_some_and(|(passed_on, _)| passed_on.contains(&DirtyState::UpToDate));
		let had_older = removed.as_ref().is_some_and(|(passed_on, _)| passed_on.iter().any(|&state| state != DirtyState::UpToDate));
		if let Some((_, _, handed)) = requests.diffing.take()
			&& let Some(dirties) = requests.dirties.as_mut()
		{
			put_back(dirties, handed);
		}
		let mut to_rerequest = BTreeSet::new();
		for (_, (waiting, _)) in requests.requesters.iter() {
			for &dirty_state in waiting {
				let in_flight = requests.fulfillers.iter().any(|(_, (passed_on, _))| passed_on.contains(&dirty_state));
				if !in_flight {
					to_rerequest.insert(dirty_state);
				}
			}
		}
		(had_up_to_date, had_older, to_rerequest.into_iter().collect())
	}
}

// The state of data that lacks the dirties
fn state<D>(dirties: &[(u64, D)]) -> DirtyState {
	dirties.first().map_or(DirtyState::UpToDate, |&(tick, _)| DirtyState::Dirty { tick })
}

// Puts the dirties a diff applier was given back, before the ones of the same tick that came later
fn put_back<D>(dirties: &mut Vec<(u64, D)>, mut handed: Vec<(u64, D)>) {
	handed.append(dirties);
	handed.sort_by_key(|&(tick, _)| tick);
	*dirties = handed;
}

// ============================ Fulfillers ============================

pub enum Fulfilling<DT: DataType> {
	Applied(DT::Data), // The diffs were applied right away
	Applying(Entity), // The diff fulfiller passes the data later
	Requested(Entity), // The fulfiller passes the data later
}

pub struct MissBatch<DT: DataType> {
	pub param_ids: SmallVec<[ParamId; 4]>,
	pub allowed_ticks: SmallVec<[DirtyState; 4]>,
	pub stales: SmallVec<[Option<(DT::Data, SmallVec<[DT::Diff; 1]>)>; 4]>,
	pub diffs_lens: SmallVec<[usize; 4]>,
	pub targets: SmallVec<[SmallVec<[usize; 2]>; 4]>,
	index_map: FxSmallMap<8, (ParamId, DirtyState), usize>,
	stale_used: FxSmallSet<8, ParamId>,
}

impl<DT: DataType> Default for MissBatch<DT> {
	fn default() -> Self {
		Self {
			param_ids: SmallVec::new(),
			allowed_ticks: SmallVec::new(),
			stales: SmallVec::new(),
			diffs_lens: SmallVec::new(),
			targets: SmallVec::new(),
			index_map: FxSmallMap::default(),
			stale_used: FxSmallSet::default(),
		}
	}
}

impl<DT: DataType> MissBatch<DT> {
	pub fn push(
		&mut self,
		idx: usize,
		param_id: ParamId,
		allowed_tick: DirtyState,
		stale_fn: impl FnOnce() -> Option<(DT::Data, SmallVec<[DT::Diff; 1]>)>,
	) {
		let key = (param_id, allowed_tick);
		if let Some(&miss_idx) = self.index_map.get(&key) {
			self.targets[miss_idx].push(idx);
			return;
		}
		let stale = if !self.stale_used.contains(&param_id) {
			let stale = stale_fn();
			if stale.is_some() {
				self.stale_used.insert(param_id);
			}
			stale
		} else {
			None
		};
		let diffs_len = stale.as_ref().map_or(0, |(_, diffs)| diffs.len());
		let miss_idx = self.param_ids.len();
		self.index_map.insert(key, miss_idx);
		self.param_ids.push(param_id);
		self.allowed_ticks.push(allowed_tick);
		self.stales.push(stale);
		self.diffs_lens.push(diffs_len);
		self.targets.push(smallvec::smallvec![idx]);
	}
}

// Reaches the fulfillers of a data type, for any storage to use
#[derive(SystemParam)]
pub struct Fulfillers<'w, 's, DT: DataType> {
	params: ParamSet<'w, 's, (
		(Query<'static, 'static, (Entity, One<&'static mut dyn FulfillerAPI<DT>>)>, DynFulfillerParams<'static, 'static, DT>),
		(Query<'static, 'static, (Entity, One<&'static mut dyn diff_api::FulfillerAPI<DT>>)>, diff_api::DynFulfillerParams<'static, 'static, DT>),
	)>,
}

impl<DT: DataType> Fulfillers<'_, '_, DT> {
	pub fn has_fulfillers(&mut self, requests: &[CostArgs<'_, DT>]) -> SmallVec<[bool; 8]> {
		let mut out = smallvec::smallvec![false; requests.len()];
		if requests.is_empty() { return out; }
		let (fulfillers, mut fulfiller_params) = self.params.p0();
		for (_, fulfiller) in fulfillers.iter() {
			let costs = fulfiller.cost(&mut fulfiller_params, requests);
			for (has, cost) in out.iter_mut().zip(costs) {
				if cost.is_some() { *has = true; }
			}
			if out.iter().all(|&has| has) { break; }
		}
		out
	}

	// Hands the requests to the cheapest fulfillers. That may be a diff fulfiller if there is stale data and diffs that
	// bring it to a state the request allows.
	pub fn request(&mut self, requests: &StorageRequests<DT>, misses: &mut MissBatch<DT>) -> SmallVec<[Option<Fulfilling<DT>>; 4]> {
		let count = misses.param_ids.len();
		let mut results = SmallVec::with_capacity(count);
		if count == 0 { return results; }
		results.resize_with(count, || None);

		let cost_args: SmallVec<[CostArgs<'_, DT>; 8]> = misses.param_ids.iter()
			.zip(&misses.allowed_ticks)
			.map(|(&param_id, &allowed_tick)| CostArgs {
				param_id,
				params: requests.params(param_id).expect("param_id must be allocated"),
				allowed_tick,
			})
			.collect();

		let mut best_regular: SmallVec<[Option<(f32, Entity)>; 8]> = smallvec::smallvec![None; count];
		{
			let (fulfillers, mut fulfiller_params) = self.params.p0();
			for (entity, fulfiller) in fulfillers.iter() {
				let costs = fulfiller.cost(&mut fulfiller_params, &cost_args);
				for (best, cost) in best_regular.iter_mut().zip(costs) {
					if let Some(cost) = cost && best.is_none_or(|(best_cost, _)| cost < best_cost) {
						*best = Some((cost, entity));
					}
				}
			}
		}

		let stale_indices: SmallVec<[usize; 8]> = misses.stales.iter()
			.enumerate()
			.filter_map(|(idx, stale)| stale.is_some().then_some(idx))
			.collect();
		let mut best_diff: SmallVec<[Option<(f32, Entity)>; 8]> = smallvec::smallvec![None; stale_indices.len()];
		if !stale_indices.is_empty() {
			let diff_cost_args: SmallVec<[diff_api::CostArgs<'_, DT>; 8]> = stale_indices.iter().map(|&idx| diff_api::CostArgs {
				param_id: cost_args[idx].param_id,
				params: cost_args[idx].params,
				allowed_tick: cost_args[idx].allowed_tick,
				diffs: &misses.stales[idx].as_ref().expect("stale_indices only tracks Some").1,
			}).collect();
			let (diff_fulfillers, mut diff_fulfiller_params) = self.params.p1();
			for (entity, diff_fulfiller) in diff_fulfillers.iter() {
				let costs = diff_fulfiller.cost(&mut diff_fulfiller_params, &diff_cost_args);
				for (best, cost) in best_diff.iter_mut().zip(costs) {
					if let Some(cost) = cost && best.is_none_or(|(best_cost, _)| cost < best_cost) {
						*best = Some((cost, entity));
					}
				}
			}
		}

		let mut diff_winners: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
		let mut reg_winners: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
		let mut stale_cursor = 0;
		for idx in 0..count {
			let mut picked_diff = None;
			if misses.stales[idx].is_some() {
				if let Some((diff_cost, diff_entity)) = best_diff[stale_cursor]
					&& best_regular[idx].is_none_or(|(reg_cost, _)| diff_cost < reg_cost)
				{
					picked_diff = Some(diff_entity);
				}
				stale_cursor += 1;
			}
			if let Some(diff_entity) = picked_diff {
				diff_winners.push((diff_entity, idx));
			} else {
				// TODO: a failure path, for now a request nothing can fulfill is a bug
				let Some((_, entity)) = best_regular[idx] else {
					panic!("No fulfiller of {} can fulfill the request", std::any::type_name::<DT>());
				};
				reg_winners.push((entity, idx));
			}
		}

		if !diff_winners.is_empty() {
			diff_winners.sort_by_key(|(entity, _)| *entity);
			let (mut diff_fulfillers, mut diff_fulfiller_params) = self.params.p1();
			let mut diff_requests: SmallVec<[Option<diff_api::RequestArgs<DT>>; 4]> = SmallVec::new();
			for chunk in diff_winners.chunk_by(|a, b| a.0 == b.0) {
				let entity = chunk[0].0;
				diff_requests.clear();
				for &(_, idx) in chunk {
					let arg = &cost_args[idx];
					let (data, diffs) = misses.stales[idx].take().expect("diff winner has stale");
					diff_requests.push(Some(diff_api::RequestArgs {
						param_id: arg.param_id,
						params: arg.params.clone(),
						allowed_tick: arg.allowed_tick,
						data,
						diffs,
					}));
				}
				let applied = diff_fulfillers.get_mut(entity).expect("It was just found").1
					.request(&mut diff_fulfiller_params, &mut diff_requests);
				for (&(_, idx), applied) in chunk.iter().zip(applied) {
					results[idx] = Some(applied.map_or(Fulfilling::Applying(entity), Fulfilling::Applied));
				}
			}
		}

		if !reg_winners.is_empty() {
			reg_winners.sort_by_key(|(entity, _)| *entity);
			let (mut fulfillers, mut fulfiller_params) = self.params.p0();
			let mut reg_requests: SmallVec<[Option<RequestArgs<DT>>; 8]> = SmallVec::new();
			for chunk in reg_winners.chunk_by(|a, b| a.0 == b.0) {
				let entity = chunk[0].0;
				reg_requests.clear();
				reg_requests.extend(chunk.iter().map(|&(_, idx)| {
					let arg = &cost_args[idx];
					Some(RequestArgs {
						param_id: arg.param_id,
						params: arg.params.clone(),
						allowed_tick: arg.allowed_tick,
					})
				}));
				fulfillers.get_mut(entity).expect("It was just found").1
					.request(&mut fulfiller_params, &mut reg_requests);
				for &(_, idx) in chunk {
					results[idx] = Some(Fulfilling::Requested(entity));
				}
			}
		}

		results
	}

	pub fn cancel(
		&mut self,
		cancels: &mut [(Entity, ParamId, DirtyState, Option<u64>)],
	) {
		if cancels.is_empty() { return; }
		cancels.sort_by_key(|(entity, ..)| *entity);
		let mut fallback: SmallVec<[(Entity, ParamId, DirtyState, Option<u64>); 8]> = SmallVec::new();
		let mut args: SmallVec<[CancelArgs; 8]> = SmallVec::new();
		{
			let (mut fulfillers, mut fulfiller_params) = self.params.p0();
			for chunk in cancels.chunk_by(|a, b| a.0 == b.0) {
				let entity = chunk[0].0;
				if let Ok((_, mut found)) = fulfillers.get_mut(entity) {
					args.clear();
					args.extend(chunk.iter().map(|&(_, param_id, latest, oldest)| CancelArgs {
						param_id,
						latest,
						oldest,
					}));
					found.cancel(&mut fulfiller_params, &args);
				} else {
					fallback.extend_from_slice(chunk);
				}
			}
		}
		if fallback.is_empty() { return; }
		let (mut diff_fulfillers, mut diff_fulfiller_params) = self.params.p1();
		for chunk in fallback.chunk_by(|a, b| a.0 == b.0) {
			let entity = chunk[0].0;
			if let Ok((_, mut found)) = diff_fulfillers.get_mut(entity) {
				args.clear();
				args.extend(chunk.iter().map(|&(_, param_id, latest, oldest)| CancelArgs {
					param_id,
					latest,
					oldest,
				}));
				found.cancel(&mut diff_fulfiller_params, &args);
			}
		}
	}
}

// ============================ Requesters ============================

// Reaches the requesters of a data type, for any storage to use
#[derive(SystemParam)]
pub struct Requesters<'w, 's, DT: DataType> {
	requesters: Query<'w, 's, One<&'static mut dyn RequesterAPI<DT>>>,
	requester_params: DynRequesterParams<'w, 's, DT>,
}

impl<DT: DataType> Requesters<'_, '_, DT> {
	pub fn pass_data(
		&mut self,
		deliveries: &mut [(Entity, usize, DirtyState)],
		items: &[Option<StoragePassDataArgs<DT>>],
	) {
		if deliveries.is_empty() { return; }
		deliveries.sort_by_key(|(entity, ..)| *entity);
		let mut args: SmallVec<[PassDataArgs<'_, DT>; 8]> = SmallVec::new();
		for chunk in deliveries.chunk_by(|a, b| a.0 == b.0) {
			let entity = chunk[0].0;
			let Ok(mut requester) = self.requesters.get_mut(entity) else { continue; };
			args.clear();
			for &(_, idx, dirty_state) in chunk {
				let item = items[idx].as_ref().expect("accepted index must be Some");
				args.push(PassDataArgs { param_id: item.param_id, dirty_state, data: &item.data });
			}
			requester.pass_data(&mut self.requester_params, &args);
		}
	}

	pub fn pass_diff_data(
		&mut self,
		deliveries: &mut [(Entity, usize, DirtyState)],
		items: &[Option<diff_api::StorageDiffPassDataArgs<DT>>],
	) {
		if deliveries.is_empty() { return; }
		deliveries.sort_by_key(|(entity, ..)| *entity);
		let mut args: SmallVec<[PassDataArgs<'_, DT>; 8]> = SmallVec::new();
		for chunk in deliveries.chunk_by(|a, b| a.0 == b.0) {
			let entity = chunk[0].0;
			let Ok(mut requester) = self.requesters.get_mut(entity) else { continue; };
			args.clear();
			for &(_, idx, dirty_state) in chunk {
				let item = items[idx].as_ref().expect("accepted index must be Some");
				args.push(PassDataArgs { param_id: item.param_id, dirty_state, data: &item.data });
			}
			requester.pass_data(&mut self.requester_params, &args);
		}
	}

	pub fn pass_stored(
		&mut self,
		deliveries: &mut [(Entity, usize, DirtyState)],
		stored: &[(ParamId, &DT::Data)],
	) {
		if deliveries.is_empty() { return; }
		deliveries.sort_by_key(|(entity, ..)| *entity);
		let mut args: SmallVec<[PassDataArgs<'_, DT>; 8]> = SmallVec::new();
		for chunk in deliveries.chunk_by(|a, b| a.0 == b.0) {
			let entity = chunk[0].0;
			let Ok(mut requester) = self.requesters.get_mut(entity) else { continue; };
			args.clear();
			for &(_, idx, dirty_state) in chunk {
				let (param_id, data) = stored[idx];
				args.push(PassDataArgs { param_id, dirty_state, data });
			}
			requester.pass_data(&mut self.requester_params, &args);
		}
	}

	pub fn dirty_data(
		&mut self,
		deliveries: &mut [(Entity, usize)],
		dirtied: &[DirtyDataArgs<'_, DT>],
	) {
		if deliveries.is_empty() { return; }
		deliveries.sort_by_key(|(entity, ..)| *entity);
		let mut args: SmallVec<[DirtyDataArgs<'_, DT>; 8]> = SmallVec::new();
		for chunk in deliveries.chunk_by(|a, b| a.0 == b.0) {
			let entity = chunk[0].0;
			let Ok(mut requester) = self.requesters.get_mut(entity) else { continue; };
			args.clear();
			for &(_, idx) in chunk {
				let dirty = &dirtied[idx];
				args.push(DirtyDataArgs {
					param_id: dirty.param_id,
					last_clean_tick: dirty.last_clean_tick,
					diff: dirty.diff,
				});
			}
			requester.dirty_data(&mut self.requester_params, &args);
		}
	}
}

// ============================ Simple Storage ============================

pub struct StorageRequesterSystemParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> DynParam<StorageRequesterParams<DT>> for StorageRequesterSystemParams<DT> {
	type Param = Fulfillers<'static, 'static, DT>;
}

pub struct StorageFulfillerSystemParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> DynParam<StorageFulfillerParams<DT>> for StorageFulfillerSystemParams<DT> {
	type Param = Requesters<'static, 'static, DT>;
}

#[derive(Resource)]
pub struct Storage<DT: DataType> {
	data: IdMap<ParamId, (DirtyState, DT::Data)>,
	requests: StorageRequests<DT>,
}

impl<DT: DataType> Default for Storage<DT> {
	fn default() -> Self {
		Self {
			data: IdMap::default(),
			requests: StorageRequests::default(),
		}
	}
}

impl<DT: DataType> Storage<DT> {
	pub fn get(&self, params: &DT::Params) -> Option<(DirtyState, DT::Data)> {
		let param_id = self.requests.id(params)?;
		let (dirty_state, data) = self.data.get(param_id)?;
		Some((*dirty_state, data.clone()))
	}
}

impl<DT: DataType> StorageRequesterAPI<DT> for Storage<DT> {
	fn request(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		requester: Entity,
		requests: &[StorageRequestArgs<'_, DT>],
	) -> SmallVec<[(ParamId, Option<(DT::Data, DirtyState)>); 1]> {
		let _zone = span!("simple::StorageRequesterAPI::request");
		let mut out: SmallVec<[(ParamId, Option<(DT::Data, DirtyState)>); 1]> = SmallVec::with_capacity(requests.len());
		let mut param_ids: SmallVec<[ParamId; 4]> = SmallVec::with_capacity(requests.len());
		let mut misses = MissBatch::default();

		for (idx, request) in requests.iter().enumerate() {
			let param_id = self.requests.allocate(request.params);
			param_ids.push(param_id);
			if let Some((dirty_state, data)) = self.data.get(param_id).cloned() && dirty_state >= request.allowed_tick {
				self.requests.request(requester, param_id, request.allowed_tick, Some(dirty_state));
				out.push((param_id, Some((data, dirty_state))));
				continue;
			}
			self.requests.request(requester, param_id, request.allowed_tick, None);
			out.push((param_id, None));
			if self.requests.is_in_flight(param_id, request.allowed_tick) {
				continue;
			}
			let data = &self.data;
			let storage_requests = &self.requests;
			misses.push(idx, param_id, request.allowed_tick, || {
				Some((data.get(param_id)?.1.clone(), storage_requests.diffs(param_id, request.allowed_tick)?))
			});
		}

		if !misses.param_ids.is_empty() {
			let results = storage_params.get::<StorageRequesterSystemParams<DT>>().request(&self.requests, &mut misses);
			for (miss_idx, fulfilling) in results.into_iter().enumerate() {
				let Some(fulfilling) = fulfilling else { continue; };
				let targets = &misses.targets[miss_idx];
				let param_id = misses.param_ids[miss_idx];
				let allowed_tick = misses.allowed_ticks[miss_idx];
				let diffs_len = misses.diffs_lens[miss_idx];
				match fulfilling {
                    Fulfilling::Applied(data) => {
                        let dirty_state = self.requests.applied(param_id, diffs_len);
                        for &req_idx in targets {
							self.requests.request(requester, param_id, requests[req_idx].allowed_tick, Some(dirty_state));
                            out[req_idx].1 = Some((data.clone(), dirty_state));
                        }
						self.data.insert(param_id, (dirty_state, data));
                    }
                    Fulfilling::Applying(diff_fulfiller) => self.requests.diffing(param_id, allowed_tick, diff_fulfiller, diffs_len),
                    Fulfilling::Requested(fulfiller) => self.requests.passed_on(param_id, allowed_tick, fulfiller),
                }
			}
		}

		// A later request for the same params in the same batch may be satisfied by an earlier Applied entry.
		for (idx, request) in requests.iter().enumerate() {
			if out[idx].1.is_some() { continue; }
			let param_id = param_ids[idx];
			if let Some((dirty_state, data)) = self.data.get(param_id).cloned() && dirty_state >= request.allowed_tick {
				self.requests.request(requester, param_id, request.allowed_tick, Some(dirty_state));
				out[idx].1 = Some((data, dirty_state));
			}
		}
		out
	}

	fn cancel(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		requester: Entity,
		cancels: &[CancelArgs],
	) {
		let _zone = span!("simple::StorageRequesterAPI::cancel");
		let mut cancel_grouped: SmallVec<[(Entity, ParamId, DirtyState, Option<u64>); 8]> = SmallVec::new();
		let mut cancel_raw: SmallVec<[(Entity, DirtyState, Option<u64>); 8]> = SmallVec::new();
		for &CancelArgs { param_id, latest, oldest } in cancels {
			cancel_raw.clear();
			self.requests.cancel_into(requester, param_id, latest, oldest, &mut cancel_raw);
			if !self.requests.is_requested(param_id) {
				self.requests.remove_entry(param_id);
				self.data.remove(param_id);
			}
			for (fulfiller, latest, oldest) in cancel_raw.drain(..) {
				cancel_grouped.push((fulfiller, param_id, latest, oldest));
			}
		}
		if !cancel_grouped.is_empty() {
			storage_params.get::<StorageRequesterSystemParams<DT>>().cancel(&mut cancel_grouped);
		}
	}
}

impl<DT: DataType> StorageFulfillerAPI<DT> for Storage<DT> {
	fn pass_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		fulfiller: Entity,
		passes: &mut [Option<StoragePassDataArgs<DT>>],
	) {
		let _zone = span!("simple::Storage::pass_data");
		let mut accepted: SmallVec<[(usize, DirtyState); 8]> = SmallVec::new();
		let mut deliveries: SmallVec<[(Entity, usize, DirtyState); 8]> = SmallVec::new();
		let mut batch_ticks: FxSmallMap<8, ParamId, DirtyState> = FxSmallMap::default();
		for (idx, pass_slot) in passes.iter_mut().enumerate() {
			let Some(pass) = pass_slot.as_ref() else { continue; };
			let Some(dirty_state) = self.requests.answered(fulfiller, pass.param_id, pass.dirty_state) else {
				*pass_slot = None;
				continue;
			};
			let existing_tick = batch_ticks.get(&pass.param_id).copied()
				.or_else(|| self.data.get(pass.param_id).map(|(stored, _)| *stored));
			if existing_tick.is_some_and(|stored| stored > dirty_state) {
				*pass_slot = None;
				continue;
			}
			let Some(requesters) = self.requests.pass_data(fulfiller, pass.param_id, dirty_state) else {
				*pass_slot = None;
				continue;
			};
			for requester in requesters {
				deliveries.push((requester, idx, dirty_state));
			}
			batch_ticks.insert(pass.param_id, dirty_state);
			accepted.push((idx, dirty_state));
		}
		if !deliveries.is_empty() {
			storage_params.get::<StorageFulfillerSystemParams<DT>>().pass_data(&mut deliveries, passes);
		}
		for (idx, dirty_state) in accepted {
			let pass = passes[idx].take().expect("accepted pass must be Some");
			self.data.insert(pass.param_id, (dirty_state, pass.data));
		}
	}

	fn dirty_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		dirtied: &[DirtyDataArgs<'_, DT>],
	) {
		let _zone = span!("simple::Storage::dirty_data");
		let mut deliveries: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
		for (idx, &DirtyDataArgs { param_id, last_clean_tick, diff }) in dirtied.iter().enumerate() {
			if !self.requests.has_dirty(param_id, last_clean_tick) && let Some((dirty_state, _)) = self.data.get_mut(param_id) {
				*dirty_state = (*dirty_state).min(DirtyState::Dirty { tick: last_clean_tick });
			}
			let Some(requesters) = self.requests.dirty_data(param_id, last_clean_tick, diff) else { continue; };
			for requester in requesters {
				deliveries.push((requester, idx));
			}
		}
		if !deliveries.is_empty() {
			storage_params.get::<StorageFulfillerSystemParams<DT>>().dirty_data(&mut deliveries, dirtied);
		}
	}
}

impl<DT: DataType> diff_api::StorageDiffFulfillerAPI<DT> for Storage<DT> {
	fn pass_diff_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		fulfiller: Entity,
		passes: &mut [Option<diff_api::StorageDiffPassDataArgs<DT>>],
	) {
		let _zone = span!("simple::Storage::pass_diff_data");
		let mut accepted: SmallVec<[(usize, DirtyState); 8]> = SmallVec::new();
		let mut deliveries: SmallVec<[(Entity, usize, DirtyState); 8]> = SmallVec::new();
		let mut batch_ticks: FxSmallMap<8, ParamId, DirtyState> = FxSmallMap::default();
		for (idx, pass_slot) in passes.iter_mut().enumerate() {
			let Some(pass) = pass_slot.as_ref() else { continue; };
			let Some(dirty_state) = self.requests.diff_answered(fulfiller, pass.param_id) else {
				*pass_slot = None;
				continue;
			};
			let existing_tick = batch_ticks.get(&pass.param_id).copied()
				.or_else(|| self.data.get(pass.param_id).map(|(stored, _)| *stored));
			if existing_tick.is_some_and(|stored| stored > dirty_state) {
				*pass_slot = None;
				continue;
			}
			let Some(requesters) = self.requests.pass_data(fulfiller, pass.param_id, dirty_state) else {
				*pass_slot = None;
				continue;
			};
			for requester in requesters {
				deliveries.push((requester, idx, dirty_state));
			}
			batch_ticks.insert(pass.param_id, dirty_state);
			accepted.push((idx, dirty_state));
		}
		if !deliveries.is_empty() {
			storage_params.get::<StorageFulfillerSystemParams<DT>>().pass_diff_data(&mut deliveries, passes);
		}
		for (idx, dirty_state) in accepted {
			let pass = passes[idx].take().expect("accepted pass must be Some");
			self.data.insert(pass.param_id, (dirty_state, pass.data));
		}
	}
}

fn pass_applied<DT: DataType>(mut storage: ResMut<Storage<DT>>, mut requesters: Requesters<DT>) {
	let _zone = span!("simple::Storage::pass_applied");
	let storage = &mut *storage;
	let applied = storage.requests.take_applied();
	if applied.is_empty() { return; }
	let mut stored_items: SmallVec<[(ParamId, DirtyState); 8]> = SmallVec::new();
	let mut deliveries: SmallVec<[(Entity, usize, DirtyState); 8]> = SmallVec::new();
	for param_id in applied {
		let Some((dirty_state, _)) = storage.data.get(param_id) else { continue; };
		let dirty_state = *dirty_state;
		let Some(satisfied_requesters) = storage.requests.satisfied(param_id, dirty_state) else { continue; };
		let item_idx = stored_items.len();
		for requester in satisfied_requesters {
			deliveries.push((requester, item_idx, dirty_state));
		}
		stored_items.push((param_id, dirty_state));
	}
	if deliveries.is_empty() { return; }
	let stored_refs: SmallVec<[(ParamId, &DT::Data); 8]> = stored_items.iter().map(|&(param_id, _)| {
		let (_, data) = storage.data.get(param_id).expect("just found");
		(param_id, data)
	}).collect();
	requesters.pass_stored(&mut deliveries, &stored_refs);
}

// What the data of a diff applier was too old for
fn request_again<DT: DataType>(mut storage: ResMut<Storage<DT>>, mut storage_params: DynStorageRequesterParams<DT>) {
	let _zone = span!("simple::Storage::request_again");
	let storage = &mut *storage;
	let mut misses = MissBatch::default();

	for (param_id, allowed_tick) in storage.requests.take_fell_short() {
		// Not if the stored data is enough by now, the requesters that wait get that in the PassData stage
		if storage.data.get(param_id).is_some_and(|(stored, _)| *stored >= allowed_tick) { continue; }
		if !storage.requests.is_waited(param_id, allowed_tick) || storage.requests.is_in_flight(param_id, allowed_tick) { continue; }
		let idx = misses.param_ids.len();
		let data = &storage.data;
		let storage_requests = &storage.requests;
		misses.push(idx, param_id, allowed_tick, || {
			Some((data.get(param_id)?.1.clone(), storage_requests.diffs(param_id, allowed_tick)?))
		});
	}
	if !misses.param_ids.is_empty() {
		let results = storage_params.get::<StorageRequesterSystemParams<DT>>().request(&storage.requests, &mut misses);
		for (miss_idx, fulfilling) in results.into_iter().enumerate() {
			let Some(fulfilling) = fulfilling else { continue; };
			let param_id = misses.param_ids[miss_idx];
			let allowed_tick = misses.allowed_ticks[miss_idx];
			let diffs_len = misses.diffs_lens[miss_idx];
			match fulfilling {
				Fulfilling::Applied(data) => {
					let dirty_state = storage.requests.applied(param_id, diffs_len);
					storage.data.insert(param_id, (dirty_state, data));
				}
				Fulfilling::Applying(diff_fulfiller) => storage.requests.diffing(param_id, allowed_tick, diff_fulfiller, diffs_len),
				Fulfilling::Requested(fulfiller) => storage.requests.passed_on(param_id, allowed_tick, fulfiller),
			}
		}
	}
}

pub trait BileAddSimpleStorage {
	fn add_simple_storage<DT: DataType>(&mut self) -> &mut Self;
}

impl BileAddSimpleStorage for App {
	fn add_simple_storage<DT: DataType>(&mut self) -> &mut Self {
		self.init_resource::<Storage<DT>>()
			.register_component_as::<dyn StorageRequesterAPI<DT>, Storage<DT>>()
			.register_component_as::<dyn StorageFulfillerAPI<DT>, Storage<DT>>()
			.register_component_as::<dyn diff_api::StorageDiffFulfillerAPI<DT>, Storage<DT>>()
			.register_dyn_param::<StorageRequesterParams<DT>, StorageRequesterSystemParams<DT>>()
			.register_dyn_param::<StorageFulfillerParams<DT>, StorageFulfillerSystemParams<DT>>()
			.add_systems(BileDataSchedule, (request_again::<DT>.in_set(BileDataSystemSet::Request), pass_applied::<DT>.in_set(BileDataSystemSet::PassData)))
	}
}
