use std::collections::BTreeSet;
use std::marker::PhantomData;

use rustc_hash::FxHashMap;
use small_map::{FxSmallMap, FxSmallSet};
use smallvec::SmallVec;
use tracy_client::span;

use bevy::{ecs::system::SystemParam, prelude::*};
use bevy_trait_query::{One, RegisterExt};

use crate::dyn_system_params::{DynParam, RegisterDynParam};
use crate::{cancel_range::{for_each_unheld_range, in_cancel_range}, BileDataSchedule, BileDataSystemSet, DataType, DirtyState, Request};
use super::api::{CancelArgs, DirtyDataArgs, DynFulfillerParams, DynRequesterParams, DynStorageFulfillerParams, DynStorageRequesterParams, FulfillerAPI, PassDataArgs, RequesterAPI, StorageFulfillerAPI, StorageFulfillerParams, StoragePassDataArgs, StorageRequesterAPI, StorageRequesterParams};
use super::diff::{DiffCostArgs, DiffFulfillerAPI, DiffRequestArgs, DynDiffFulfillerParams};

// ============================ Storage Requests ============================

// The bookkeeping of the requests a storage got, for any storage to use
pub struct StorageRequests<DT: DataType> {
	requests: FxHashMap<DT::Params, Requests<DT>>,
	applied: Vec<DT::Params>, // The diffs were applied right away, the requesters that wait get the data in the PassData stage
	fell_short: Vec<Request<DT>>, // What the data of a diff applier is too old for, they are requested again in the Request stage
}

struct Requests<DT: DataType> {
	requesters: FxHashMap<Entity, (BTreeSet<DirtyState>, Option<DirtyState>)>, // Requester -> The dirty states it waits for, and the wanted dirty state it uses
	fulfillers: FxHashMap<Entity, (BTreeSet<DirtyState>, Option<DirtyState>)>, // Fulfiller -> What was passed on to it that no data of it satisfied yet, and the freshest of that its last data satisfied. It keeps that.
	diffing: Option<(Entity, Option<DirtyState>, Vec<(u64, Option<DT::Diff>)>)>, // The diff fulfiller that passes the data later, what it was asked for (None if newer data replaced what it works on), and the dirties it was given
	dirties: Option<Vec<(u64, Option<DT::Diff>)>>, // Every other dirty the stored data lacks, by tick. None if that is not known
	source: Option<Entity>, // The fulfiller the stored data came from. It keeps something, or its nodes would drop data that is still used.
	has_below: u64, // The stored data was passed as having every dirty below this tick
	applied_through: Option<u64>, // The tick of the last diff that was applied to the stored data, an older diff can not be applied after it
}

impl<DT: DataType> Default for StorageRequests<DT> {
	fn default() -> Self {
		Self {
			requests: FxHashMap::default(),
			applied: Vec::new(),
			fell_short: Vec::new(),
		}
	}
}

impl<DT: DataType> Default for Requests<DT> {
	fn default() -> Self { Self { requesters: FxHashMap::default(), fulfillers: FxHashMap::default(), diffing: None, dirties: None, source: None, has_below: 0, applied_through: None } }
}

impl<DT: DataType> StorageRequests<DT> {
	pub fn is_requested(&self, params: &DT::Params) -> bool { self.requests.contains_key(params) }
	pub fn request(&mut self, requester: Entity, request: &Request<DT>, served: Option<DirtyState>) {
		let (waiting, usage) = self.requests.entry(request.params.clone()).or_default().requesters.entry(requester).or_default();
		if let Some(dirty_state) = served {
			let mut wanted = request.allowed_tick;
			while waiting.first().is_some_and(|w| *w <= dirty_state) {
				if let Some(w) = waiting.pop_first() { wanted = wanted.max(w); }
			}
			*usage = Some(wanted);
		} else {
			waiting.insert(request.allowed_tick);
		}
	}
	pub fn is_in_flight(&self, request: &Request<DT>) -> bool {
		self.requests.get(&request.params).is_some_and(|requests| requests.fulfillers.values().any(|(passed_on, _)| passed_on.contains(&request.allowed_tick))
			|| requests.diffing.as_ref().is_some_and(|&(_, wanted, _)| wanted == Some(request.allowed_tick)))
	}
	pub fn is_waited(&self, request: &Request<DT>) -> bool {
		self.requests.get(&request.params).is_some_and(|requests| requests.requesters.values().any(|(waiting, _)| waiting.contains(&request.allowed_tick)))
	}
	pub fn passed_on(&mut self, request: &Request<DT>, fulfiller: Entity) {
		self.requests.entry(request.params.clone()).or_default().fulfillers.entry(fulfiller).or_default().0.insert(request.allowed_tick);
	}
	// The first diffs were given to a diff applier that passes the data later
	pub fn diffing(&mut self, request: &Request<DT>, diff_fulfiller: Entity, diffs: usize) {
		let requests = self.requests.get_mut(&request.params).expect("The diffs came from here");
		let handed = requests.dirties.as_mut().expect("The diffs came from here").drain(..diffs).collect();
		requests.diffing = Some((diff_fulfiller, Some(request.allowed_tick), handed));
	}
	// The diffs that bring the stored data to a state the request allows. These are the first dirties, whole ticks up to
	// the first dirty without a diff. None while a diff applier works on the data, one is enough.
	pub fn diffs(&self, request: &Request<DT>) -> Option<SmallVec<[DT::Diff; 1]>> {
		let dirties = self.requests.get(&request.params).filter(|requests| requests.diffing.is_none())?.dirties.as_ref()?;
		let blocked = dirties.iter().find(|(_, diff)| diff.is_none()).map(|&(tick, _)| tick);
		let (applicable, rest) = dirties.split_at(dirties.partition_point(|&(tick, _)| blocked.is_none_or(|blocked| tick < blocked)));
		if applicable.is_empty() || !state(rest).satisfies(request.allowed_tick) { return None; }
		Some(applicable.iter().map(|(_, diff)| diff.clone().expect("It is before the first dirty without a diff")).collect())
	}
	// The first diffs were applied right away. Returns the state of the data now.
	pub fn applied(&mut self, params: &DT::Params, diffs: usize) -> DirtyState {
		let requests = self.requests.get_mut(params).expect("The diffs came from here");
		let dirties = requests.dirties.as_mut().expect("The diffs came from here");
		requests.applied_through = dirties.drain(..diffs).last().map(|(tick, _)| tick);
		self.applied.push(params.clone());
		state(dirties)
	}
	pub fn take_applied(&mut self) -> Vec<DT::Params> { std::mem::take(&mut self.applied) }
	pub fn take_fell_short(&mut self) -> Vec<Request<DT>> { std::mem::take(&mut self.fell_short) }
	pub fn swap_applied(&mut self, out: &mut Vec<DT::Params>) {
		out.clear();
		std::mem::swap(&mut self.applied, out);
	}
	pub fn swap_fell_short(&mut self, out: &mut Vec<Request<DT>>) {
		out.clear();
		std::mem::swap(&mut self.fell_short, out);
	}
	// A fulfiller passed data, even if it is older than the stored data. Returns the state the data has, or None if it is
	// not to be stored: the params are not requested, the fulfiller was not asked, or newer data replaced what a diff
	// applier worked on.
	pub fn answered(&mut self, fulfiller: Entity, params: &DT::Params, dirty_state: DirtyState) -> Option<DirtyState> {
		let requests = self.requests.get_mut(params)?;
		if requests.diffing.as_ref().is_some_and(|&(diff_fulfiller, ..)| diff_fulfiller == fulfiller) {
			// It lacks the dirties it was not given, the state it was passed with means nothing
			let (_, wanted, handed) = requests.diffing.take().expect("It was just found");
			let dirties = requests.dirties.as_mut().expect("The diffs came from here");
			// An older diff that came meanwhile can not be applied after the ones it was given
			if let Some(&(last, _)) = handed.last() {
				requests.applied_through = Some(last);
				for (_, diff) in dirties.iter_mut().filter(|(tick, _)| *tick <= last) { *diff = None; }
			}
			let dirty_state = state(dirties);
			// A diff applier passes its data once. So what the data is too old for is requested again.
			if let Some(wanted) = wanted && !dirty_state.satisfies(wanted) { self.fell_short.push(Request::new(params.clone(), wanted)); }
			return wanted.and(Some(dirty_state));
		}
		let (passed_on, used) = requests.fulfillers.get_mut(&fulfiller)?;
		let mut wanted = None;
		while passed_on.first().is_some_and(|w| *w <= dirty_state) {
			wanted = passed_on.pop_first();
		}
		if let Some(wanted) = wanted { *used = Some(wanted); }
		Some(dirty_state)
	}
	// New data of the fulfiller was stored. Returns the requesters that waited for something it satisfies
	pub fn pass_data(&mut self, fulfiller: Entity, params: &DT::Params, dirty_state: DirtyState) -> Option<impl Iterator<Item = Entity> + '_> {
		let requests = self.requests.get_mut(params)?;
		// Not for what a diff applier passed, that is still the data of the fulfiller it came from
		if requests.fulfillers.contains_key(&fulfiller) {
			requests.source = Some(fulfiller);
			requests.has_below = match dirty_state { DirtyState::Dirty { tick } => tick, DirtyState::UpToDate => 0 };
			requests.applied_through = None;
		}
		// A diff applier works on older data, what it passes is dropped and what this is not enough for is requested again
		if let Some((_, wanted, handed)) = &mut requests.diffing && let Some(wanted) = wanted.take() {
			self.fell_short.push(Request::new(params.clone(), wanted));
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
		self.satisfied(params, dirty_state)
	}
	// Returns the requesters that waited for something the stored data satisfies
	pub fn satisfied(&mut self, params: &DT::Params, dirty_state: DirtyState) -> Option<impl Iterator<Item = Entity> + '_> {
		let requests = self.requests.get_mut(params)?;
		// The freshest request of a requester the data satisfies is what it uses
		Some(requests.requesters.iter_mut().filter_map(move |(&requester, (waiting, usage))| {
			let mut wanted = None;
			while waiting.first().is_some_and(|w| *w <= dirty_state) {
				wanted = waiting.pop_first();
			}
			*usage = Some(wanted?);
			Some(requester)
		}))
	}
	// Returns the requesters that hold the data
	pub fn dirty_data(&mut self, params: &DT::Params, last_clean_tick: u64, diff: Option<&DT::Diff>) -> Option<impl Iterator<Item = Entity> + '_> {
		let requests = self.requests.get_mut(params)?;
		if let Some(dirties) = &mut requests.dirties && last_clean_tick >= requests.has_below {
			// A diff can not be applied after a newer one
			let diff = diff.filter(|_| requests.applied_through.is_none_or(|applied_through| last_clean_tick > applied_through));
			dirties.insert(dirties.partition_point(|&(tick, _)| tick <= last_clean_tick), (last_clean_tick, diff.cloned()));
		}
		Some(requests.requesters.keys().copied())
	}
	// If the stored data was passed as having the dirty already, it came late
	pub fn has_dirty(&self, params: &DT::Params, last_clean_tick: u64) -> bool {
		self.requests.get(params).is_some_and(|requests| last_clean_tick < requests.has_below)
	}
	// Appends what to cancel at which fulfiller into `out`. The params are no longer requested if every requester cancelled.
	pub fn cancel_into(
		&mut self,
		requester: Entity,
		params: &DT::Params,
		latest: DirtyState,
		oldest: Option<u64>,
		out: &mut SmallVec<[(Entity, DirtyState, Option<u64>); 8]>,
	) {
		let Some(requests) = self.requests.get_mut(params) else { return; };
		let Some((waiting, usage)) = requests.requesters.get_mut(&requester) else { return; };
		let prev_len = waiting.len();
		waiting.retain(|w| !in_cancel_range(*w, latest, oldest));
		let waited = waiting.len() != prev_len;
		let used = usage.is_some_and(|usage| in_cancel_range(usage, latest, oldest));
		if used { *usage = None; }
		if !waited && !used { return; }
		if waiting.is_empty() && usage.is_none() { requests.requesters.remove(&requester); }
		if requests.requesters.is_empty() {
			let Requests { fulfillers, diffing, .. } = self.requests.remove(params).expect("It was just found");
			out.extend(fulfillers.into_keys().chain(diffing.map(|(diff_fulfiller, ..)| diff_fulfiller)).map(|fulfiller| (fulfiller, DirtyState::UpToDate, None)));
			return;
		}
		// Only what was passed on and nobody waits for anymore. A request served from the storage never reached the
		// fulfillers, so they keep their last state, or they would drop data that is still used.
		let Requests { requesters, fulfillers, diffing, dirties, source, .. } = requests;
		let unwaited = |dirty_state: &DirtyState| in_cancel_range(*dirty_state, latest, oldest) && !requesters.values().any(|(waiting, _)| waiting.contains(dirty_state));
		if fulfillers.values().any(|(passed_on, used)| used.is_some() || !passed_on.iter().all(unwaited)) {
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
	pub requests: SmallVec<[Request<DT>; 4]>,
	pub stales: SmallVec<[Option<(DT::Data, SmallVec<[DT::Diff; 1]>)>; 4]>,
	pub diffs_lens: SmallVec<[usize; 4]>,
	pub targets: SmallVec<[SmallVec<[usize; 2]>; 4]>,
	index_map: FxSmallMap<8, (DT::Params, DirtyState), usize>,
	stale_used: FxSmallSet<8, DT::Params>,
}

impl<DT: DataType> Default for MissBatch<DT> {
	fn default() -> Self {
		Self {
			requests: SmallVec::new(),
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
		request: &Request<DT>,
		stale_fn: impl FnOnce() -> Option<(DT::Data, SmallVec<[DT::Diff; 1]>)>,
	) {
		let key = (request.params.clone(), request.allowed_tick);
		if let Some(&miss_idx) = self.index_map.get(&key) {
			self.targets[miss_idx].push(idx);
			return;
		}
		let stale = if !self.stale_used.contains(&request.params) {
			let stale = stale_fn();
			if stale.is_some() {
				self.stale_used.insert(request.params.clone());
			}
			stale
		} else {
			None
		};
		let diffs_len = stale.as_ref().map_or(0, |(_, diffs)| diffs.len());
		let miss_idx = self.requests.len();
		self.index_map.insert(key, miss_idx);
		self.requests.push(request.clone());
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
		(Query<'static, 'static, (Entity, One<&'static mut dyn DiffFulfillerAPI<DT>>)>, DynDiffFulfillerParams<'static, 'static, DT>),
	)>,
}

impl<DT: DataType> Fulfillers<'_, '_, DT> {
	pub fn has_fulfillers(&mut self, requests: &[Request<DT>]) -> SmallVec<[bool; 8]> {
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
	pub fn request(&mut self, misses: &mut MissBatch<DT>) -> SmallVec<[Option<Fulfilling<DT>>; 4]> {
		let count = misses.requests.len();
		let mut results = SmallVec::with_capacity(count);
		if count == 0 { return results; }
		results.resize_with(count, || None);

		let mut best_regular: SmallVec<[Option<(f32, Entity)>; 8]> = smallvec::smallvec![None; count];
		{
			let (fulfillers, mut fulfiller_params) = self.params.p0();
			for (entity, fulfiller) in fulfillers.iter() {
				let costs = fulfiller.cost(&mut fulfiller_params, &misses.requests);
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
			let diff_cost_args: SmallVec<[DiffCostArgs<'_, DT>; 8]> = stale_indices.iter().map(|&idx| DiffCostArgs {
				request: &misses.requests[idx],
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
			let mut diff_requests: SmallVec<[Option<DiffRequestArgs<DT>>; 4]> = SmallVec::new();
			for chunk in diff_winners.chunk_by(|a, b| a.0 == b.0) {
				let entity = chunk[0].0;
				diff_requests.clear();
				for &(_, idx) in chunk {
					let request = misses.requests[idx].clone();
					let (data, diffs) = misses.stales[idx].take().expect("diff winner has stale");
					diff_requests.push(Some(DiffRequestArgs { request, data, diffs }));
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
			let mut reg_requests: SmallVec<[Option<Request<DT>>; 8]> = SmallVec::new();
			for chunk in reg_winners.chunk_by(|a, b| a.0 == b.0) {
				let entity = chunk[0].0;
				reg_requests.clear();
				reg_requests.extend(chunk.iter().map(|&(_, idx)| Some(misses.requests[idx].clone())));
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
		cancels: &mut [(Entity, usize, DirtyState, Option<u64>)],
		params: &[&DT::Params],
	) {
		if cancels.is_empty() { return; }
		cancels.sort_by_key(|(entity, ..)| *entity);
		let mut fallback: SmallVec<[(Entity, usize, DirtyState, Option<u64>); 8]> = SmallVec::new();
		let mut args: SmallVec<[CancelArgs<'_, DT>; 8]> = SmallVec::new();
		{
			let (mut fulfillers, mut fulfiller_params) = self.params.p0();
			for chunk in cancels.chunk_by(|a, b| a.0 == b.0) {
				let entity = chunk[0].0;
				if let Ok((_, mut found)) = fulfillers.get_mut(entity) {
					args.clear();
					args.extend(chunk.iter().map(|&(_, param_idx, latest, oldest)| CancelArgs {
						params: params[param_idx],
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
				args.extend(chunk.iter().map(|&(_, param_idx, latest, oldest)| CancelArgs {
					params: params[param_idx],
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
		items: &[Option<StoragePassDataArgs<'_, DT>>],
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
				args.push(PassDataArgs { params: item.params, dirty_state, data: &item.data });
			}
			requester.pass_data(&mut self.requester_params, &args);
		}
	}

	pub fn pass_stored(
		&mut self,
		deliveries: &mut [(Entity, usize, DirtyState)],
		stored: &[(&DT::Params, &DT::Data)],
	) {
		if deliveries.is_empty() { return; }
		deliveries.sort_by_key(|(entity, ..)| *entity);
		let mut args: SmallVec<[PassDataArgs<'_, DT>; 8]> = SmallVec::new();
		for chunk in deliveries.chunk_by(|a, b| a.0 == b.0) {
			let entity = chunk[0].0;
			let Ok(mut requester) = self.requesters.get_mut(entity) else { continue; };
			args.clear();
			for &(_, idx, dirty_state) in chunk {
				let (params, data) = stored[idx];
				args.push(PassDataArgs { params, dirty_state, data });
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
					params: dirty.params,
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
	data: FxHashMap<DT::Params, (DirtyState, Option<DT::Data>)>,
	requests: StorageRequests<DT>,
}

impl<DT: DataType> Default for Storage<DT> {
	fn default() -> Self {
		Self {
			data: FxHashMap::default(),
			requests: StorageRequests::default(),
		}
	}
}

impl<DT: DataType> Storage<DT> {
	pub fn get(&self, params: &DT::Params) -> Option<(DirtyState, DT::Data)> {
		let (dirty_state, data) = self.data.get(params)?;
		Some((*dirty_state, data.clone()?))
	}
}

impl<DT: DataType> StorageRequesterAPI<DT> for Storage<DT> {
	fn request(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		requester: Entity,
		requests: &[Request<DT>],
	) -> SmallVec<[Option<(DT::Data, DirtyState)>; 1]> {
		let _zone = span!("simple::StorageRequesterAPI::request");
		let mut out: SmallVec<[Option<(DT::Data, DirtyState)>; 1]> = SmallVec::with_capacity(requests.len());
		out.resize_with(requests.len(), || None);
		let mut misses = MissBatch::default();

		for (idx, request) in requests.iter().enumerate() {
			let stored = self.data.get(&request.params).and_then(|(dirty_state, data)| Some((*dirty_state, data.as_ref()?)));
			if let Some((dirty_state, data)) = stored && dirty_state >= request.allowed_tick {
				self.requests.request(requester, request, Some(dirty_state));
				out[idx] = Some((data.clone(), dirty_state));
				continue;
			}
			self.requests.request(requester, request, None);
			if self.requests.is_in_flight(request) {
				continue;
			}
			let data = &self.data;
			let storage_requests = &self.requests;
			misses.push(idx, request, || {
				let stored = data.get(&request.params).and_then(|(_, data)| data.as_ref())?;
				Some((stored.clone(), storage_requests.diffs(request)?))
			});
		}

		if !misses.requests.is_empty() {
			let results = storage_params.get::<StorageRequesterSystemParams<DT>>().request(&mut misses);
			for (miss_idx, fulfilling) in results.into_iter().enumerate() {
				let Some(fulfilling) = fulfilling else { continue; };
				let targets = &misses.targets[miss_idx];
				let request = &misses.requests[miss_idx];
				let diffs_len = misses.diffs_lens[miss_idx];
				match fulfilling {
					Fulfilling::Applied(data) => {
						let dirty_state = self.requests.applied(&request.params, diffs_len);
						self.data.insert(request.params.clone(), (dirty_state, Some(data.clone())));
						let mut remaining = targets.len();
						let mut data = Some(data);
						for &req_idx in targets {
							self.requests.request(requester, &requests[req_idx], Some(dirty_state));
							remaining -= 1;
							let item_data = if remaining == 0 {
								data.take().expect("last target")
							} else {
								data.as_ref().expect("still present").clone()
							};
							out[req_idx] = Some((item_data, dirty_state));
						}
					}
					Fulfilling::Applying(diff_fulfiller) => self.requests.diffing(request, diff_fulfiller, diffs_len),
					Fulfilling::Requested(fulfiller) => self.requests.passed_on(request, fulfiller),
				}
			}
		}

		// A later request for the same params in the same batch may be satisfied by an earlier Applied entry.
		for (idx, request) in requests.iter().enumerate() {
			if out[idx].is_some() { continue; }
			let stored = self.data.get(&request.params).and_then(|(dirty_state, data)| Some((*dirty_state, data.as_ref()?)));
			if let Some((dirty_state, data)) = stored && dirty_state >= request.allowed_tick {
				self.requests.request(requester, request, Some(dirty_state));
				out[idx] = Some((data.clone(), dirty_state));
			}
		}
		out
	}

	fn cancel(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		requester: Entity,
		cancels: &[CancelArgs<'_, DT>],
	) {
		let _zone = span!("simple::StorageRequesterAPI::cancel");
		let mut cancel_grouped: SmallVec<[(Entity, usize, DirtyState, Option<u64>); 8]> = SmallVec::new();
		let mut cancel_raw: SmallVec<[(Entity, DirtyState, Option<u64>); 8]> = SmallVec::new();
		let mut param_refs: SmallVec<[&DT::Params; 8]> = SmallVec::with_capacity(cancels.len());
		for (param_idx, &CancelArgs { params, latest, oldest }) in cancels.iter().enumerate() {
			param_refs.push(params);
			cancel_raw.clear();
			self.requests.cancel_into(requester, params, latest, oldest, &mut cancel_raw);
			if !self.requests.is_requested(params) { self.data.remove(params); }
			for (fulfiller, latest, oldest) in cancel_raw.drain(..) {
				cancel_grouped.push((fulfiller, param_idx, latest, oldest));
			}
		}
		if !cancel_grouped.is_empty() {
			storage_params.get::<StorageRequesterSystemParams<DT>>().cancel(&mut cancel_grouped, &param_refs);
		}
	}
}

impl<DT: DataType> StorageFulfillerAPI<DT> for Storage<DT> {
	fn pass_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		passes: &mut [Option<StoragePassDataArgs<'_, DT>>],
	) {
		let _zone = span!("simple::Storage::pass_data");
		let mut accepted: SmallVec<[(usize, DirtyState); 8]> = SmallVec::new();
		let mut deliveries: SmallVec<[(Entity, usize, DirtyState); 8]> = SmallVec::new();
		for (idx, pass_slot) in passes.iter_mut().enumerate() {
			let Some(pass) = pass_slot.as_ref() else { continue; };
			let Some(dirty_state) = self.requests.answered(pass.fulfiller, pass.params, pass.dirty_state) else {
				*pass_slot = None;
				continue;
			};
			if self.data.get(pass.params).is_some_and(|(stored, _)| *stored > dirty_state) {
				*pass_slot = None;
				continue;
			}
			let Some(requesters) = self.requests.pass_data(pass.fulfiller, pass.params, dirty_state) else {
				*pass_slot = None;
				continue;
			};
			for requester in requesters {
				deliveries.push((requester, idx, dirty_state));
			}
			self.data.insert(pass.params.clone(), (dirty_state, None));
			accepted.push((idx, dirty_state));
		}
		if !deliveries.is_empty() {
			storage_params.get::<StorageFulfillerSystemParams<DT>>().pass_data(&mut deliveries, passes);
		}
		for (idx, dirty_state) in accepted {
			let pass = passes[idx].take().expect("accepted pass must be Some");
			self.data.insert(pass.params.clone(), (dirty_state, Some(pass.data)));
		}
	}

	fn dirty_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		dirtied: &[DirtyDataArgs<'_, DT>],
	) {
		let _zone = span!("simple::Storage::dirty_data");
		let mut deliveries: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
		for (idx, &DirtyDataArgs { params, last_clean_tick, diff }) in dirtied.iter().enumerate() {
			if !self.requests.has_dirty(params, last_clean_tick) && let Some((dirty_state, _)) = self.data.get_mut(params) {
				*dirty_state = (*dirty_state).min(DirtyState::Dirty { tick: last_clean_tick });
			}
			let Some(requesters) = self.requests.dirty_data(params, last_clean_tick, diff) else { continue; };
			for requester in requesters {
				deliveries.push((requester, idx));
			}
		}
		if !deliveries.is_empty() {
			storage_params.get::<StorageFulfillerSystemParams<DT>>().dirty_data(&mut deliveries, dirtied);
		}
	}
}

fn pass_applied<DT: DataType>(mut storage: ResMut<Storage<DT>>, mut requesters: Requesters<DT>) {
	let _zone = span!("simple::Storage::pass_applied");
	let storage = &mut *storage;
	let applied = storage.requests.take_applied();
	if applied.is_empty() { return; }
	let mut stored_items: SmallVec<[(DT::Params, DirtyState); 8]> = SmallVec::new();
	let mut deliveries: SmallVec<[(Entity, usize, DirtyState); 8]> = SmallVec::new();
	for params in applied {
		let Some((dirty_state, Some(_))) = storage.data.get(&params) else { continue; };
		let dirty_state = *dirty_state;
		let Some(satisfied_requesters) = storage.requests.satisfied(&params, dirty_state) else { continue; };
		let item_idx = stored_items.len();
		for requester in satisfied_requesters {
			deliveries.push((requester, item_idx, dirty_state));
		}
		stored_items.push((params, dirty_state));
	}
	if deliveries.is_empty() { return; }
	let stored_refs: SmallVec<[(&DT::Params, &DT::Data); 8]> = stored_items.iter().map(|(params, _)| {
		let (stored_params, (_, data)) = storage.data.get_key_value(params).expect("just found");
		(stored_params, data.as_ref().expect("just found"))
	}).collect();
	requesters.pass_stored(&mut deliveries, &stored_refs);
}

// What the data of a diff applier was too old for
fn request_again<DT: DataType>(mut storage: ResMut<Storage<DT>>, mut storage_params: DynStorageRequesterParams<DT>) {
	let _zone = span!("simple::Storage::request_again");
	let storage = &mut *storage;
	let mut misses = MissBatch::default();

	for request in storage.requests.take_fell_short() {
		// Not if the stored data is enough by now, the requesters that wait get that in the PassData stage
		if storage.data.get(&request.params).is_some_and(|(stored, _)| *stored >= request.allowed_tick) { continue; }
		if !storage.requests.is_waited(&request) || storage.requests.is_in_flight(&request) { continue; }
		let idx = misses.requests.len();
		let data = &storage.data;
		let storage_requests = &storage.requests;
		misses.push(idx, &request, || {
			let stored = data.get(&request.params).and_then(|(_, data)| data.as_ref())?;
			Some((stored.clone(), storage_requests.diffs(&request)?))
		});
	}
	if !misses.requests.is_empty() {
		let results = storage_params.get::<StorageRequesterSystemParams<DT>>().request(&mut misses);
		for (miss_idx, fulfilling) in results.into_iter().enumerate() {
			let Some(fulfilling) = fulfilling else { continue; };
			let request = &misses.requests[miss_idx];
			let diffs_len = misses.diffs_lens[miss_idx];
			match fulfilling {
				Fulfilling::Applied(data) => {
					let dirty_state = storage.requests.applied(&request.params, diffs_len);
					storage.data.insert(request.params.clone(), (dirty_state, Some(data)));
				}
				Fulfilling::Applying(diff_fulfiller) => storage.requests.diffing(request, diff_fulfiller, diffs_len),
				Fulfilling::Requested(fulfiller) => storage.requests.passed_on(request, fulfiller),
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
			.register_dyn_param::<StorageRequesterParams<DT>, StorageRequesterSystemParams<DT>>()
			.register_dyn_param::<StorageFulfillerParams<DT>, StorageFulfillerSystemParams<DT>>()
			.add_systems(BileDataSchedule, (request_again::<DT>.in_set(BileDataSystemSet::Request), pass_applied::<DT>.in_set(BileDataSystemSet::PassData)))
	}
}
