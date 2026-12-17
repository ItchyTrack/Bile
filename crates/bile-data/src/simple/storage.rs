use std::collections::BTreeSet;
use std::marker::PhantomData;

use rustc_hash::FxHashMap;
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
	cancelled_scratch: Vec<DirtyState>,
	cancel_ranges_scratch: Vec<(DirtyState, Option<u64>)>,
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
			cancelled_scratch: Vec::new(),
			cancel_ranges_scratch: Vec::new(),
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
	// Returns what to cancel at which fulfiller. The params are no longer requested if every requester cancelled.
	pub fn cancel(&mut self, requester: Entity, params: &DT::Params, latest: DirtyState, oldest: Option<u64>) -> Vec<(Entity, DirtyState, Option<u64>)> {
		let Self { requests: all_requests, cancelled_scratch, cancel_ranges_scratch, .. } = self;
		let Some(requests) = all_requests.get_mut(params) else { return Vec::new(); };
		let Some((waiting, usage)) = requests.requesters.get_mut(&requester) else { return Vec::new(); };
		let prev_len = waiting.len();
		waiting.retain(|w| !in_cancel_range(*w, latest, oldest));
		let waited = waiting.len() != prev_len;
		let used = usage.is_some_and(|usage| in_cancel_range(usage, latest, oldest));
		if used { *usage = None; }
		if !waited && !used { return Vec::new(); }
		if waiting.is_empty() && usage.is_none() { requests.requesters.remove(&requester); }
		if requests.requesters.is_empty() {
			let Requests { fulfillers, diffing, .. } = all_requests.remove(params).expect("It was just found");
			return fulfillers.into_keys().chain(diffing.map(|(diff_fulfiller, ..)| diff_fulfiller)).map(|fulfiller| (fulfiller, DirtyState::UpToDate, None)).collect();
		}
		// Only what was passed on and nobody waits for anymore. A request served from the storage never reached the
		// fulfillers, so they keep their last state, or they would drop data that is still used.
		let Requests { requesters, fulfillers, diffing, dirties, source, .. } = requests;
		let unwaited = |dirty_state: &DirtyState| in_cancel_range(*dirty_state, latest, oldest) && !requesters.values().any(|(waiting, _)| waiting.contains(dirty_state));
		let mut cancels = Vec::new();
		if fulfillers.values().any(|(passed_on, used)| used.is_some() || !passed_on.iter().all(unwaited)) {
			fulfillers.retain(|&fulfiller, (passed_on, used)| {
				cancelled_scratch.clear();
				cancelled_scratch.extend(passed_on.iter().copied().filter(unwaited));
				if *source == Some(fulfiller) && used.is_none() && cancelled_scratch.len() == passed_on.len() { cancelled_scratch.clear(); }
				let held = passed_on.iter().copied().filter(|dirty_state| !cancelled_scratch.contains(dirty_state)).chain(*used);
				cancel_ranges_scratch.clear();
				for_each_unheld_range(held, latest, oldest, |l, o| {
					if cancelled_scratch.iter().any(|&dirty_state| in_cancel_range(dirty_state, l, o)) {
						cancel_ranges_scratch.push((l, o));
					}
				});
				// What can not be cancelled without what it keeps stays in flight
				passed_on.retain(|&dirty_state| !cancel_ranges_scratch.iter().any(|&(l, o)| in_cancel_range(dirty_state, l, o)));
				cancels.extend(cancel_ranges_scratch.drain(..).map(|(l, o)| (fulfiller, l, o)));
				!passed_on.is_empty() || used.is_some()
			});
		}
		if let Some((diff_fulfiller, Some(wanted), _)) = *diffing && unwaited(&wanted) {
			cancels.push((diff_fulfiller, latest, oldest));
			put_back(dirties.as_mut().expect("The diffs came from here"), diffing.take().expect("It was just found").2);
		}
		cancels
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

// Reaches the fulfillers of a data type, for any storage to use
#[derive(SystemParam)]
pub struct Fulfillers<'w, 's, DT: DataType> {
	params: ParamSet<'w, 's, (
		(Query<'static, 'static, (Entity, One<&'static mut dyn FulfillerAPI<DT>>)>, DynFulfillerParams<'static, 'static, DT>),
		(Query<'static, 'static, (Entity, One<&'static mut dyn DiffFulfillerAPI<DT>>)>, DynDiffFulfillerParams<'static, 'static, DT>),
	)>,
}

impl<DT: DataType> Fulfillers<'_, '_, DT> {
	// Hands the request to the cheapest fulfiller. That may be a diff fulfiller if there is stale data and diffs that
	// bring it to a state the request allows. It returns the data with them applied right away, or passes it later.
	pub fn request(&mut self, request: Request<DT>, stale: Option<(DT::Data, SmallVec<[DT::Diff; 1]>)>) -> Fulfilling<DT> {
		let fulfiller = {
			let (fulfillers, mut fulfiller_params) = self.params.p0();
			fulfillers.iter()
				.filter_map(|(entity, fulfiller)| Some((fulfiller.cost(&mut fulfiller_params, std::slice::from_ref(&request))[0]?, entity)))
				.min_by(|a, b| a.0.total_cmp(&b.0))
		};
		let diff_fulfiller = stale.as_ref().and_then(|(_, diffs)| {
			let (diff_fulfillers, mut diff_fulfiller_params) = self.params.p1();
			diff_fulfillers.iter()
				.filter_map(|(entity, diff_fulfiller)| {
					Some((diff_fulfiller.cost(&mut diff_fulfiller_params, &[DiffCostArgs { request: &request, diffs }])[0]?, entity))
				})
				.min_by(|a, b| a.0.total_cmp(&b.0))
		});
		if let (Some((cost, entity)), Some((data, diffs))) = (diff_fulfiller, stale) && fulfiller.is_none_or(|(fulfiller_cost, _)| cost < fulfiller_cost) {
			let (mut diff_fulfillers, mut diff_fulfiller_params) = self.params.p1();
			let applied = diff_fulfillers.get_mut(entity).expect("It was just found").1
				.request(&mut diff_fulfiller_params, &mut [Some(DiffRequestArgs { request, data, diffs })])[0].take();
			return applied.map_or(Fulfilling::Applying(entity), Fulfilling::Applied);
		}
		// TODO: a failure path, for now a request nothing can fulfill is a bug
		let Some((_, entity)) = fulfiller else { panic!("No fulfiller of {} can fulfill the request", std::any::type_name::<DT>()); };
		let (mut fulfillers, mut fulfiller_params) = self.params.p0();
		fulfillers.get_mut(entity).expect("It was just found").1.request(&mut fulfiller_params, &mut [Some(request)]);
		Fulfilling::Requested(entity)
	}
	pub fn cancel(&mut self, fulfiller: Entity, params: &DT::Params, latest: DirtyState, oldest: Option<u64>) {
		{
			let (mut fulfillers, mut fulfiller_params) = self.params.p0();
			if let Ok((_, mut found)) = fulfillers.get_mut(fulfiller) {
				found.cancel(&mut fulfiller_params, &[CancelArgs { params, latest, oldest }]);
				return;
			}
		}
		let (mut diff_fulfillers, mut diff_fulfiller_params) = self.params.p1();
		if let Ok((_, mut found)) = diff_fulfillers.get_mut(fulfiller) {
			found.cancel(&mut diff_fulfiller_params, &[CancelArgs { params, latest, oldest }]);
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
	pub fn pass_data(&mut self, requesters: impl IntoIterator<Item = Entity>, params: &DT::Params, dirty_state: DirtyState, data: &DT::Data) {
		for requester in requesters {
			let Ok(mut requester) = self.requesters.get_mut(requester) else { continue; };
			requester.pass_data(&mut self.requester_params, &[PassDataArgs { params, dirty_state, data }]);
		}
	}
	pub fn dirty_data(&mut self, requesters: impl IntoIterator<Item = Entity>, params: &DT::Params, last_clean_tick: u64, diff: Option<&DT::Diff>) {
		for requester in requesters {
			let Ok(mut requester) = self.requesters.get_mut(requester) else { continue; };
			requester.dirty_data(&mut self.requester_params, &[DirtyDataArgs { params, last_clean_tick, diff }]);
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
	fn default() -> Self { Self { data: FxHashMap::default(), requests: StorageRequests::default() } }
}

impl<DT: DataType> Storage<DT> {
	pub fn get(&self, params: &DT::Params) -> Option<(DirtyState, DT::Data)> {
		let (dirty_state, data) = self.data.get(params)?;
		Some((*dirty_state, data.clone()?))
	}
	// Passes the request on to the fulfillers. Returns the data if diffs were applied to the stored data right away.
	fn fulfill(&mut self, storage_params: &mut DynStorageRequesterParams<DT>, request: &Request<DT>) -> Option<(DT::Data, DirtyState)> {
		let stored = self.data.get(&request.params).and_then(|(_, data)| data.as_ref());
		let stale = stored.and_then(|data| Some((data.clone(), self.requests.diffs(request)?)));
		let diffs = stale.as_ref().map_or(0, |(_, diffs)| diffs.len());
		let data = match storage_params.get::<StorageRequesterSystemParams<DT>>().request(request.clone(), stale) {
			Fulfilling::Applied(data) => data,
			Fulfilling::Applying(diff_fulfiller) => { self.requests.diffing(request, diff_fulfiller, diffs); return None; }
			Fulfilling::Requested(fulfiller) => { self.requests.passed_on(request, fulfiller); return None; }
		};
		let dirty_state = self.requests.applied(&request.params, diffs);
		self.data.insert(request.params.clone(), (dirty_state, Some(data.clone())));
		Some((data, dirty_state))
	}
}

impl<DT: DataType> StorageRequesterAPI<DT> for Storage<DT> {
	fn request(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		requester: Entity,
		requests: &[Request<DT>],
	) -> SmallVec<[Option<(DT::Data, DirtyState)>; 1]> {
		let _zone = span!("simple::StorageFulfillerAPI::request");
		let mut out = SmallVec::with_capacity(requests.len());
		for request in requests {
			let stored = self.data.get(&request.params).and_then(|(dirty_state, data)| Some((*dirty_state, data.as_ref()?)));
			if let Some((dirty_state, data)) = stored && dirty_state >= request.allowed_tick {
				self.requests.request(requester, request, Some(dirty_state));
				out.push(Some((data.clone(), dirty_state)));
				continue;
			}
			if self.requests.is_in_flight(request) {
				self.requests.request(requester, request, None);
				out.push(None);
				continue;
			}
			let served = self.fulfill(storage_params, request);
			self.requests.request(requester, request, served.as_ref().map(|(_, dirty_state)| *dirty_state));
			out.push(served);
		}
		out
	}

	fn cancel(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		requester: Entity,
		cancels: &[CancelArgs<'_, DT>],
	) {
		let _zone = span!("simple::StorageFulfillerAPI::cancel");
		for &CancelArgs { params, latest, oldest } in cancels {
			let cancel = self.requests.cancel(requester, params, latest, oldest);
			if !self.requests.is_requested(params) { self.data.remove(params); }
			if cancel.is_empty() { continue; }
			let mut fulfillers = storage_params.get::<StorageRequesterSystemParams<DT>>();
			for (fulfiller, latest, oldest) in cancel {
				fulfillers.cancel(fulfiller, params, latest, oldest);
			}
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
		for pass in passes {
			let Some(StoragePassDataArgs { fulfiller, params, dirty_state, data }) = pass.take() else { continue; };
			let Some(dirty_state) = self.requests.answered(fulfiller, params, dirty_state) else { continue; };
			if self.data.get(params).is_some_and(|(stored, _)| *stored > dirty_state) { continue; }
			let Some(requesters) = self.requests.pass_data(fulfiller, params, dirty_state) else { continue; };
			storage_params.get::<StorageFulfillerSystemParams<DT>>().pass_data(requesters, params, dirty_state, &data);
			self.data.insert(params.clone(), (dirty_state, Some(data)));
		}
	}

	fn dirty_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		dirtied: &[DirtyDataArgs<'_, DT>],
	) {
		let _zone = span!("simple::Storage::dirty_data");
		for &DirtyDataArgs { params, last_clean_tick, diff } in dirtied {
			if !self.requests.has_dirty(params, last_clean_tick) && let Some((dirty_state, _)) = self.data.get_mut(params) {
				*dirty_state = (*dirty_state).min(DirtyState::Dirty { tick: last_clean_tick });
			}
			let Some(requesters) = self.requests.dirty_data(params, last_clean_tick, diff) else { continue; };
			storage_params.get::<StorageFulfillerSystemParams<DT>>().dirty_data(requesters, params, last_clean_tick, diff);
		}
	}
}

fn pass_applied<DT: DataType>(mut storage: ResMut<Storage<DT>>, mut requesters: Requesters<DT>, mut applied: Local<Vec<DT::Params>>) {
	let _zone = span!("simple::Storage::request_again");
	let storage = &mut *storage;
	storage.requests.swap_applied(&mut applied);
	for params in applied.drain(..) {
		let Some((dirty_state, Some(data))) = storage.data.get(&params) else { continue; };
		let Some(satisfied_requesters) = storage.requests.satisfied(&params, *dirty_state) else { continue; };
		requesters.pass_data(satisfied_requesters, &params, *dirty_state, data);
	}
}

// What the data of a diff applier was too old for
fn request_again<DT: DataType>(mut storage: ResMut<Storage<DT>>, mut storage_params: DynStorageRequesterParams<DT>, mut fell_short: Local<Vec<Request<DT>>>) {
	let _zone = span!("simple::Storage::request_again");
	storage.requests.swap_fell_short(&mut fell_short);
	for request in fell_short.drain(..) {
		// Not if the stored data is enough by now, the requesters that wait get that in the PassData stage
		if storage.data.get(&request.params).is_some_and(|(stored, _)| *stored >= request.allowed_tick) { continue; }
		if storage.requests.is_waited(&request) && !storage.requests.is_in_flight(&request) { storage.fulfill(&mut storage_params, &request); }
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
