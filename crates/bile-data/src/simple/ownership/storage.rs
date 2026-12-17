use std::collections::BTreeSet;
use std::marker::PhantomData;

use bevy::{ecs::system::SystemParam, prelude::*};
use bevy_trait_query::{One, RegisterExt};
use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use tracy_client::span;

use crate::{
	BileDataSchedule, BileDataSystemSet, DataType, DirtyState, Request,
	cancel_range::{for_each_unheld_range, in_cancel_range},
	dyn_system_params::{DynParam, RegisterDynParam},
};
use super::super::{
	api::{
		CancelArgs, DirtyDataArgs, DynFulfillerParams, DynRequesterParams, DynStorageFulfillerParams,
		DynStorageRequesterParams, FulfillerAPI, PassDataArgs, RequesterAPI, StorageFulfillerAPI,
		StorageFulfillerParams, StoragePassDataArgs, StorageRequesterAPI, StorageRequesterParams,
	},
	diff::{DiffCostArgs, DiffFulfillerAPI, DiffRequestArgs, DynDiffFulfillerParams},
};
use super::api::{
	DynOwnershipFulfillerParams, DynStorageOwnershipParams, GainOwnershipArgs, OwnershipFulfillerAPI,
	StorageOwnershipAPI, StorageOwnershipParams, TransferArgs,
};

// ============================ Storage Requests ============================

struct StorageRequests<DT: DataType> {
	requests: FxHashMap<DT::Params, Requests<DT>>,
	applied: Vec<DT::Params>,
	fell_short: Vec<Request<DT>>,
	cancelled_scratch: Vec<DirtyState>,
	cancel_ranges_scratch: Vec<(DirtyState, Option<u64>)>,
}

struct Requests<DT: DataType> {
	requesters: FxHashMap<Entity, (BTreeSet<DirtyState>, Option<DirtyState>)>,
	fulfillers: FxHashMap<Entity, (BTreeSet<DirtyState>, Option<DirtyState>)>,
	diffing: Option<(Entity, Option<DirtyState>, Vec<(u64, Option<DT::Diff>)>)>,
	dirties: Option<Vec<(u64, Option<DT::Diff>)>>,
	source: Option<Entity>,
	has_below: u64,
	applied_through: Option<u64>,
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
	fn default() -> Self {
		Self {
			requesters: FxHashMap::default(),
			fulfillers: FxHashMap::default(),
			diffing: None,
			dirties: None,
			source: None,
			has_below: 0,
			applied_through: None,
		}
	}
}

impl<DT: DataType> StorageRequests<DT> {
	fn is_requested(&self, params: &DT::Params) -> bool { self.requests.contains_key(params) }

	fn request(&mut self, requester: Entity, request: &Request<DT>, served: Option<DirtyState>) {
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

	fn is_in_flight(&self, request: &Request<DT>) -> bool {
		self.requests.get(&request.params).is_some_and(|requests| {
			requests.fulfillers.values().any(|(passed_on, _)| passed_on.contains(&request.allowed_tick))
				|| requests.diffing.as_ref().is_some_and(|&(_, wanted, _)| wanted == Some(request.allowed_tick))
		})
	}

	fn is_waited(&self, request: &Request<DT>) -> bool {
		self.requests.get(&request.params).is_some_and(|requests| requests.requesters.values().any(|(waiting, _)| waiting.contains(&request.allowed_tick)))
	}

	fn passed_on(&mut self, request: &Request<DT>, fulfiller: Entity) {
		self.requests.entry(request.params.clone()).or_default().fulfillers.entry(fulfiller).or_default().0.insert(request.allowed_tick);
	}

	fn diffing(&mut self, request: &Request<DT>, diff_fulfiller: Entity, diffs: usize) {
		let requests = self.requests.get_mut(&request.params).expect("The diffs came from here");
		let handed = requests.dirties.as_mut().expect("The diffs came from here").drain(..diffs).collect();
		requests.diffing = Some((diff_fulfiller, Some(request.allowed_tick), handed));
	}

	fn diffs(&self, request: &Request<DT>) -> Option<SmallVec<[DT::Diff; 1]>> {
		let dirties = self.requests.get(&request.params).filter(|requests| requests.diffing.is_none())?.dirties.as_ref()?;
		let blocked = dirties.iter().find(|(_, diff)| diff.is_none()).map(|&(tick, _)| tick);
		let (applicable, rest) = dirties.split_at(dirties.partition_point(|&(tick, _)| blocked.is_none_or(|blocked| tick < blocked)));
		if applicable.is_empty() || !state(rest).satisfies(request.allowed_tick) { return None; }
		Some(applicable.iter().map(|(_, diff)| diff.clone().expect("It is before the first dirty without a diff")).collect())
	}

	fn applied(&mut self, params: &DT::Params, diffs: usize) -> DirtyState {
		let requests = self.requests.get_mut(params).expect("The diffs came from here");
		let dirties = requests.dirties.as_mut().expect("The diffs came from here");
		requests.applied_through = dirties.drain(..diffs).last().map(|(tick, _)| tick);
		self.applied.push(params.clone());
		state(dirties)
	}

	fn swap_applied(&mut self, out: &mut Vec<DT::Params>) {
		out.clear();
		std::mem::swap(&mut self.applied, out);
	}

	fn swap_fell_short(&mut self, out: &mut Vec<Request<DT>>) {
		out.clear();
		std::mem::swap(&mut self.fell_short, out);
	}

	fn answered(&mut self, fulfiller: Entity, params: &DT::Params, dirty_state: DirtyState) -> Option<DirtyState> {
		let requests = self.requests.get_mut(params)?;
		if requests.diffing.as_ref().is_some_and(|&(diff_fulfiller, ..)| diff_fulfiller == fulfiller) {
			let (_, wanted, handed) = requests.diffing.take().expect("It was just found");
			let dirties = requests.dirties.as_mut().expect("The diffs came from here");
			if let Some(&(last, _)) = handed.last() {
				requests.applied_through = Some(last);
				for (_, diff) in dirties.iter_mut().filter(|(tick, _)| *tick <= last) { *diff = None; }
			}
			let dirty_state = state(dirties);
			if let Some(wanted) = wanted && !dirty_state.satisfies(wanted) {
				self.fell_short.push(Request::new(params.clone(), wanted));
			}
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

	fn pass_data(&mut self, fulfiller: Entity, params: &DT::Params, dirty_state: DirtyState) -> Option<impl Iterator<Item = Entity> + '_> {
		let requests = self.requests.get_mut(params)?;
		if requests.fulfillers.contains_key(&fulfiller) {
			requests.source = Some(fulfiller);
			requests.has_below = match dirty_state { DirtyState::Dirty { tick } => tick, DirtyState::UpToDate => 0 };
			requests.applied_through = None;
		}
		if let Some((_, wanted, handed)) = &mut requests.diffing && let Some(wanted) = wanted.take() {
			self.fell_short.push(Request::new(params.clone(), wanted));
			put_back(requests.dirties.as_mut().expect("The diffs came from here"), std::mem::take(handed));
		}
		match (&mut requests.dirties, dirty_state) {
			(dirties, DirtyState::UpToDate) => *dirties = Some(Vec::new()),
			(Some(dirties), DirtyState::Dirty { tick }) => {
				dirties.retain(|&(dirty_tick, _)| dirty_tick >= tick);
				if dirties.first().is_none_or(|&(first, _)| first > tick) { dirties.insert(0, (tick, None)); }
			}
			(None, _) => {}
		}
		self.satisfied(params, dirty_state)
	}

	fn satisfied(&mut self, params: &DT::Params, dirty_state: DirtyState) -> Option<impl Iterator<Item = Entity> + '_> {
		let requests = self.requests.get_mut(params)?;
		Some(requests.requesters.iter_mut().filter_map(move |(&requester, (waiting, usage))| {
			let mut wanted = None;
			while waiting.first().is_some_and(|w| *w <= dirty_state) {
				wanted = waiting.pop_first();
			}
			*usage = Some(wanted?);
			Some(requester)
		}))
	}

	fn dirty_data(&mut self, params: &DT::Params, last_clean_tick: u64, diff: Option<&DT::Diff>) -> Option<impl Iterator<Item = Entity> + '_> {
		let requests = self.requests.get_mut(params)?;
		if let Some(dirties) = &mut requests.dirties && last_clean_tick >= requests.has_below {
			let diff = diff.filter(|_| requests.applied_through.is_none_or(|applied_through| last_clean_tick > applied_through));
			dirties.insert(dirties.partition_point(|&(tick, _)| tick <= last_clean_tick), (last_clean_tick, diff.cloned()));
		}
		Some(requests.requesters.keys().copied())
	}

	fn has_dirty(&self, params: &DT::Params, last_clean_tick: u64) -> bool {
		self.requests.get(params).is_some_and(|requests| last_clean_tick < requests.has_below)
	}

	fn cancel(&mut self, requester: Entity, params: &DT::Params, latest: DirtyState, oldest: Option<u64>) -> Vec<(Entity, DirtyState, Option<u64>)> {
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

	fn retract_fulfiller(&mut self, from: Entity, params: &DT::Params) -> (bool, bool, Vec<Request<DT>>) {
		let Some(requests) = self.requests.get_mut(params) else { return (false, false, Vec::new()); };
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
		for (waiting, _) in requests.requesters.values() {
			for &dirty_state in waiting {
				let in_flight = requests.fulfillers.values().any(|(passed_on, _)| passed_on.contains(&dirty_state));
				if !in_flight {
					to_rerequest.insert(dirty_state);
				}
			}
		}
		(had_up_to_date, had_older, to_rerequest.into_iter().map(|dirty_state| Request::new(params.clone(), dirty_state)).collect())
	}
}

fn state<D>(dirties: &[(u64, D)]) -> DirtyState {
	dirties.first().map_or(DirtyState::UpToDate, |&(tick, _)| DirtyState::Dirty { tick })
}

fn put_back<D>(dirties: &mut Vec<(u64, D)>, mut handed: Vec<(u64, D)>) {
	handed.append(dirties);
	handed.sort_by_key(|&(tick, _)| tick);
	*dirties = handed;
}

// ============================ Fulfillers & Requesters ============================

enum Fulfilling<DT: DataType> {
	Applied(DT::Data),
	Applying(Entity),
	Requested(Entity),
}

#[derive(SystemParam)]
pub struct Fulfillers<'w, 's, DT: DataType> {
	params: ParamSet<'w, 's, (
		(Query<'static, 'static, (Entity, One<&'static mut dyn FulfillerAPI<DT>>)>, DynFulfillerParams<'static, 'static, DT>),
		(Query<'static, 'static, (Entity, One<&'static mut dyn DiffFulfillerAPI<DT>>)>, DynDiffFulfillerParams<'static, 'static, DT>),
	)>,
}

impl<DT: DataType> Fulfillers<'_, '_, DT> {
	fn has_fulfiller(&mut self, request: &Request<DT>) -> bool {
		let (fulfillers, mut fulfiller_params) = self.params.p0();
		fulfillers.iter().any(|(_, fulfiller)| fulfiller.cost(&mut fulfiller_params, std::slice::from_ref(request))[0].is_some())
	}

	fn request(&mut self, request: Request<DT>, stale: Option<(DT::Data, SmallVec<[DT::Diff; 1]>)>) -> Fulfilling<DT> {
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
		let Some((_, entity)) = fulfiller else { panic!("No fulfiller of {} can fulfill the request", std::any::type_name::<DT>()); };
		let (mut fulfillers, mut fulfiller_params) = self.params.p0();
		fulfillers.get_mut(entity).expect("It was just found").1.request(&mut fulfiller_params, &mut [Some(request)]);
		Fulfilling::Requested(entity)
	}

	fn cancel(&mut self, fulfiller: Entity, params: &DT::Params, latest: DirtyState, oldest: Option<u64>) {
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

#[derive(SystemParam)]
pub struct Requesters<'w, 's, DT: DataType> {
	requesters: Query<'w, 's, One<&'static mut dyn RequesterAPI<DT>>>,
	requester_params: DynRequesterParams<'w, 's, DT>,
}

impl<DT: DataType> Requesters<'_, '_, DT> {
	fn pass_data(&mut self, requesters: impl IntoIterator<Item = Entity>, params: &DT::Params, dirty_state: DirtyState, data: &DT::Data) {
		for requester in requesters {
			let Ok(mut requester) = self.requesters.get_mut(requester) else { continue; };
			requester.pass_data(&mut self.requester_params, &[PassDataArgs { params, dirty_state, data }]);
		}
	}

	fn dirty_data(&mut self, requesters: impl IntoIterator<Item = Entity>, params: &DT::Params, last_clean_tick: u64, diff: Option<&DT::Diff>) {
		for requester in requesters {
			let Ok(mut requester) = self.requesters.get_mut(requester) else { continue; };
			requester.dirty_data(&mut self.requester_params, &[DirtyDataArgs { params, last_clean_tick, diff }]);
		}
	}
}

// ============================ Ownership Storage ============================

pub struct StorageRequesterSystemParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> DynParam<StorageRequesterParams<DT>> for StorageRequesterSystemParams<DT> {
	type Param = Fulfillers<'static, 'static, DT>;
}

pub struct StorageFulfillerSystemParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> DynParam<StorageFulfillerParams<DT>> for StorageFulfillerSystemParams<DT> {
	type Param = Requesters<'static, 'static, DT>;
}

pub struct StorageOwnershipSystemParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> DynParam<StorageOwnershipParams<DT>> for StorageOwnershipSystemParams<DT> {
	type Param = (
		Query<'static, 'static, (Entity, One<&'static mut dyn OwnershipFulfillerAPI<DT>>)>,
		DynFulfillerParams<'static, 'static, DT>,
		DynOwnershipFulfillerParams<'static, 'static, DT>,
	);
}

struct PendingTransfer<DT: DataType> {
	from: Entity,
	to: Entity,
	waiting: Vec<Request<DT>>,
}

struct CompletedTransfer<DT: DataType> {
	to: Entity,
	dirty_state: DirtyState,
	data: DT::Data,
	waiting: Vec<Request<DT>>,
}

#[derive(Resource)]
pub struct Storage<DT: DataType> {
	data: FxHashMap<DT::Params, (DirtyState, Option<DT::Data>)>,
	requests: StorageRequests<DT>,
	transfers: FxHashMap<DT::Params, PendingTransfer<DT>>,
	completed_transfers: FxHashMap<DT::Params, CompletedTransfer<DT>>,
}

impl<DT: DataType> Default for Storage<DT> {
	fn default() -> Self {
		Self {
			data: FxHashMap::default(),
			requests: StorageRequests::default(),
			transfers: FxHashMap::default(),
			completed_transfers: FxHashMap::default(),
		}
	}
}

impl<DT: DataType> Storage<DT> {
	pub fn get(&self, params: &DT::Params) -> Option<(DirtyState, DT::Data)> {
		let (dirty_state, data) = self.data.get(params)?;
		Some((*dirty_state, data.clone()?))
	}

	fn fulfill(&mut self, fulfillers: &mut Fulfillers<DT>, request: &Request<DT>) -> Option<(DT::Data, DirtyState)> {
		let stored = self.data.get(&request.params).and_then(|(_, data)| data.as_ref());
		let stale = stored.and_then(|data| Some((data.clone(), self.requests.diffs(request)?)));
		let diffs = stale.as_ref().map_or(0, |(_, diffs)| diffs.len());
		let data = match fulfillers.request(request.clone(), stale) {
			Fulfilling::Applied(data) => data,
			Fulfilling::Applying(diff_fulfiller) => { self.requests.diffing(request, diff_fulfiller, diffs); return None; }
			Fulfilling::Requested(fulfiller) => { self.requests.passed_on(request, fulfiller); return None; }
		};
		let dirty_state = self.requests.applied(&request.params, diffs);
		self.data.insert(request.params.clone(), (dirty_state, Some(data.clone())));
		Some((data, dirty_state))
	}
}

fn dispatch_waiting_to_owner<DT: DataType>(
	requests: &mut StorageRequests<DT>,
	to: Entity,
	fulfillers: &mut Query<(Entity, One<&'static mut dyn OwnershipFulfillerAPI<DT>>)>,
	fulfiller_params: &mut DynFulfillerParams<DT>,
	waiting: Vec<Request<DT>>,
) -> Vec<Request<DT>> {
	if waiting.is_empty() { return waiting; }
	let Ok((_, mut to_node)) = fulfillers.get_mut(to) else { return Vec::new(); };
	let mut still_waiting = Vec::new();
	for request in waiting {
		if to_node.cost(fulfiller_params, std::slice::from_ref(&request))[0].is_some() {
			requests.passed_on(&request, to);
			to_node.request(fulfiller_params, &mut [Some(request)]);
		} else {
			still_waiting.push(request);
		}
	}
	still_waiting
}

fn push_unique_request<DT: DataType>(waiting: &mut Vec<Request<DT>>, request: &Request<DT>) {
	if !waiting.iter().any(|existing| existing.allowed_tick == request.allowed_tick) {
		waiting.push(request.clone());
	}
}

fn complete_transfer<DT: DataType>(
	requests: &mut StorageRequests<DT>,
	params: DT::Params,
	completed: CompletedTransfer<DT>,
	fulfillers: &mut Query<(Entity, One<&'static mut dyn OwnershipFulfillerAPI<DT>>)>,
	fulfiller_params: &mut DynFulfillerParams<DT>,
	ownership_params: &mut DynOwnershipFulfillerParams<DT>,
) {
	if let Ok((_, mut to_node)) = fulfillers.get_mut(completed.to) {
		to_node.gain_ownership(ownership_params, &mut [Some(GainOwnershipArgs {
			params,
			dirty_state: completed.dirty_state,
			data: Some(completed.data),
		})]);
	}
	let still_waiting = dispatch_waiting_to_owner(
		requests,
		completed.to,
		fulfillers,
		fulfiller_params,
		completed.waiting,
	);
	debug_assert!(still_waiting.is_empty(), "new owner must accept requests after gain_ownership");
}

impl<DT: DataType> StorageRequesterAPI<DT> for Storage<DT> {
	fn request(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		requester: Entity,
		requests: &[Request<DT>],
	) -> SmallVec<[Option<(DT::Data, DirtyState)>; 1]> {
		let _zone = span!("simple::ownership::Storage::request");
		let mut fulfillers = storage_params.get::<StorageRequesterSystemParams<DT>>();
		let mut out = SmallVec::with_capacity(requests.len());
		for request in requests {
			if let Some(transfer) = self.transfers.get_mut(&request.params) && !fulfillers.has_fulfiller(request) {
				push_unique_request(&mut transfer.waiting, request);
				self.requests.request(requester, request, None);
				out.push(None);
				continue;
			}
			if let Some(completed) = self.completed_transfers.get_mut(&request.params) && !fulfillers.has_fulfiller(request) {
				push_unique_request(&mut completed.waiting, request);
				self.requests.request(requester, request, None);
				out.push(None);
				continue;
			}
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
			let served = self.fulfill(&mut fulfillers, request);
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
		let _zone = span!("simple::ownership::Storage::cancel");
		for &CancelArgs { params, latest, oldest } in cancels {
			let cancel = self.requests.cancel(requester, params, latest, oldest);
			if !self.requests.is_requested(params) { self.data.remove(params); }
			if let Some(transfer) = self.transfers.get_mut(params) {
				transfer.waiting.retain(|request| self.requests.is_waited(request));
			}
			if let Some(completed) = self.completed_transfers.get_mut(params) {
				completed.waiting.retain(|request| self.requests.is_waited(request));
			}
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
		let _zone = span!("simple::ownership::Storage::pass_data");
		for pass in passes {
			let Some(StoragePassDataArgs { fulfiller, params, dirty_state, data }) = pass.take() else { continue; };
			if let Some(transfer) = self.transfers.get(params) && transfer.from == fulfiller {
				let transfer = self.transfers.remove(params).expect("It was just found");
				self.completed_transfers.insert(params.clone(), CompletedTransfer {
					to: transfer.to,
					dirty_state,
					data,
					waiting: transfer.waiting,
				});
				continue;
			}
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
		let _zone = span!("simple::ownership::Storage::dirty_data");
		for &DirtyDataArgs { params, last_clean_tick, diff } in dirtied {
			if !self.requests.has_dirty(params, last_clean_tick) && let Some((dirty_state, _)) = self.data.get_mut(params) {
				*dirty_state = (*dirty_state).min(DirtyState::Dirty { tick: last_clean_tick });
			}
			let Some(requesters) = self.requests.dirty_data(params, last_clean_tick, diff) else { continue; };
			storage_params.get::<StorageFulfillerSystemParams<DT>>().dirty_data(requesters, params, last_clean_tick, diff);
		}
	}
}

impl<DT: DataType> StorageOwnershipAPI<DT> for Storage<DT> {
	fn transfer(
		&mut self,
		storage_params: &mut DynStorageOwnershipParams<DT>,
		transfers: &mut [Option<TransferArgs<DT>>],
	) {
		let _zone = span!("simple::ownership::Storage::transfer");
		let (mut fulfillers, mut fulfiller_params, mut ownership_params) = storage_params.get::<StorageOwnershipSystemParams<DT>>();
		for transfer in transfers {
			let Some(TransferArgs { to, params }) = transfer.take() else { continue; };

			if let Some(completed) = self.completed_transfers.remove(&params) {
				let same_target = completed.to == to;
				complete_transfer(&mut self.requests, params.clone(), completed, &mut fulfillers, &mut fulfiller_params, &mut ownership_params);
				if same_target { continue; }
			}

			if let Some(transfer) = self.transfers.get_mut(&params) {
				if transfer.to == to { continue; }
				let previous_to = transfer.to;
				transfer.to = to;
				if let Ok((_, mut prev_node)) = fulfillers.get_mut(previous_to) {
					prev_node.lose_ownership(&mut ownership_params, &[&params]);
				}
				let (_, _, to_rerequest) = self.requests.retract_fulfiller(previous_to, &params);
				let mut waiting = std::mem::take(&mut transfer.waiting);
				for request in to_rerequest {
					push_unique_request(&mut waiting, &request);
				}
				transfer.waiting = dispatch_waiting_to_owner(&mut self.requests, to, &mut fulfillers, &mut fulfiller_params, waiting);
				continue;
			}

			let probe = Request::new(params.clone(), DirtyState::UpToDate);
			let from = fulfillers.iter()
				.filter(|(entity, _)| *entity != to)
				.filter_map(|(entity, fulfiller)| Some((fulfiller.cost(&mut fulfiller_params, std::slice::from_ref(&probe))[0]?, entity)))
				.min_by(|a, b| a.0.total_cmp(&b.0))
				.map(|(_, entity)| entity);

			self.data.remove(&params);

			let Some(from) = from else {
				let waiting = self.requests.retract_fulfiller(Entity::PLACEHOLDER, &params).2;
				if let Ok((_, mut to_node)) = fulfillers.get_mut(to) {
					to_node.gain_ownership(&mut ownership_params, &mut [Some(GainOwnershipArgs {
						params,
						dirty_state: DirtyState::UpToDate,
						data: None,
					})]);
				}
				dispatch_waiting_to_owner(&mut self.requests, to, &mut fulfillers, &mut fulfiller_params, waiting);
				continue;
			};

			let (had_up_to_date, had_older, to_rerequest) = self.requests.retract_fulfiller(from, &params);
			{
				let mut from_node = fulfillers.get_mut(from).expect("It was just found").1;
				if !had_up_to_date {
					if had_older {
						from_node.cancel(&mut fulfiller_params, &[CancelArgs { params: &params, latest: DirtyState::Dirty { tick: u64::MAX }, oldest: None }]);
					}
					from_node.request(&mut fulfiller_params, &mut [Some(probe)]);
				}
				from_node.lose_ownership(&mut ownership_params, &[&params]);
			}
			let still_waiting = dispatch_waiting_to_owner(&mut self.requests, to, &mut fulfillers, &mut fulfiller_params, to_rerequest);
			self.transfers.insert(params, PendingTransfer { from, to, waiting: still_waiting });
		}
	}
}

fn pass_applied<DT: DataType>(mut storage: ResMut<Storage<DT>>, mut requesters: Requesters<DT>, mut applied: Local<Vec<DT::Params>>) {
	let _zone = span!("simple::ownership::Storage::pass_applied");
	let storage = &mut *storage;
	storage.requests.swap_applied(&mut applied);
	for params in applied.drain(..) {
		let Some((dirty_state, Some(data))) = storage.data.get(&params) else { continue; };
		let Some(satisfied_requesters) = storage.requests.satisfied(&params, *dirty_state) else { continue; };
		requesters.pass_data(satisfied_requesters, &params, *dirty_state, data);
	}
}

fn request_again<DT: DataType>(mut storage: ResMut<Storage<DT>>, mut storage_params: DynStorageRequesterParams<DT>, mut fell_short: Local<Vec<Request<DT>>>) {
	let _zone = span!("simple::ownership::Storage::request_again");
	storage.requests.swap_fell_short(&mut fell_short);
	let mut fulfillers = storage_params.get::<StorageRequesterSystemParams<DT>>();
	for request in fell_short.drain(..) {
		if storage.data.get(&request.params).is_some_and(|(stored, _)| *stored >= request.allowed_tick) { continue; }
		if storage.requests.is_waited(&request) && !storage.requests.is_in_flight(&request) { storage.fulfill(&mut fulfillers, &request); }
	}
}

pub(super) fn finish_transfers<DT: DataType>(
	mut storage: ResMut<Storage<DT>>,
	mut fulfillers: Query<(Entity, One<&'static mut dyn OwnershipFulfillerAPI<DT>>)>,
	mut fulfiller_params: DynFulfillerParams<DT>,
	mut ownership_params: DynOwnershipFulfillerParams<DT>,
) {
	let _zone = span!("simple::ownership::Storage::finish_transfers");
	let storage = &mut *storage;
	for (params, completed) in storage.completed_transfers.drain() {
		complete_transfer(
			&mut storage.requests,
			params,
			completed,
			&mut fulfillers,
			&mut fulfiller_params,
			&mut ownership_params,
		);
	}
}

pub trait BileAddOwnershipStorage {
	fn add_ownership_storage<DT: DataType>(&mut self) -> &mut Self;
}

impl BileAddOwnershipStorage for App {
	fn add_ownership_storage<DT: DataType>(&mut self) -> &mut Self {
		self.init_resource::<Storage<DT>>()
			.register_component_as::<dyn StorageRequesterAPI<DT>, Storage<DT>>()
			.register_component_as::<dyn StorageFulfillerAPI<DT>, Storage<DT>>()
			.register_component_as::<dyn StorageOwnershipAPI<DT>, Storage<DT>>()
			.register_dyn_param::<StorageRequesterParams<DT>, StorageRequesterSystemParams<DT>>()
			.register_dyn_param::<StorageFulfillerParams<DT>, StorageFulfillerSystemParams<DT>>()
			.register_dyn_param::<StorageOwnershipParams<DT>, StorageOwnershipSystemParams<DT>>()
			.add_systems(BileDataSchedule, (
				request_again::<DT>.in_set(BileDataSystemSet::Request),
				pass_applied::<DT>.in_set(BileDataSystemSet::PassData),
				finish_transfers::<DT>.in_set(BileDataSystemSet::Store),
			))
	}
}

pub trait BileRegisterOwnershipFulfiller {
	fn register_ownership_fulfiller<DT, C>(&mut self) -> &mut Self
	where
		DT: DataType,
		C: Component + OwnershipFulfillerAPI<DT>;
}

impl BileRegisterOwnershipFulfiller for App {
	fn register_ownership_fulfiller<DT, C>(&mut self) -> &mut Self
	where
		DT: DataType,
		C: Component + OwnershipFulfillerAPI<DT>,
	{
		self.register_component_as::<dyn FulfillerAPI<DT>, C>()
			.register_component_as::<dyn OwnershipFulfillerAPI<DT>, C>()
	}
}
