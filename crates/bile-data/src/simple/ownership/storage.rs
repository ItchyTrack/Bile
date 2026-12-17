use std::collections::BTreeSet;
use std::marker::PhantomData;

use bevy::prelude::*;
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
		CancelArgs, DirtyDataArgs, DynFulfillerParams, DynStorageFulfillerParams,
		DynStorageRequesterParams, FulfillerAPI, StorageFulfillerAPI,
		StorageFulfillerParams, StoragePassDataArgs, StorageRequesterAPI, StorageRequesterParams,
	},
	storage::{Fulfillers, Fulfilling, MissBatch, Requesters},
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

	fn cancel_into(
		&mut self,
		requester: Entity,
		param_idx: usize,
		params: &DT::Params,
		latest: DirtyState,
		oldest: Option<u64>,
		out: &mut SmallVec<[(Entity, usize, DirtyState, Option<u64>); 8]>,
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
			out.extend(
				fulfillers.into_keys()
					.chain(diffing.map(|(diff_fulfiller, ..)| diff_fulfiller))
					.map(|fulfiller| (fulfiller, param_idx, DirtyState::UpToDate, None)),
			);
			return;
		}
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
				passed_on.retain(|&dirty_state| !cancel_ranges.iter().any(|&(l, o)| in_cancel_range(dirty_state, l, o)));
				out.extend(cancel_ranges.drain(..).map(|(l, o)| (fulfiller, param_idx, l, o)));
				!passed_on.is_empty() || used.is_some()
			});
		}
		if let Some((diff_fulfiller, Some(wanted), _)) = *diffing && unwaited(&wanted) {
			out.push((diff_fulfiller, param_idx, latest, oldest));
			put_back(dirties.as_mut().expect("The diffs came from here"), diffing.take().expect("It was just found").2);
		}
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
}

fn push_unique_request<DT: DataType>(waiting: &mut Vec<Request<DT>>, request: &Request<DT>) {
	if !waiting.iter().any(|existing| existing.allowed_tick == request.allowed_tick) {
		waiting.push(request.clone());
	}
}

fn flush_gain_ownership<DT: DataType>(
	gains: &mut Vec<(Entity, Option<GainOwnershipArgs<DT>>)>,
	fulfillers: &mut Query<(Entity, One<&'static mut dyn OwnershipFulfillerAPI<DT>>)>,
	ownership_params: &mut DynOwnershipFulfillerParams<DT>,
) {
	if gains.is_empty() { return; }
	gains.sort_by_key(|(to, _)| *to);
	let mut batch: SmallVec<[Option<GainOwnershipArgs<DT>>; 8]> = SmallVec::new();
	for chunk in gains.chunk_by_mut(|a, b| a.0 == b.0) {
		let to = chunk[0].0;
		let Ok((_, mut to_node)) = fulfillers.get_mut(to) else { continue; };
		batch.clear();
		batch.extend(chunk.iter_mut().map(|(_, arg)| arg.take()));
		to_node.gain_ownership(ownership_params, &mut batch);
	}
	gains.clear();
}

fn flush_waiting_to_owners<DT: DataType>(
	requests: &mut StorageRequests<DT>,
	waiting: &mut Vec<(Entity, Option<Request<DT>>)>,
	fulfillers: &mut Query<(Entity, One<&'static mut dyn OwnershipFulfillerAPI<DT>>)>,
	fulfiller_params: &mut DynFulfillerParams<DT>,
	still_waiting_out: &mut Vec<(Entity, Request<DT>)>,
) {
	if waiting.is_empty() { return; }
	waiting.sort_by_key(|(to, _)| *to);
	let mut cost_reqs: Vec<Request<DT>> = Vec::new();
	let mut send_reqs: Vec<Option<Request<DT>>> = Vec::new();
	for chunk in waiting.chunk_by_mut(|a, b| a.0 == b.0) {
		let to = chunk[0].0;
		let Ok((_, mut to_node)) = fulfillers.get_mut(to) else { continue; };
		cost_reqs.clear();
		for (_, req) in chunk.iter() {
			cost_reqs.push(req.as_ref().expect("Waiting entry populated").clone());
		}
		let costs = to_node.cost(fulfiller_params, &cost_reqs);
		send_reqs.clear();
		for ((_, req_opt), cost) in chunk.iter_mut().zip(costs) {
			let req = req_opt.take().expect("Waiting entry populated");
			if cost.is_some() {
				requests.passed_on(&req, to);
				send_reqs.push(Some(req));
			} else {
				still_waiting_out.push((to, req));
			}
		}
		if !send_reqs.is_empty() {
			to_node.request(fulfiller_params, &mut send_reqs);
		}
	}
	waiting.clear();
}

fn complete_transfers_batch<DT: DataType>(
	requests: &mut StorageRequests<DT>,
	completed: Vec<(DT::Params, CompletedTransfer<DT>)>,
	fulfillers: &mut Query<(Entity, One<&'static mut dyn OwnershipFulfillerAPI<DT>>)>,
	fulfiller_params: &mut DynFulfillerParams<DT>,
	ownership_params: &mut DynOwnershipFulfillerParams<DT>,
) {
	if completed.is_empty() { return; }
	let mut gains: Vec<(Entity, Option<GainOwnershipArgs<DT>>)> = Vec::with_capacity(completed.len());
	let mut waiting: Vec<(Entity, Option<Request<DT>>)> = Vec::new();
	for (params, item) in completed {
		gains.push((item.to, Some(GainOwnershipArgs {
			params,
			dirty_state: item.dirty_state,
			data: Some(item.data),
		})));
		waiting.extend(item.waiting.into_iter().map(|req| (item.to, Some(req))));
	}
	flush_gain_ownership(&mut gains, fulfillers, ownership_params);
	let mut still_waiting = Vec::new();
	flush_waiting_to_owners(requests, &mut waiting, fulfillers, fulfiller_params, &mut still_waiting);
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
		let mut out: SmallVec<[Option<(DT::Data, DirtyState)>; 1]> = SmallVec::with_capacity(requests.len());
		out.resize_with(requests.len(), || None);

		let mut transfer_probe_indices: SmallVec<[usize; 4]> = SmallVec::new();
		let mut transfer_probe_reqs: SmallVec<[Request<DT>; 4]> = SmallVec::new();
		for (idx, request) in requests.iter().enumerate() {
			if self.transfers.contains_key(&request.params) || self.completed_transfers.contains_key(&request.params) {
				transfer_probe_indices.push(idx);
				transfer_probe_reqs.push(request.clone());
			}
		}
		let mut blocked_during_transfer = SmallVec::<[bool; 8]>::new();
		blocked_during_transfer.resize(requests.len(), false);
		if !transfer_probe_reqs.is_empty() {
			let has_fulfillers = fulfillers.has_fulfillers(&transfer_probe_reqs);
			for (idx, has_fulfiller) in transfer_probe_indices.into_iter().zip(has_fulfillers) {
				if !has_fulfiller {
					blocked_during_transfer[idx] = true;
				}
			}
		}

		let mut misses = MissBatch::default();

		for (idx, request) in requests.iter().enumerate() {
			if blocked_during_transfer[idx] {
				if let Some(transfer) = self.transfers.get_mut(&request.params) {
					push_unique_request(&mut transfer.waiting, request);
				} else if let Some(completed) = self.completed_transfers.get_mut(&request.params) {
					push_unique_request(&mut completed.waiting, request);
				}
				self.requests.request(requester, request, None);
				continue;
			}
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
			let results = fulfillers.request(&mut misses);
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

		for (idx, request) in requests.iter().enumerate() {
			if out[idx].is_some() || blocked_during_transfer[idx] { continue; }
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
		let _zone = span!("simple::ownership::Storage::cancel");
		let mut cancel_grouped: SmallVec<[(Entity, usize, DirtyState, Option<u64>); 8]> = SmallVec::new();
		let mut param_refs: SmallVec<[&DT::Params; 8]> = SmallVec::with_capacity(cancels.len());
		for (param_idx, &CancelArgs { params, latest, oldest }) in cancels.iter().enumerate() {
			param_refs.push(params);
			self.requests.cancel_into(requester, param_idx, params, latest, oldest, &mut cancel_grouped);
			if !self.requests.is_requested(params) { self.data.remove(params); }
			if let Some(transfer) = self.transfers.get_mut(params) {
				transfer.waiting.retain(|request| self.requests.is_waited(request));
			}
			if let Some(completed) = self.completed_transfers.get_mut(params) {
				completed.waiting.retain(|request| self.requests.is_waited(request));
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
		let _zone = span!("simple::ownership::Storage::pass_data");
		let mut accepted: SmallVec<[(usize, DirtyState); 8]> = SmallVec::new();
		let mut deliveries: SmallVec<[(Entity, usize, DirtyState); 8]> = SmallVec::new();
		for (idx, pass_slot) in passes.iter_mut().enumerate() {
			let Some(pass) = pass_slot.as_ref() else { continue; };
			if let Some(transfer) = self.transfers.get(pass.params) && transfer.from == pass.fulfiller {
				let StoragePassDataArgs { params, dirty_state, data, .. } = pass_slot.take().expect("just checked Some");
				let transfer = self.transfers.remove(params).expect("It was just found");
				self.completed_transfers.insert(params.clone(), CompletedTransfer {
					to: transfer.to,
					dirty_state,
					data,
					waiting: transfer.waiting,
				});
				continue;
			}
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
		let _zone = span!("simple::ownership::Storage::dirty_data");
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

impl<DT: DataType> StorageOwnershipAPI<DT> for Storage<DT> {
	fn transfer(
		&mut self,
		storage_params: &mut DynStorageOwnershipParams<DT>,
		transfers: &mut [Option<TransferArgs<DT>>],
	) {
		let _zone = span!("simple::ownership::Storage::transfer");
		let (mut fulfillers, mut fulfiller_params, mut ownership_params) = storage_params.get::<StorageOwnershipSystemParams<DT>>();

		let mut taken: Vec<TransferArgs<DT>> = Vec::with_capacity(transfers.len());
		let mut completed_now: Vec<(DT::Params, CompletedTransfer<DT>)> = Vec::new();
		for transfer in transfers.iter_mut() {
			let Some(TransferArgs { to, params }) = transfer.take() else { continue; };
			if let Some(completed) = self.completed_transfers.remove(&params) {
				let same_target = completed.to == to;
				completed_now.push((params.clone(), completed));
				if same_target { continue; }
			}
			taken.push(TransferArgs { to, params });
		}
		complete_transfers_batch(&mut self.requests, completed_now, &mut fulfillers, &mut fulfiller_params, &mut ownership_params);
		if taken.is_empty() { return; }

		let mut lose_batches: Vec<(Entity, DT::Params)> = Vec::new();
		let mut cancel_batches: Vec<(Entity, DT::Params)> = Vec::new();
		let mut from_req_batches: Vec<(Entity, Request<DT>)> = Vec::new();
		let mut gain_batches: Vec<(Entity, Option<GainOwnershipArgs<DT>>)> = Vec::new();
		let mut to_waiting_after_gain: Vec<(Entity, Option<Request<DT>>)> = Vec::new();
		let mut to_waiting_pending: Vec<(Entity, Option<Request<DT>>)> = Vec::new();
		let mut probe_items: Vec<(Entity, DT::Params, Request<DT>)> = Vec::new();

		for TransferArgs { to, params } in taken {
			if let Some(transfer) = self.transfers.get_mut(&params) {
				if transfer.to == to { continue; }
				let previous_to = transfer.to;
				transfer.to = to;
				lose_batches.push((previous_to, params.clone()));
				let (_, _, to_rerequest) = self.requests.retract_fulfiller(previous_to, &params);
				let mut waiting = std::mem::take(&mut transfer.waiting);
				for request in to_rerequest {
					push_unique_request(&mut waiting, &request);
				}
				to_waiting_pending.extend(waiting.into_iter().map(|req| (to, Some(req))));
				continue;
			}
			let probe = Request::new(params.clone(), DirtyState::UpToDate);
			probe_items.push((to, params, probe));
		}

		if !probe_items.is_empty() {
			let probe_reqs: Vec<Request<DT>> = probe_items.iter().map(|(_, _, probe)| probe.clone()).collect();
			let mut best_from: Vec<Option<(f32, Entity)>> = vec![None; probe_items.len()];
			for (entity, fulfiller) in fulfillers.iter() {
				let costs = fulfiller.cost(&mut fulfiller_params, &probe_reqs);
				for (i, ((to, _, _), cost)) in probe_items.iter().zip(costs).enumerate() {
					let Some(cost) = cost else { continue; };
					if entity == *to { continue; }
					if best_from[i].is_none_or(|(best_cost, _)| cost < best_cost) {
						best_from[i] = Some((cost, entity));
					}
				}
			}

			for ((to, params, probe), best) in probe_items.into_iter().zip(best_from) {
				self.data.remove(&params);
				let Some((_, from)) = best else {
					let waiting = self.requests.retract_fulfiller(Entity::PLACEHOLDER, &params).2;
					gain_batches.push((to, Some(GainOwnershipArgs {
						params,
						dirty_state: DirtyState::UpToDate,
						data: None,
					})));
					to_waiting_after_gain.extend(waiting.into_iter().map(|req| (to, Some(req))));
					continue;
				};
				let (had_up_to_date, had_older, to_rerequest) = self.requests.retract_fulfiller(from, &params);
				if !had_up_to_date {
					if had_older {
						cancel_batches.push((from, params.clone()));
					}
					from_req_batches.push((from, probe));
				}
				lose_batches.push((from, params.clone()));
				self.transfers.insert(params, PendingTransfer { from, to, waiting: Vec::new() });
				to_waiting_pending.extend(to_rerequest.into_iter().map(|req| (to, Some(req))));
			}
		}

		if !cancel_batches.is_empty() {
			cancel_batches.sort_by_key(|(entity, _)| *entity);
			let mut cancel_args: SmallVec<[CancelArgs<'_, DT>; 8]> = SmallVec::new();
			for chunk in cancel_batches.chunk_by(|a, b| a.0 == b.0) {
				let from = chunk[0].0;
				let Ok((_, mut from_node)) = fulfillers.get_mut(from) else { continue; };
				cancel_args.clear();
				cancel_args.extend(chunk.iter().map(|(_, params)| CancelArgs {
					params,
					latest: DirtyState::Dirty { tick: u64::MAX },
					oldest: None,
				}));
				from_node.cancel(&mut fulfiller_params, &cancel_args);
			}
		}

		if !from_req_batches.is_empty() {
			from_req_batches.sort_by_key(|(entity, _)| *entity);
			let mut opt_reqs: Vec<Option<Request<DT>>> = Vec::new();
			for chunk in from_req_batches.chunk_by_mut(|a, b| a.0 == b.0) {
				let from = chunk[0].0;
				let Ok((_, mut from_node)) = fulfillers.get_mut(from) else { continue; };
				opt_reqs.clear();
				// Moving out via replace isn't needed if from_req_batches holds Option, so clone or use drain:
				opt_reqs.extend(chunk.iter().map(|(_, req)| Some(req.clone())));
				from_node.request(&mut fulfiller_params, &mut opt_reqs);
			}
		}

		if !lose_batches.is_empty() {
			lose_batches.sort_by_key(|(entity, _)| *entity);
			let mut params_refs: SmallVec<[&DT::Params; 8]> = SmallVec::new();
			for chunk in lose_batches.chunk_by(|a, b| a.0 == b.0) {
				let entity = chunk[0].0;
				let Ok((_, mut node)) = fulfillers.get_mut(entity) else { continue; };
				params_refs.clear();
				params_refs.extend(chunk.iter().map(|(_, params)| params));
				node.lose_ownership(&mut ownership_params, &params_refs);
			}
		}

		flush_gain_ownership(&mut gain_batches, &mut fulfillers, &mut ownership_params);
		let mut unused = Vec::new();
		flush_waiting_to_owners(&mut self.requests, &mut to_waiting_after_gain, &mut fulfillers, &mut fulfiller_params, &mut unused);
		let mut still_waiting = Vec::new();
		flush_waiting_to_owners(&mut self.requests, &mut to_waiting_pending, &mut fulfillers, &mut fulfiller_params, &mut still_waiting);
		for (_, req) in still_waiting {
			if let Some(transfer) = self.transfers.get_mut(&req.params) {
				push_unique_request(&mut transfer.waiting, &req);
			}
		}
	}
}

fn pass_applied<DT: DataType>(mut storage: ResMut<Storage<DT>>, mut requesters: Requesters<DT>, mut applied: Local<Vec<DT::Params>>) {
	let _zone = span!("simple::ownership::Storage::pass_applied");
	let storage = &mut *storage;
	storage.requests.swap_applied(&mut applied);
	let mut stored_entries: Vec<(&DT::Params, &DT::Data)> = Vec::with_capacity(applied.len());
	let mut deliveries: Vec<(Entity, usize, DirtyState)> = Vec::new();
	for params in applied.iter() {
		let Some((dirty_state, Some(data))) = storage.data.get(params) else { continue; };
		let Some(satisfied_requesters) = storage.requests.satisfied(params, *dirty_state) else { continue; };
		let entry_idx = stored_entries.len();
		let mut any = false;
		for requester in satisfied_requesters {
			deliveries.push((requester, entry_idx, *dirty_state));
			any = true;
		}
		if any {
			stored_entries.push((params, data));
		}
	}
	if !deliveries.is_empty() {
		requesters.pass_stored(&mut deliveries, &stored_entries);
	}
	applied.clear();
}

fn request_again<DT: DataType>(mut storage: ResMut<Storage<DT>>, mut storage_params: DynStorageRequesterParams<DT>, mut fell_short: Local<Vec<Request<DT>>>) {
	let _zone = span!("simple::ownership::Storage::request_again");
	let storage = &mut *storage;
	storage.requests.swap_fell_short(&mut fell_short);
	let mut misses = MissBatch::default();
	for request in fell_short.drain(..) {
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
	if misses.requests.is_empty() { return; }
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

pub(super) fn finish_transfers<DT: DataType>(
	mut storage: ResMut<Storage<DT>>,
	mut fulfillers: Query<(Entity, One<&'static mut dyn OwnershipFulfillerAPI<DT>>)>,
	mut fulfiller_params: DynFulfillerParams<DT>,
	mut ownership_params: DynOwnershipFulfillerParams<DT>,
) {
	let _zone = span!("simple::ownership::Storage::finish_transfers");
	let storage = &mut *storage;
	let completed: Vec<_> = storage.completed_transfers.drain().collect();
	complete_transfers_batch(&mut storage.requests, completed, &mut fulfillers, &mut fulfiller_params, &mut ownership_params);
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
