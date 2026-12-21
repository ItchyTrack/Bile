use std::marker::PhantomData;

use bevy::prelude::*;
use bevy_trait_query::{One, RegisterExt};
use small_map::FxSmallMap;
use smallvec::SmallVec;
use tracy_client::span;

use crate::{
	BileDataSchedule, BileDataSystemSet, DataType, DirtyState, ParamId,
	dyn_system_params::{DynParam, RegisterDynParam},
	id::IdMap,
};
use super::super::{
	api::{
		StorageRequestArgs, CancelArgs, DirtyDataArgs, DynFulfillerParams, DynStorageFulfillerParams,
		DynStorageRequesterParams, FulfillerAPI, CostArgs, RequestArgs, StorageFulfillerAPI,
		StorageFulfillerParams, StoragePassDataArgs, StorageRequesterAPI, StorageRequesterParams,
	},
	diff as diff_api,
	storage::{Fulfillers, Fulfilling, MissBatch, Requesters, StorageRequests},
};
use super::api::{
	DynOwnershipFulfillerParams, DynStorageOwnershipParams, GainOwnershipArgs, OwnershipFulfillerAPI,
	StorageOwnershipAPI, StorageOwnershipParams, TransferArgs,
};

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

struct PendingTransfer {
	from: Entity,
	to: Entity,
	waiting: Vec<DirtyState>,
}

struct CompletedTransfer<DT: DataType> {
	to: Entity,
	dirty_state: DirtyState,
	data: DT::Data,
	waiting: Vec<DirtyState>,
}

#[derive(Resource)]
pub struct Storage<DT: DataType> {
	data: IdMap<ParamId, (DirtyState, DT::Data)>,
	requests: StorageRequests<DT>,
	transfers: IdMap<ParamId, PendingTransfer>,
	completed_transfers: IdMap<ParamId, CompletedTransfer<DT>>,
}

impl<DT: DataType> Default for Storage<DT> {
	fn default() -> Self {
		Self {
			data: IdMap::default(),
			requests: StorageRequests::default(),
			transfers: IdMap::default(),
			completed_transfers: IdMap::default(),
		}
	}
}

impl<DT: DataType> Storage<DT> {
	pub fn get(&self, params: &DT::Params) -> Option<(DirtyState, DT::Data)> {
		let param_id = self.requests.id(params)?;
		let (dirty_state, data) = self.data.get(param_id)?;
		Some((*dirty_state, data.clone()))
	}

	fn release_if_unused(&mut self, param_id: ParamId) {
		if !self.requests.is_requested(param_id) {
			self.data.remove(param_id);
			if !self.transfers.contains(param_id) && !self.completed_transfers.contains(param_id) {
				self.requests.remove_entry(param_id);
			}
		}
	}
}

fn push_unique_tick(waiting: &mut Vec<DirtyState>, allowed_tick: DirtyState) {
	if !waiting.contains(&allowed_tick) {
		waiting.push(allowed_tick);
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
	waiting: &mut Vec<(Entity, Option<RequestArgs<DT>>)>,
	fulfillers: &mut Query<(Entity, One<&'static mut dyn OwnershipFulfillerAPI<DT>>)>,
	fulfiller_params: &mut DynFulfillerParams<DT>,
	still_waiting_out: &mut Vec<(Entity, ParamId, DirtyState)>,
) {
	if waiting.is_empty() { return; }
	waiting.sort_by_key(|(to, _)| *to);
	let mut send_reqs: Vec<Option<RequestArgs<DT>>> = Vec::new();
	for chunk in waiting.chunk_by_mut(|a, b| a.0 == b.0) {
		let to = chunk[0].0;
		let Ok((_, mut to_node)) = fulfillers.get_mut(to) else { continue; };
		let costs = {
			let cost_reqs: SmallVec<[CostArgs<'_, DT>; 8]> = chunk.iter()
				.map(|(_, req)| {
					let req = req.as_ref().expect("Waiting entry populated");
					CostArgs { param_id: req.param_id, params: &req.params, allowed_tick: req.allowed_tick }
				})
				.collect();
			to_node.cost(fulfiller_params, &cost_reqs)
		};
		send_reqs.clear();
		for ((_, req_opt), cost) in chunk.iter_mut().zip(costs) {
			let req = req_opt.take().expect("Waiting entry populated");
			if cost.is_some() {
				requests.passed_on(req.param_id, req.allowed_tick, to);
				send_reqs.push(Some(req));
			} else {
				still_waiting_out.push((to, req.param_id, req.allowed_tick));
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
	transfers: &IdMap<ParamId, PendingTransfer>,
	completed_transfers: &IdMap<ParamId, CompletedTransfer<DT>>,
	completed: Vec<(ParamId, CompletedTransfer<DT>)>,
	fulfillers: &mut Query<(Entity, One<&'static mut dyn OwnershipFulfillerAPI<DT>>)>,
	fulfiller_params: &mut DynFulfillerParams<DT>,
	ownership_params: &mut DynOwnershipFulfillerParams<DT>,
) {
	if completed.is_empty() { return; }
	let mut gains: Vec<(Entity, Option<GainOwnershipArgs<DT>>)> = Vec::with_capacity(completed.len());
	let mut waiting: Vec<(Entity, Option<RequestArgs<DT>>)> = Vec::new();
	let mut maybe_unused: SmallVec<[ParamId; 8]> = SmallVec::new();
	for (param_id, item) in completed {
		let params = requests.params(param_id).cloned().expect("ParamId must be allocated during transfer");
		for allowed_tick in item.waiting {
			waiting.push((item.to, Some(RequestArgs {
				param_id,
				params: params.clone(),
				allowed_tick,
			})));
		}
		gains.push((item.to, Some(GainOwnershipArgs {
			params,
			dirty_state: item.dirty_state,
			data: Some(item.data),
		})));
		maybe_unused.push(param_id);
	}
	flush_gain_ownership(&mut gains, fulfillers, ownership_params);
	let mut still_waiting = Vec::new();
	flush_waiting_to_owners(requests, &mut waiting, fulfillers, fulfiller_params, &mut still_waiting);
	debug_assert!(still_waiting.is_empty(), "new owner must accept requests after gain_ownership");
	for param_id in maybe_unused {
		if !requests.is_requested(param_id)
			&& !transfers.contains(param_id)
			&& !completed_transfers.contains(param_id)
		{
			requests.remove_entry(param_id);
		}
	}
}

impl<DT: DataType> StorageRequesterAPI<DT> for Storage<DT> {
	fn request(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		requester: Entity,
		requests: &[StorageRequestArgs<'_, DT>],
	) -> SmallVec<[(ParamId, Option<(DT::Data, DirtyState)>); 1]> {
		let _zone = span!("simple::ownership::Storage::request");
		let mut fulfillers = storage_params.get::<StorageRequesterSystemParams<DT>>();
		let mut out: SmallVec<[(ParamId, Option<(DT::Data, DirtyState)>); 1]> = SmallVec::with_capacity(requests.len());
		let mut param_ids: SmallVec<[ParamId; 4]> = SmallVec::with_capacity(requests.len());

		let mut transfer_probe_indices: SmallVec<[usize; 4]> = SmallVec::new();
		let mut transfer_probe_reqs: SmallVec<[CostArgs<'_, DT>; 4]> = SmallVec::new();
		for (idx, request) in requests.iter().enumerate() {
			let param_id = self.requests.allocate(request.params);
			param_ids.push(param_id);
			out.push((param_id, None));
			if self.transfers.contains(param_id) || self.completed_transfers.contains(param_id) {
				transfer_probe_indices.push(idx);
				transfer_probe_reqs.push(CostArgs {
					param_id,
					params: request.params,
					allowed_tick: request.allowed_tick,
				});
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
			let param_id = param_ids[idx];
			if blocked_during_transfer[idx] {
				if let Some(transfer) = self.transfers.get_mut(param_id) {
					push_unique_tick(&mut transfer.waiting, request.allowed_tick);
				} else if let Some(completed) = self.completed_transfers.get_mut(param_id) {
					push_unique_tick(&mut completed.waiting, request.allowed_tick);
				}
				self.requests.request(requester, param_id, request.allowed_tick, None);
				continue;
			}
			if let Some((dirty_state, data)) = self.data.get(param_id) && *dirty_state >= request.allowed_tick {
				let dirty_state = *dirty_state;
				let data = data.clone();
				self.requests.request(requester, param_id, request.allowed_tick, Some(dirty_state));
				out[idx].1 = Some((data, dirty_state));
				continue;
			}
			self.requests.request(requester, param_id, request.allowed_tick, None);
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
			let results = fulfillers.request(&self.requests, &mut misses);
			for (miss_idx, fulfilling) in results.into_iter().enumerate() {
				let Some(fulfilling) = fulfilling else { continue; };
				let targets = &misses.targets[miss_idx];
				let param_id = misses.param_ids[miss_idx];
				let allowed_tick = misses.allowed_ticks[miss_idx];
				let diffs_len = misses.diffs_lens[miss_idx];
				match fulfilling {
					Fulfilling::Applied(data) => {
						let dirty_state = self.requests.applied(param_id, diffs_len);
						self.data.insert(param_id, (dirty_state, data.clone()));
						let mut remaining = targets.len();
						let mut data = Some(data);
						for &req_idx in targets {
							self.requests.request(requester, param_id, requests[req_idx].allowed_tick, Some(dirty_state));
							remaining -= 1;
							let item_data = if remaining == 0 {
								data.take().expect("last target")
							} else {
								data.as_ref().expect("still present").clone()
							};
							out[req_idx].1 = Some((item_data, dirty_state));
						}
					}
					Fulfilling::Applying(diff_fulfiller) => self.requests.diffing(param_id, allowed_tick, diff_fulfiller, diffs_len),
					Fulfilling::Requested(fulfiller) => self.requests.passed_on(param_id, allowed_tick, fulfiller),
				}
			}
		}

		for (idx, request) in requests.iter().enumerate() {
			if out[idx].1.is_some() || blocked_during_transfer[idx] { continue; }
			let param_id = param_ids[idx];
			if let Some((dirty_state, data)) = self.data.get(param_id) && *dirty_state >= request.allowed_tick {
				let dirty_state = *dirty_state;
				let data = data.clone();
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
		let _zone = span!("simple::ownership::Storage::cancel");
		let mut cancel_grouped: SmallVec<[(Entity, ParamId, DirtyState, Option<u64>); 8]> = SmallVec::new();
		let mut cancel_raw: SmallVec<[(Entity, DirtyState, Option<u64>); 8]> = SmallVec::new();
		for &CancelArgs { param_id, latest, oldest } in cancels {
			cancel_raw.clear();
			self.requests.cancel_into(requester, param_id, latest, oldest, &mut cancel_raw);
			self.release_if_unused(param_id);
			if let Some(transfer) = self.transfers.get_mut(param_id) {
				transfer.waiting.retain(|&tick| self.requests.is_waited(param_id, tick));
			}
			if let Some(completed) = self.completed_transfers.get_mut(param_id) {
				completed.waiting.retain(|&tick| self.requests.is_waited(param_id, tick));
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
		let _zone = span!("simple::ownership::Storage::pass_data");
		let mut accepted: SmallVec<[(usize, DirtyState); 8]> = SmallVec::new();
		let mut deliveries: SmallVec<[(Entity, usize, DirtyState); 8]> = SmallVec::new();
		let mut batch_ticks: FxSmallMap<8, ParamId, DirtyState> = FxSmallMap::default();
		for (idx, pass_slot) in passes.iter_mut().enumerate() {
			let Some(pass) = pass_slot.as_ref() else { continue; };
			if let Some(transfer) = self.transfers.get(pass.param_id) && transfer.from == fulfiller {
				let StoragePassDataArgs { param_id, dirty_state, data } = pass_slot.take().expect("just checked Some");
				let transfer = self.transfers.remove(param_id).expect("It was just found");
				self.completed_transfers.insert(param_id, CompletedTransfer {
					to: transfer.to,
					dirty_state,
					data,
					waiting: transfer.waiting,
				});
				continue;
			}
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
		let _zone = span!("simple::ownership::Storage::dirty_data");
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
		let _zone = span!("simple::ownership::Storage::pass_diff_data");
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

impl<DT: DataType> StorageOwnershipAPI<DT> for Storage<DT> {
	fn transfer(
		&mut self,
		storage_params: &mut DynStorageOwnershipParams<DT>,
		transfers: &mut [Option<TransferArgs<DT>>],
	) {
		let _zone = span!("simple::ownership::Storage::transfer");
		let (mut fulfillers, mut fulfiller_params, mut ownership_params) = storage_params.get::<StorageOwnershipSystemParams<DT>>();

		let mut taken: Vec<(ParamId, TransferArgs<DT>)> = Vec::with_capacity(transfers.len());
		let mut completed_now: Vec<(ParamId, CompletedTransfer<DT>)> = Vec::new();
		for transfer in transfers.iter_mut() {
			let Some(TransferArgs { to, params }) = transfer.take() else { continue; };
			let param_id = self.requests.allocate(&params);
			if let Some(completed) = self.completed_transfers.remove(param_id) {
				let same_target = completed.to == to;
				completed_now.push((param_id, completed));
				if same_target { continue; }
			}
			taken.push((param_id, TransferArgs { to, params }));
		}
		complete_transfers_batch(
			&mut self.requests,
			&self.transfers,
			&self.completed_transfers,
			completed_now,
			&mut fulfillers,
			&mut fulfiller_params,
			&mut ownership_params,
		);
		if taken.is_empty() { return; }

		let mut lose_batches: Vec<(Entity, DT::Params)> = Vec::new();
		let mut cancel_batches: Vec<(Entity, ParamId)> = Vec::new();
		let mut from_req_batches: Vec<(Entity, ParamId, DT::Params)> = Vec::new();
		let mut gain_batches: Vec<(Entity, Option<GainOwnershipArgs<DT>>)> = Vec::new();
		let mut to_waiting_after_gain: Vec<(Entity, Option<RequestArgs<DT>>)> = Vec::new();
		let mut to_waiting_pending: Vec<(Entity, Option<RequestArgs<DT>>)> = Vec::new();
		let mut probe_items: Vec<(Entity, ParamId, DT::Params)> = Vec::new();
		let mut immediate_gain_ids: SmallVec<[ParamId; 4]> = SmallVec::new();

		for (param_id, TransferArgs { to, params }) in taken {
			if let Some(transfer) = self.transfers.get_mut(param_id) {
				if transfer.to == to { continue; }
				let previous_to = transfer.to;
				transfer.to = to;
				lose_batches.push((previous_to, params.clone()));
				let (_, _, to_rerequest) = self.requests.retract_fulfiller(previous_to, param_id);
				let mut waiting = std::mem::take(&mut transfer.waiting);
				for tick in to_rerequest {
					push_unique_tick(&mut waiting, tick);
				}
				to_waiting_pending.extend(waiting.into_iter().map(|allowed_tick| {
					(to, Some(RequestArgs { param_id, params: params.clone(), allowed_tick }))
				}));
				continue;
			}
			probe_items.push((to, param_id, params));
		}

		if !probe_items.is_empty() {
			let probe_reqs: Vec<CostArgs<'_, DT>> = probe_items.iter()
				.map(|(_, param_id, params)| CostArgs { param_id: *param_id, params, allowed_tick: DirtyState::UpToDate })
				.collect();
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

			for ((to, param_id, params), best) in probe_items.into_iter().zip(best_from) {
				self.data.remove(param_id);
				let Some((_, from)) = best else {
					let waiting = self.requests.retract_fulfiller(Entity::PLACEHOLDER, param_id).2;
					gain_batches.push((to, Some(GainOwnershipArgs {
						params: params.clone(),
						dirty_state: DirtyState::UpToDate,
						data: None,
					})));
					to_waiting_after_gain.extend(waiting.into_iter().map(|allowed_tick| {
						(to, Some(RequestArgs { param_id, params: params.clone(), allowed_tick }))
					}));
					immediate_gain_ids.push(param_id);
					continue;
				};
				let (had_up_to_date, had_older, to_rerequest) = self.requests.retract_fulfiller(from, param_id);
				if !had_up_to_date {
					if had_older {
						cancel_batches.push((from, param_id));
					}
					from_req_batches.push((from, param_id, params.clone()));
				}
				lose_batches.push((from, params.clone()));
				self.transfers.insert(param_id, PendingTransfer { from, to, waiting: Vec::new() });
				to_waiting_pending.extend(to_rerequest.into_iter().map(|allowed_tick| {
					(to, Some(RequestArgs { param_id, params: params.clone(), allowed_tick }))
				}));
			}
		}

		if !cancel_batches.is_empty() {
			cancel_batches.sort_by_key(|(entity, _)| *entity);
			let mut cancel_args: SmallVec<[CancelArgs; 8]> = SmallVec::new();
			for chunk in cancel_batches.chunk_by(|a, b| a.0 == b.0) {
				let from = chunk[0].0;
				let Ok((_, mut from_node)) = fulfillers.get_mut(from) else { continue; };
				cancel_args.clear();
				cancel_args.extend(chunk.iter().map(|&(_, param_id)| CancelArgs {
					param_id,
					latest: DirtyState::Dirty { tick: u64::MAX },
					oldest: None,
				}));
				from_node.cancel(&mut fulfiller_params, &cancel_args);
			}
		}

		if !from_req_batches.is_empty() {
			from_req_batches.sort_by_key(|(entity, ..)| *entity);
			let mut opt_reqs: Vec<Option<RequestArgs<DT>>> = Vec::new();
			for chunk in from_req_batches.chunk_by(|a, b| a.0 == b.0) {
				let from = chunk[0].0;
				let Ok((_, mut from_node)) = fulfillers.get_mut(from) else { continue; };
				opt_reqs.clear();
				opt_reqs.extend(chunk.iter().map(|&(_, param_id, ref params)| Some(RequestArgs {
					param_id,
					params: params.clone(),
					allowed_tick: DirtyState::UpToDate,
				})));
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
		for (_, param_id, tick) in still_waiting {
			if let Some(transfer) = self.transfers.get_mut(param_id) {
				push_unique_tick(&mut transfer.waiting, tick);
			}
		}
		for param_id in immediate_gain_ids {
			self.release_if_unused(param_id);
		}
	}
}

fn pass_applied<DT: DataType>(mut storage: ResMut<Storage<DT>>, mut requesters: Requesters<DT>, mut applied: Local<Vec<ParamId>>) {
	let _zone = span!("simple::ownership::Storage::pass_applied");
	let storage = &mut *storage;
	storage.requests.swap_applied(&mut applied);
	let mut stored_entries: Vec<(ParamId, &DT::Data)> = Vec::with_capacity(applied.len());
	let mut deliveries: Vec<(Entity, usize, DirtyState)> = Vec::new();
	for &param_id in applied.iter() {
		let Some((dirty_state, data)) = storage.data.get(param_id) else { continue; };
		let Some(satisfied_requesters) = storage.requests.satisfied(param_id, *dirty_state) else { continue; };
		let entry_idx = stored_entries.len();
		let mut any = false;
		for requester in satisfied_requesters {
			deliveries.push((requester, entry_idx, *dirty_state));
			any = true;
		}
		if any {
			stored_entries.push((param_id, data));
		}
	}
	if !deliveries.is_empty() {
		requesters.pass_stored(&mut deliveries, &stored_entries);
	}
	applied.clear();
}

fn request_again<DT: DataType>(mut storage: ResMut<Storage<DT>>, mut storage_params: DynStorageRequesterParams<DT>, mut fell_short: Local<Vec<(ParamId, DirtyState)>>) {
	let _zone = span!("simple::ownership::Storage::request_again");
	let storage = &mut *storage;
	storage.requests.swap_fell_short(&mut fell_short);
	let mut misses = MissBatch::default();
	for (param_id, allowed_tick) in fell_short.drain(..) {
		if storage.data.get(param_id).is_some_and(|(stored, _)| *stored >= allowed_tick) { continue; }
		if !storage.requests.is_waited(param_id, allowed_tick) || storage.requests.is_in_flight(param_id, allowed_tick) { continue; }
		let idx = misses.param_ids.len();
		let data = &storage.data;
		let storage_requests = &storage.requests;
		misses.push(idx, param_id, allowed_tick, || {
			Some((data.get(param_id)?.1.clone(), storage_requests.diffs(param_id, allowed_tick)?))
		});
	}
	if misses.param_ids.is_empty() { return; }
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

pub(super) fn finish_transfers<DT: DataType>(
	mut storage: ResMut<Storage<DT>>,
	mut fulfillers: Query<(Entity, One<&'static mut dyn OwnershipFulfillerAPI<DT>>)>,
	mut fulfiller_params: DynFulfillerParams<DT>,
	mut ownership_params: DynOwnershipFulfillerParams<DT>,
) {
	let _zone = span!("simple::ownership::Storage::finish_transfers");
	let storage = &mut *storage;
	let completed: Vec<_> = storage.completed_transfers.drain().collect();
	complete_transfers_batch(
		&mut storage.requests,
		&storage.transfers,
		&storage.completed_transfers,
		completed,
		&mut fulfillers,
		&mut fulfiller_params,
		&mut ownership_params,
	);
}

pub trait BileAddOwnershipStorage {
	fn add_ownership_storage<DT: DataType>(&mut self) -> &mut Self;
}

impl BileAddOwnershipStorage for App {
	fn add_ownership_storage<DT: DataType>(&mut self) -> &mut Self {
		self.init_resource::<Storage<DT>>()
			.register_component_as::<dyn StorageRequesterAPI<DT>, Storage<DT>>()
			.register_component_as::<dyn StorageFulfillerAPI<DT>, Storage<DT>>()
			.register_component_as::<dyn diff_api::StorageDiffFulfillerAPI<DT>, Storage<DT>>()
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
