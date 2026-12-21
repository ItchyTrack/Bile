use std::marker::PhantomData;

use bevy::prelude::*;
use bevy_trait_query::{One, RegisterExt};
use small_map::{FxSmallMap, FxSmallSet};
use smallvec::SmallVec;
use tracy_client::span;

use crate::{
	BileDataSchedule, BileDataSystemSet, DataType, DirtyState, ParamId,
	cancel_range::{for_each_unheld_range, in_cancel_range},
	dyn_system_params::{DynParam, RegisterDynParam},
	id::IdMap,
	params::ParamIdAllocator,
};
use super::super::{
	api::{
		StorageRequestArgs, CancelArgs, DirtyDataArgs, DynFulfillerParams, DynRequesterParams,
		DynStorageFulfillerParams, DynStorageRequesterParams, FulfillerAPI, PassDataArgs, CostArgs,
		RequestArgs, RequesterAPI, StorageFulfillerAPI, StorageFulfillerParams, StoragePassDataArgs,
		StorageRequesterAPI, StorageRequesterParams,
	},
	diff as diff_api,
};
use super::api::{
	DynOwnershipFulfillerParams, DynStorageOwnershipParams, GainOwnershipArgs, OwnershipFulfillerAPI,
	StorageOwnershipAPI, StorageOwnershipParams, TransferArgs,
};

struct Entry<DT: DataType> {
	stored: Option<DirtyState>,
	data: Option<DT::Data>,
	requesters: FxSmallMap<2, Entity, (SmallVec<[DirtyState; 2]>, Option<DirtyState>)>,
	fulfillers: FxSmallMap<2, Entity, (SmallVec<[DirtyState; 2]>, Option<DirtyState>)>,
	diffing: Option<(Entity, Option<DirtyState>, Vec<(u64, Option<DT::Diff>)>)>,
	dirties: Option<Vec<(u64, Option<DT::Diff>)>>,
	source: Option<Entity>,
	has_below: u64,
	applied_through: Option<u64>,
}

impl<DT: DataType> Default for Entry<DT> {
	fn default() -> Self {
		Self {
			stored: None,
			data: None,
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

pub struct StorageRequesterSystemParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> DynParam<StorageRequesterParams<DT>> for StorageRequesterSystemParams<DT> {
	type Param = ParamSet<'static, 'static, (
		(Query<'static, 'static, (Entity, One<&'static mut dyn FulfillerAPI<DT>>)>, DynFulfillerParams<'static, 'static, DT>),
		(Query<'static, 'static, (Entity, One<&'static mut dyn diff_api::FulfillerAPI<DT>>)>, diff_api::DynFulfillerParams<'static, 'static, DT>),
	)>;
}

pub struct StorageFulfillerSystemParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> DynParam<StorageFulfillerParams<DT>> for StorageFulfillerSystemParams<DT> {
	type Param = (
		Query<'static, 'static, One<&'static mut dyn RequesterAPI<DT>>>,
		DynRequesterParams<'static, 'static, DT>,
	);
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
	params: ParamIdAllocator<DT::Params>,
	entries: IdMap<ParamId, Entry<DT>>,
	applied: Vec<ParamId>,
	fell_short: Vec<(ParamId, DirtyState)>,
	transfers: IdMap<ParamId, PendingTransfer>,
	completed_transfers: IdMap<ParamId, CompletedTransfer<DT>>,
}

impl<DT: DataType> Default for Storage<DT> {
	fn default() -> Self {
		Self {
			params: ParamIdAllocator::default(),
			entries: IdMap::default(),
			applied: Vec::new(),
			fell_short: Vec::new(),
			transfers: IdMap::default(),
			completed_transfers: IdMap::default(),
		}
	}
}

impl<DT: DataType> Storage<DT> {
	pub fn get(&self, params: &DT::Params) -> Option<(DirtyState, DT::Data)> {
		let param_id = self.params.id(params)?;
		let entry = self.entries.get(param_id)?;
		Some((entry.stored?, entry.data.clone()?))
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
		let mut fulfiller_set = storage_params.get::<StorageRequesterSystemParams<DT>>();
		let mut out: SmallVec<[(ParamId, Option<(DT::Data, DirtyState)>); 1]> = SmallVec::with_capacity(requests.len());
		let mut param_ids: SmallVec<[ParamId; 4]> = SmallVec::with_capacity(requests.len());

		let mut transfer_probe_indices: SmallVec<[usize; 4]> = SmallVec::new();
		let mut transfer_probe_reqs: SmallVec<[CostArgs<'_, DT>; 4]> = SmallVec::new();
		for (idx, request) in requests.iter().enumerate() {
			let (param_id, inserted) = self.params.allocate(request.params);
			if inserted {
				self.entries.insert(param_id, Entry::default());
			}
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
			let mut has_fulfillers: SmallVec<[bool; 8]> = smallvec::smallvec![false; transfer_probe_reqs.len()];
			let (fulfillers, mut fulfiller_params) = fulfiller_set.p0();
			for (_, fulfiller) in fulfillers.iter() {
				let costs = fulfiller.cost(&mut fulfiller_params, &transfer_probe_reqs);
				for (has, cost) in has_fulfillers.iter_mut().zip(costs) {
					if cost.is_some() { *has = true; }
				}
				if has_fulfillers.iter().all(|&has| has) { break; }
			}
			for (idx, has_fulfiller) in transfer_probe_indices.into_iter().zip(has_fulfillers) {
				if !has_fulfiller {
					blocked_during_transfer[idx] = true;
				}
			}
		}

		let mut cost_args: SmallVec<[CostArgs<'_, DT>; 8]> = SmallVec::new();
		let mut miss_diffs_lens: SmallVec<[usize; 4]> = SmallVec::new();
		let mut miss_targets: SmallVec<[SmallVec<[usize; 2]>; 4]> = SmallVec::new();
		let mut diff_miss_indices: SmallVec<[usize; 4]> = SmallVec::new();
		let mut miss_index_map: FxSmallMap<8, (ParamId, DirtyState), usize> = FxSmallMap::default();
		let mut stale_used: FxSmallSet<8, ParamId> = FxSmallSet::default();

		for (idx, request) in requests.iter().enumerate() {
			let param_id = param_ids[idx];
			let entry = self.entries.get_mut(param_id).expect("param_id must be allocated");
			if blocked_during_transfer[idx] {
				if let Some(transfer) = self.transfers.get_mut(param_id) {
					if !transfer.waiting.contains(&request.allowed_tick) {
						transfer.waiting.push(request.allowed_tick);
					}
				} else if let Some(completed) = self.completed_transfers.get_mut(param_id) {
					if !completed.waiting.contains(&request.allowed_tick) {
						completed.waiting.push(request.allowed_tick);
					}
				}
				if let Some((waiting, _)) = entry.requesters.get_mut(&requester) {
					if let Err(pos) = waiting.binary_search(&request.allowed_tick) {
						waiting.insert(pos, request.allowed_tick);
					}
				} else {
					entry.requesters.insert(requester, (smallvec::smallvec![request.allowed_tick], None));
				}
				continue;
			}
			if let Some(dirty_state) = entry.stored && dirty_state >= request.allowed_tick {
				let data = entry.data.clone().expect("stored entry must have data");
				if let Some((waiting, usage)) = entry.requesters.get_mut(&requester) {
					let count = waiting.partition_point(|&w| w <= dirty_state);
					let mut wanted = request.allowed_tick;
					if count > 0 {
						wanted = wanted.max(waiting[count - 1]);
						waiting.drain(..count);
					}
					*usage = Some(wanted);
				} else {
					entry.requesters.insert(requester, (SmallVec::new(), Some(request.allowed_tick)));
				}
				out[idx].1 = Some((data, dirty_state));
				continue;
			}
			if let Some((waiting, _)) = entry.requesters.get_mut(&requester) {
				if let Err(pos) = waiting.binary_search(&request.allowed_tick) {
					waiting.insert(pos, request.allowed_tick);
				}
			} else {
				entry.requesters.insert(requester, (smallvec::smallvec![request.allowed_tick], None));
			}
			let in_flight = entry.fulfillers.iter().any(|(_, (passed_on, _))| passed_on.contains(&request.allowed_tick))
				|| entry.diffing.as_ref().is_some_and(|&(_, wanted, _)| wanted == Some(request.allowed_tick));
			if in_flight {
				continue;
			}
			let key = (param_id, request.allowed_tick);
			if let Some(&miss_idx) = miss_index_map.get(&key) {
				miss_targets[miss_idx].push(idx);
				continue;
			}
			let diffs_len = if !stale_used.contains(&param_id)
				&& entry.diffing.is_none()
				&& entry.stored.is_some()
				&& let Some(dirties) = entry.dirties.as_ref()
			{
				let blocked = dirties.iter().find(|(_, diff)| diff.is_none()).map(|&(tick, _)| tick);
				let (applicable, rest) = dirties.split_at(dirties.partition_point(|&(tick, _)| blocked.is_none_or(|blocked| tick < blocked)));
				let rest_state = rest.first().map_or(DirtyState::UpToDate, |&(tick, _)| DirtyState::Dirty { tick });
				if !applicable.is_empty() && rest_state.satisfies(request.allowed_tick) {
					stale_used.insert(param_id);
					applicable.len()
				} else {
					0
				}
			} else {
				0
			};
			let miss_idx = cost_args.len();
			miss_index_map.insert(key, miss_idx);
			cost_args.push(CostArgs {
				param_id,
				params: request.params,
				allowed_tick: request.allowed_tick,
			});
			miss_diffs_lens.push(diffs_len);
			miss_targets.push(smallvec::smallvec![idx]);
			if diffs_len > 0 {
				diff_miss_indices.push(miss_idx);
			}
		}

		let mut any_applied = false;
		let count = cost_args.len();
		if count > 0 {
			let mut best: SmallVec<[Option<(f32, Entity, bool)>; 8]> = smallvec::smallvec![None; count];
			{
				let (fulfillers, mut fulfiller_params) = fulfiller_set.p0();
				for (entity, fulfiller) in fulfillers.iter() {
					let costs = fulfiller.cost(&mut fulfiller_params, &cost_args);
					for (best, cost) in best.iter_mut().zip(costs) {
						if let Some(cost) = cost && best.is_none_or(|(best_cost, ..)| cost < best_cost) {
							*best = Some((cost, entity, false));
						}
					}
				}
			}

			let mut diff_diffs: SmallVec<[SmallVec<[DT::Diff; 1]>; 8]> = SmallVec::new();
			let mut diff_winners: SmallVec<[(Entity, usize, usize); 8]> = SmallVec::new();
			if !diff_miss_indices.is_empty() {
				let (diff_fulfillers, mut diff_fulfiller_params) = fulfiller_set.p1();
				if diff_fulfillers.iter().next().is_some() {
					diff_diffs.reserve(diff_miss_indices.len());
					for &miss_idx in &diff_miss_indices {
						let param_id = cost_args[miss_idx].param_id;
						let diffs_len = miss_diffs_lens[miss_idx];
						let dirties = self.entries.get(param_id).expect("The diffs came from here").dirties.as_ref().expect("The diffs came from here");
						diff_diffs.push(dirties[..diffs_len].iter().map(|(_, diff)| diff.clone().expect("before first dirty without a diff")).collect());
					}
					let diff_cost_args: SmallVec<[diff_api::CostArgs<'_, DT>; 8]> = diff_miss_indices.iter()
						.zip(&diff_diffs)
						.map(|(&miss_idx, diffs)| diff_api::CostArgs {
							param_id: cost_args[miss_idx].param_id,
							params: cost_args[miss_idx].params,
							allowed_tick: cost_args[miss_idx].allowed_tick,
							diffs,
						})
						.collect();
					for (entity, diff_fulfiller) in diff_fulfillers.iter() {
						let costs = diff_fulfiller.cost(&mut diff_fulfiller_params, &diff_cost_args);
						for (&miss_idx, cost) in diff_miss_indices.iter().zip(costs) {
							if let Some(cost) = cost && best[miss_idx].is_none_or(|(best_cost, ..)| cost < best_cost) {
								best[miss_idx] = Some((cost, entity, true));
							}
						}
					}
					for (pos, &miss_idx) in diff_miss_indices.iter().enumerate() {
						if let Some((_, entity, true)) = best[miss_idx] {
							diff_winners.push((entity, miss_idx, pos));
						}
					}
				}
			}

			let mut reg_winners: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
			for (miss_idx, winner) in best.into_iter().enumerate() {
				match winner {
					Some((_, _, true)) => {}
					Some((_, entity, false)) => reg_winners.push((entity, miss_idx)),
					None => panic!("No fulfiller of {} can fulfill the request", std::any::type_name::<DT>()),
				}
			}

			if !diff_winners.is_empty() {
				diff_winners.sort_by_key(|(entity, ..)| *entity);
				let (mut diff_fulfillers, mut diff_fulfiller_params) = fulfiller_set.p1();
				let mut diff_requests: SmallVec<[Option<diff_api::RequestArgs<DT>>; 4]> = SmallVec::new();
				for chunk in diff_winners.chunk_by(|a, b| a.0 == b.0) {
					let entity = chunk[0].0;
					diff_requests.clear();
					for &(_, idx, pos) in chunk {
						let arg = &cost_args[idx];
						let data = self.entries.get(arg.param_id).expect("stored entry must have entry").data.clone().expect("stored entry must have data");
						diff_requests.push(Some(diff_api::RequestArgs {
							param_id: arg.param_id,
							params: arg.params.clone(),
							allowed_tick: arg.allowed_tick,
							data,
							diffs: std::mem::take(&mut diff_diffs[pos]),
						}));
					}
					let applied = diff_fulfillers.get_mut(entity).expect("It was just found").1
						.request(&mut diff_fulfiller_params, &mut diff_requests);
					for (&(_, miss_idx, _), applied_data) in chunk.iter().zip(applied) {
						let param_id = cost_args[miss_idx].param_id;
						let allowed_tick = cost_args[miss_idx].allowed_tick;
						let diffs_len = miss_diffs_lens[miss_idx];
						let entry = self.entries.get_mut(param_id).expect("The diffs came from here");
						let dirties = entry.dirties.as_mut().expect("The diffs came from here");
						if let Some(data) = applied_data {
							entry.applied_through = dirties.drain(..diffs_len).last().map(|(tick, _)| tick);
							let dirty_state = dirties.first().map_or(DirtyState::UpToDate, |&(tick, _)| DirtyState::Dirty { tick });
							entry.stored = Some(dirty_state);
							self.applied.push(param_id);
							any_applied = true;
							for &req_idx in &miss_targets[miss_idx] {
								if let Some((waiting, usage)) = entry.requesters.get_mut(&requester) {
									let count = waiting.partition_point(|&w| w <= dirty_state);
									let mut wanted = requests[req_idx].allowed_tick;
									if count > 0 {
										wanted = wanted.max(waiting[count - 1]);
										waiting.drain(..count);
									}
									*usage = Some(wanted);
								}
								out[req_idx].1 = Some((data.clone(), dirty_state));
							}
							entry.data = Some(data);
						} else {
							let handed = dirties.drain(..diffs_len).collect();
							entry.diffing = Some((entity, Some(allowed_tick), handed));
						}
					}
				}
			}

			if !reg_winners.is_empty() {
				reg_winners.sort_by_key(|(entity, _)| *entity);
				let (mut fulfillers, mut fulfiller_params) = fulfiller_set.p0();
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
					for &(_, miss_idx) in chunk {
						let param_id = cost_args[miss_idx].param_id;
						let allowed_tick = cost_args[miss_idx].allowed_tick;
						let entry = self.entries.get_mut(param_id).expect("param_id must be allocated");
						if let Some((passed_on, _)) = entry.fulfillers.get_mut(&entity) {
							if let Err(pos) = passed_on.binary_search(&allowed_tick) {
								passed_on.insert(pos, allowed_tick);
							}
						} else {
							entry.fulfillers.insert(entity, (smallvec::smallvec![allowed_tick], None));
						}
					}
				}
			}
		}

		if any_applied {
			for (idx, request) in requests.iter().enumerate() {
				if out[idx].1.is_some() || blocked_during_transfer[idx] { continue; }
				let param_id = param_ids[idx];
				let entry = self.entries.get_mut(param_id).expect("param_id must be allocated");
				if let Some(dirty_state) = entry.stored && dirty_state >= request.allowed_tick {
					let data = entry.data.clone().expect("stored entry must have data");
					if let Some((waiting, usage)) = entry.requesters.get_mut(&requester) {
						let count = waiting.partition_point(|&w| w <= dirty_state);
						let mut wanted = request.allowed_tick;
						if count > 0 {
							wanted = wanted.max(waiting[count - 1]);
							waiting.drain(..count);
						}
						*usage = Some(wanted);
					}
					out[idx].1 = Some((data, dirty_state));
				}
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
		let mut cancelled: SmallVec<[DirtyState; 8]> = SmallVec::new();
		let mut cancel_ranges: SmallVec<[(DirtyState, Option<u64>); 8]> = SmallVec::new();
		for &CancelArgs { param_id, latest, oldest } in cancels {
			if let Some(entry) = self.entries.get_mut(param_id)
				&& let Some((waiting, usage)) = entry.requesters.get_mut(&requester)
			{
				let prev_len = waiting.len();
				waiting.retain(|w| !in_cancel_range(*w, latest, oldest));
				let waited = waiting.len() != prev_len;
				let used = usage.is_some_and(|usage| in_cancel_range(usage, latest, oldest));
				if used { *usage = None; }
				if waited || used {
					if waiting.is_empty() && usage.is_none() { entry.requesters.remove(&requester); }
					if entry.requesters.is_empty() {
						let fulfillers = std::mem::take(&mut entry.fulfillers);
						let diffing = entry.diffing.take();
						entry.dirties = None;
						entry.source = None;
						entry.has_below = 0;
						entry.applied_through = None;
						entry.stored = None;
						cancel_grouped.extend(
							fulfillers.into_iter()
								.map(|(fulfiller, _)| fulfiller)
								.chain(diffing.map(|(diff_fulfiller, ..)| diff_fulfiller))
								.map(|fulfiller| (fulfiller, param_id, DirtyState::UpToDate, None)),
						);
					} else {
						let Entry { requesters, fulfillers, diffing, dirties, source, .. } = entry;
						let unwaited = |dirty_state: &DirtyState| in_cancel_range(*dirty_state, latest, oldest) && !requesters.iter().any(|(_, (waiting, _))| waiting.contains(dirty_state));
						if fulfillers.iter().any(|(_, (passed_on, used))| used.is_some() || !passed_on.iter().all(unwaited)) {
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
								passed_on.retain(|dirty_state| !cancel_ranges.iter().any(|&(l, o)| in_cancel_range(*dirty_state, l, o)));
								cancel_grouped.extend(cancel_ranges.drain(..).map(|(l, o)| (fulfiller, param_id, l, o)));
								!passed_on.is_empty() || used.is_some()
							});
						}
						if let Some((diff_fulfiller, Some(wanted), _)) = *diffing && unwaited(&wanted) {
							cancel_grouped.push((diff_fulfiller, param_id, latest, oldest));
							let (_, _, mut handed) = diffing.take().expect("It was just found");
							let dirties = dirties.as_mut().expect("The diffs came from here");
							handed.append(dirties);
							handed.sort_by_key(|&(tick, _)| tick);
							*dirties = handed;
						}
					}
				}
			}
			let is_requested = self.entries.get(param_id).is_some_and(|e| !e.requesters.is_empty());
			if !is_requested {
				if !self.transfers.contains(param_id) && !self.completed_transfers.contains(param_id) {
					self.params.remove(param_id);
					self.entries.remove(param_id);
				} else if let Some(entry) = self.entries.get_mut(param_id) {
					entry.stored = None;
					entry.data = None;
				}
			}
			if let Some(transfer) = self.transfers.get_mut(param_id) {
				let entry = self.entries.get(param_id);
				transfer.waiting.retain(|&tick| entry.is_some_and(|e| e.requesters.iter().any(|(_, (waiting, _))| waiting.contains(&tick))));
			}
			if let Some(completed) = self.completed_transfers.get_mut(param_id) {
				let entry = self.entries.get(param_id);
				completed.waiting.retain(|&tick| entry.is_some_and(|e| e.requesters.iter().any(|(_, (waiting, _))| waiting.contains(&tick))));
			}
		}
		if !cancel_grouped.is_empty() {
			cancel_grouped.sort_by_key(|(entity, ..)| *entity);
			let mut fulfiller_set = storage_params.get::<StorageRequesterSystemParams<DT>>();
			let mut fallback: SmallVec<[(Entity, ParamId, DirtyState, Option<u64>); 8]> = SmallVec::new();
			let mut args: SmallVec<[CancelArgs; 8]> = SmallVec::new();
			{
				let (mut fulfillers, mut fulfiller_params) = fulfiller_set.p0();
				for chunk in cancel_grouped.chunk_by(|a, b| a.0 == b.0) {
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
			if !fallback.is_empty() {
				let (mut diff_fulfillers, mut diff_fulfiller_params) = fulfiller_set.p1();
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
		let mut accepted: SmallVec<[usize; 8]> = SmallVec::new();
		let mut deliveries: SmallVec<[(Entity, usize, DirtyState); 8]> = SmallVec::new();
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
			let Some(entry) = self.entries.get_mut(pass.param_id) else {
				*pass_slot = None;
				continue;
			};
			let Some((passed_on, used)) = entry.fulfillers.get_mut(&fulfiller) else {
				*pass_slot = None;
				continue;
			};
			let dirty_state = pass.dirty_state;
			let count = passed_on.partition_point(|&w| w <= dirty_state);
			if count > 0 {
				*used = Some(passed_on[count - 1]);
				passed_on.drain(..count);
			}
			if entry.stored.is_some_and(|stored| stored > dirty_state) {
				*pass_slot = None;
				continue;
			}
			entry.stored = Some(dirty_state);
			entry.source = Some(fulfiller);
			entry.has_below = match dirty_state { DirtyState::Dirty { tick } => tick, DirtyState::UpToDate => 0 };
			entry.applied_through = None;
			if let Some((_, wanted, handed)) = &mut entry.diffing && let Some(wanted) = wanted.take() {
				self.fell_short.push((pass.param_id, wanted));
				let mut restored = std::mem::take(handed);
				let dirties = entry.dirties.as_mut().expect("The diffs came from here");
				restored.append(dirties);
				restored.sort_by_key(|&(tick, _)| tick);
				*dirties = restored;
			}
			match (&mut entry.dirties, dirty_state) {
				(dirties, DirtyState::UpToDate) => *dirties = Some(Vec::new()),
				(Some(dirties), DirtyState::Dirty { tick }) => {
					dirties.retain(|&(dirty_tick, _)| dirty_tick >= tick);
					if dirties.first().is_none_or(|&(first, _)| first > tick) { dirties.insert(0, (tick, None)); }
				}
				(None, _) => {}
			}
			entry.requesters.retain(|&requester, (waiting, usage)| {
				let count = waiting.partition_point(|&w| w <= dirty_state);
				if count > 0 {
					*usage = Some(waiting[count - 1]);
					waiting.drain(..count);
					deliveries.push((requester, idx, dirty_state));
				}
				true
			});
			accepted.push(idx);
		}
		if !deliveries.is_empty() {
			let (mut requesters, mut requester_params) = storage_params.get::<StorageFulfillerSystemParams<DT>>();
			deliveries.sort_by_key(|(entity, ..)| *entity);
			let mut args: SmallVec<[PassDataArgs<'_, DT>; 8]> = SmallVec::new();
			for chunk in deliveries.chunk_by(|a, b| a.0 == b.0) {
				let entity = chunk[0].0;
				let Ok(mut requester) = requesters.get_mut(entity) else { continue; };
				args.clear();
				for &(_, idx, dirty_state) in chunk {
					let item = passes[idx].as_ref().expect("accepted index must be Some");
					args.push(PassDataArgs { param_id: item.param_id, dirty_state, data: &item.data });
				}
				requester.pass_data(&mut requester_params, &args);
			}
		}
		for idx in accepted {
			let pass = passes[idx].take().expect("accepted pass must be Some");
			self.entries.get_mut(pass.param_id).expect("accepted entry must exist").data = Some(pass.data);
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
			let Some(entry) = self.entries.get_mut(param_id) else { continue; };
			if last_clean_tick >= entry.has_below {
				if let Some(stored) = &mut entry.stored {
					*stored = (*stored).min(DirtyState::Dirty { tick: last_clean_tick });
				}
				if let Some(dirties) = &mut entry.dirties {
					let diff = diff.filter(|_| entry.applied_through.is_none_or(|applied_through| last_clean_tick > applied_through));
					dirties.insert(dirties.partition_point(|&(tick, _)| tick <= last_clean_tick), (last_clean_tick, diff.cloned()));
				}
			}
			for (&requester, _) in entry.requesters.iter() {
				deliveries.push((requester, idx));
			}
		}
		if !deliveries.is_empty() {
			let (mut requesters, mut requester_params) = storage_params.get::<StorageFulfillerSystemParams<DT>>();
			deliveries.sort_by_key(|(entity, ..)| *entity);
			let mut args: SmallVec<[DirtyDataArgs<'_, DT>; 8]> = SmallVec::new();
			for chunk in deliveries.chunk_by(|a, b| a.0 == b.0) {
				let entity = chunk[0].0;
				let Ok(mut requester) = requesters.get_mut(entity) else { continue; };
				args.clear();
				for &(_, idx) in chunk {
					let dirty = &dirtied[idx];
					args.push(DirtyDataArgs {
						param_id: dirty.param_id,
						last_clean_tick: dirty.last_clean_tick,
						diff: dirty.diff,
					});
				}
				requester.dirty_data(&mut requester_params, &args);
			}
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
		let mut accepted: SmallVec<[usize; 8]> = SmallVec::new();
		let mut deliveries: SmallVec<[(Entity, usize, DirtyState); 8]> = SmallVec::new();
		for (idx, pass_slot) in passes.iter_mut().enumerate() {
			let Some(pass) = pass_slot.as_ref() else { continue; };
			let Some(entry) = self.entries.get_mut(pass.param_id) else {
				*pass_slot = None;
				continue;
			};
			if !entry.diffing.as_ref().is_some_and(|&(diff_fulfiller, ..)| diff_fulfiller == fulfiller) {
				*pass_slot = None;
				continue;
			}
			let (_, wanted, handed) = entry.diffing.take().expect("It was just found");
			let dirties = entry.dirties.as_mut().expect("The diffs came from here");
			if let Some(&(last, _)) = handed.last() {
				entry.applied_through = Some(last);
				for (_, diff) in dirties.iter_mut().filter(|(tick, _)| *tick <= last) { *diff = None; }
			}
			let dirty_state = dirties.first().map_or(DirtyState::UpToDate, |&(tick, _)| DirtyState::Dirty { tick });
			let Some(wanted) = wanted else {
				*pass_slot = None;
				continue;
			};
			if !dirty_state.satisfies(wanted) {
				self.fell_short.push((pass.param_id, wanted));
			}
			if entry.stored.is_some_and(|stored| stored > dirty_state) {
				*pass_slot = None;
				continue;
			}
			entry.stored = Some(dirty_state);
			entry.requesters.retain(|&requester, (waiting, usage)| {
				let count = waiting.partition_point(|&w| w <= dirty_state);
				if count > 0 {
					*usage = Some(waiting[count - 1]);
					waiting.drain(..count);
					deliveries.push((requester, idx, dirty_state));
				}
				true
			});
			accepted.push(idx);
		}
		if !deliveries.is_empty() {
			let (mut requesters, mut requester_params) = storage_params.get::<StorageFulfillerSystemParams<DT>>();
			deliveries.sort_by_key(|(entity, ..)| *entity);
			let mut args: SmallVec<[PassDataArgs<'_, DT>; 8]> = SmallVec::new();
			for chunk in deliveries.chunk_by(|a, b| a.0 == b.0) {
				let entity = chunk[0].0;
				let Ok(mut requester) = requesters.get_mut(entity) else { continue; };
				args.clear();
				for &(_, idx, dirty_state) in chunk {
					let item = passes[idx].as_ref().expect("accepted index must be Some");
					args.push(PassDataArgs { param_id: item.param_id, dirty_state, data: &item.data });
				}
				requester.pass_data(&mut requester_params, &args);
			}
		}
		for idx in accepted {
			let pass = passes[idx].take().expect("accepted pass must be Some");
			self.entries.get_mut(pass.param_id).expect("accepted entry must exist").data = Some(pass.data);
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
			let (param_id, inserted) = self.params.allocate(&params);
			if inserted {
				self.entries.insert(param_id, Entry::default());
			}
			if let Some(completed) = self.completed_transfers.remove(param_id) {
				let same_target = completed.to == to;
				completed_now.push((param_id, completed));
				if same_target { continue; }
			}
			taken.push((param_id, TransferArgs { to, params }));
		}
		if !completed_now.is_empty() {
			let mut gains: Vec<(Entity, Option<GainOwnershipArgs<DT>>)> = Vec::with_capacity(completed_now.len());
			let mut waiting: Vec<(Entity, Option<RequestArgs<DT>>)> = Vec::new();
			let mut maybe_unused: SmallVec<[ParamId; 8]> = SmallVec::new();
			for (param_id, item) in completed_now {
				let params = self.params.get(param_id).cloned().expect("ParamId must be allocated during transfer");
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
			gains.sort_by_key(|(to, _)| *to);
			let mut batch: SmallVec<[Option<GainOwnershipArgs<DT>>; 8]> = SmallVec::new();
			for chunk in gains.chunk_by_mut(|a, b| a.0 == b.0) {
				let to = chunk[0].0;
				let Ok((_, mut to_node)) = fulfillers.get_mut(to) else { continue; };
				batch.clear();
				batch.extend(chunk.iter_mut().map(|(_, arg)| arg.take()));
				to_node.gain_ownership(&mut ownership_params, &mut batch);
			}
			if !waiting.is_empty() {
				waiting.sort_by_key(|(to, _)| *to);
				let mut send_reqs: Vec<Option<RequestArgs<DT>>> = Vec::new();
				for chunk in waiting.chunk_by_mut(|a, b| a.0 == b.0) {
					let to = chunk[0].0;
					let Ok((_, mut to_node)) = fulfillers.get_mut(to) else { continue; };
					let cost_reqs: SmallVec<[CostArgs<'_, DT>; 8]> = chunk.iter()
						.map(|(_, req)| {
							let req = req.as_ref().expect("Waiting entry populated");
							CostArgs { param_id: req.param_id, params: &req.params, allowed_tick: req.allowed_tick }
						})
						.collect();
					let costs = to_node.cost(&mut fulfiller_params, &cost_reqs);
					drop(cost_reqs);
					send_reqs.clear();
					for ((_, req_opt), cost) in chunk.iter_mut().zip(costs) {
						let req = req_opt.take().expect("Waiting entry populated");
						if cost.is_some() {
							let entry = self.entries.get_mut(req.param_id).expect("param_id must be allocated");
							if let Some((passed_on, _)) = entry.fulfillers.get_mut(&to) {
								if let Err(pos) = passed_on.binary_search(&req.allowed_tick) {
									passed_on.insert(pos, req.allowed_tick);
								}
							} else {
								entry.fulfillers.insert(to, (smallvec::smallvec![req.allowed_tick], None));
							}
							send_reqs.push(Some(req));
						} else {
							debug_assert!(false, "new owner must accept requests after gain_ownership");
						}
					}
					if !send_reqs.is_empty() {
						to_node.request(&mut fulfiller_params, &mut send_reqs);
					}
				}
			}
			for param_id in maybe_unused {
				if !self.entries.get(param_id).is_some_and(|e| !e.requesters.is_empty())
					&& !self.transfers.contains(param_id)
					&& !self.completed_transfers.contains(param_id)
				{
					self.params.remove(param_id);
					self.entries.remove(param_id);
				}
			}
		}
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
				let mut waiting = std::mem::take(&mut transfer.waiting);
				if let Some(entry) = self.entries.get_mut(param_id) {
					if entry.source == Some(previous_to) { entry.source = None; }
					entry.fulfillers.remove(&previous_to);
					if let Some((_, _, mut handed)) = entry.diffing.take() && let Some(dirties) = entry.dirties.as_mut() {
						handed.append(dirties);
						handed.sort_by_key(|&(tick, _)| tick);
						*dirties = handed;
					}
					for (_, (req_waiting, _)) in entry.requesters.iter() {
						for &dirty_state in req_waiting {
							let in_flight = entry.fulfillers.iter().any(|(_, (passed_on, _))| passed_on.contains(&dirty_state));
							if !in_flight && !waiting.contains(&dirty_state) {
								waiting.push(dirty_state);
							}
						}
					}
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
				if let Some(entry) = self.entries.get_mut(param_id) {
					entry.stored = None;
					entry.data = None;
				}
				let Some((_, from)) = best else {
					let mut waiting: Vec<DirtyState> = Vec::new();
					if let Some(entry) = self.entries.get_mut(param_id) {
						if let Some((_, _, mut handed)) = entry.diffing.take() && let Some(dirties) = entry.dirties.as_mut() {
							handed.append(dirties);
							handed.sort_by_key(|&(tick, _)| tick);
							*dirties = handed;
						}
						for (_, (req_waiting, _)) in entry.requesters.iter() {
							for &dirty_state in req_waiting {
								let in_flight = entry.fulfillers.iter().any(|(_, (passed_on, _))| passed_on.contains(&dirty_state));
								if !in_flight && !waiting.contains(&dirty_state) {
									waiting.push(dirty_state);
								}
							}
						}
					}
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
				let mut had_up_to_date = false;
				let mut had_older = false;
				let mut to_rerequest: Vec<DirtyState> = Vec::new();
				if let Some(entry) = self.entries.get_mut(param_id) {
					if entry.source == Some(from) { entry.source = None; }
					let removed = entry.fulfillers.remove(&from);
					had_up_to_date = removed.as_ref().is_some_and(|(passed_on, _)| passed_on.contains(&DirtyState::UpToDate));
					had_older = removed.as_ref().is_some_and(|(passed_on, _)| passed_on.iter().any(|&s| s != DirtyState::UpToDate));
					if let Some((_, _, mut handed)) = entry.diffing.take() && let Some(dirties) = entry.dirties.as_mut() {
						handed.append(dirties);
						handed.sort_by_key(|&(tick, _)| tick);
						*dirties = handed;
					}
					for (_, (req_waiting, _)) in entry.requesters.iter() {
						for &dirty_state in req_waiting {
							let in_flight = entry.fulfillers.iter().any(|(_, (passed_on, _))| passed_on.contains(&dirty_state));
							if !in_flight && !to_rerequest.contains(&dirty_state) {
								to_rerequest.push(dirty_state);
							}
						}
					}
				}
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

		if !gain_batches.is_empty() {
			gain_batches.sort_by_key(|(to, _)| *to);
			let mut batch: SmallVec<[Option<GainOwnershipArgs<DT>>; 8]> = SmallVec::new();
			for chunk in gain_batches.chunk_by_mut(|a, b| a.0 == b.0) {
				let to = chunk[0].0;
				let Ok((_, mut to_node)) = fulfillers.get_mut(to) else { continue; };
				batch.clear();
				batch.extend(chunk.iter_mut().map(|(_, arg)| arg.take()));
				to_node.gain_ownership(&mut ownership_params, &mut batch);
			}
		}

		if !to_waiting_after_gain.is_empty() {
			to_waiting_after_gain.sort_by_key(|(to, _)| *to);
			let mut send_reqs: Vec<Option<RequestArgs<DT>>> = Vec::new();
			for chunk in to_waiting_after_gain.chunk_by_mut(|a, b| a.0 == b.0) {
				let to = chunk[0].0;
				let Ok((_, mut to_node)) = fulfillers.get_mut(to) else { continue; };
				let cost_reqs: SmallVec<[CostArgs<'_, DT>; 8]> = chunk.iter()
					.map(|(_, req)| {
						let req = req.as_ref().expect("Waiting entry populated");
						CostArgs { param_id: req.param_id, params: &req.params, allowed_tick: req.allowed_tick }
					})
					.collect();
				let costs = to_node.cost(&mut fulfiller_params, &cost_reqs);
				drop(cost_reqs);
				send_reqs.clear();
				for ((_, req_opt), cost) in chunk.iter_mut().zip(costs) {
					let req = req_opt.take().expect("Waiting entry populated");
					if cost.is_some() {
						let entry = self.entries.get_mut(req.param_id).expect("param_id must be allocated");
						if let Some((passed_on, _)) = entry.fulfillers.get_mut(&to) {
							if let Err(pos) = passed_on.binary_search(&req.allowed_tick) {
								passed_on.insert(pos, req.allowed_tick);
							}
						} else {
							entry.fulfillers.insert(to, (smallvec::smallvec![req.allowed_tick], None));
						}
						send_reqs.push(Some(req));
					}
				}
				if !send_reqs.is_empty() {
					to_node.request(&mut fulfiller_params, &mut send_reqs);
				}
			}
		}

		if !to_waiting_pending.is_empty() {
			to_waiting_pending.sort_by_key(|(to, _)| *to);
			let mut send_reqs: Vec<Option<RequestArgs<DT>>> = Vec::new();
			for chunk in to_waiting_pending.chunk_by_mut(|a, b| a.0 == b.0) {
				let to = chunk[0].0;
				let Ok((_, mut to_node)) = fulfillers.get_mut(to) else { continue; };
				let cost_reqs: SmallVec<[CostArgs<'_, DT>; 8]> = chunk.iter()
					.map(|(_, req)| {
						let req = req.as_ref().expect("Waiting entry populated");
						CostArgs { param_id: req.param_id, params: &req.params, allowed_tick: req.allowed_tick }
					})
					.collect();
				let costs = to_node.cost(&mut fulfiller_params, &cost_reqs);
				drop(cost_reqs);
				send_reqs.clear();
				for ((_, req_opt), cost) in chunk.iter_mut().zip(costs) {
					let req = req_opt.take().expect("Waiting entry populated");
					if cost.is_some() {
						let entry = self.entries.get_mut(req.param_id).expect("param_id must be allocated");
						if let Some((passed_on, _)) = entry.fulfillers.get_mut(&to) {
							if let Err(pos) = passed_on.binary_search(&req.allowed_tick) {
								passed_on.insert(pos, req.allowed_tick);
							}
						} else {
							entry.fulfillers.insert(to, (smallvec::smallvec![req.allowed_tick], None));
						}
						send_reqs.push(Some(req));
					} else if let Some(transfer) = self.transfers.get_mut(req.param_id) {
						if !transfer.waiting.contains(&req.allowed_tick) {
							transfer.waiting.push(req.allowed_tick);
						}
					}
				}
				if !send_reqs.is_empty() {
					to_node.request(&mut fulfiller_params, &mut send_reqs);
				}
			}
		}

		for param_id in immediate_gain_ids {
			if !self.entries.get(param_id).is_some_and(|e| !e.requesters.is_empty()) {
				if !self.transfers.contains(param_id) && !self.completed_transfers.contains(param_id) {
					self.params.remove(param_id);
					self.entries.remove(param_id);
				} else if let Some(entry) = self.entries.get_mut(param_id) {
					entry.stored = None;
					entry.data = None;
				}
			}
		}
	}
}

fn pass_applied<DT: DataType>(
	mut storage: ResMut<Storage<DT>>,
	mut requesters: Query<One<&mut dyn RequesterAPI<DT>>>,
	mut requester_params: DynRequesterParams<DT>,
	mut applied: Local<Vec<ParamId>>,
) {
	let _zone = span!("simple::ownership::Storage::pass_applied");
	let storage = &mut *storage;
	applied.clear();
	std::mem::swap(&mut storage.applied, &mut *applied);
	if applied.is_empty() { return; }
	let mut deliveries: SmallVec<[(Entity, ParamId, DirtyState); 8]> = SmallVec::new();
	for &param_id in applied.iter() {
		let Some(entry) = storage.entries.get_mut(param_id) else { continue; };
		let Some(dirty_state) = entry.stored else { continue; };
		if entry.data.is_none() { continue; }
		entry.requesters.retain(|&requester, (waiting, usage)| {
			let count = waiting.partition_point(|&w| w <= dirty_state);
			if count > 0 {
				*usage = Some(waiting[count - 1]);
				waiting.drain(..count);
				deliveries.push((requester, param_id, dirty_state));
			}
			true
		});
	}
	if deliveries.is_empty() { return; }
	deliveries.sort_by_key(|(entity, ..)| *entity);
	let mut args: SmallVec<[PassDataArgs<'_, DT>; 8]> = SmallVec::new();
	for chunk in deliveries.chunk_by(|a, b| a.0 == b.0) {
		let entity = chunk[0].0;
		let Ok(mut requester) = requesters.get_mut(entity) else { continue; };
		args.clear();
		for &(_, param_id, dirty_state) in chunk {
			let data = storage.entries.get(param_id).expect("just found").data.as_ref().expect("just found");
			args.push(PassDataArgs { param_id, dirty_state, data });
		}
		requester.pass_data(&mut requester_params, &args);
	}
}

fn request_again<DT: DataType>(
	mut storage: ResMut<Storage<DT>>,
	mut storage_params: DynStorageRequesterParams<DT>,
	mut fell_short: Local<Vec<(ParamId, DirtyState)>>,
) {
	let _zone = span!("simple::ownership::Storage::request_again");
	let storage = &mut *storage;
	fell_short.clear();
	std::mem::swap(&mut storage.fell_short, &mut *fell_short);
	if fell_short.is_empty() { return; }

	let mut cost_args: SmallVec<[CostArgs<'_, DT>; 8]> = SmallVec::new();
	let mut miss_diffs_lens: SmallVec<[usize; 4]> = SmallVec::new();
	let mut diff_miss_indices: SmallVec<[usize; 4]> = SmallVec::new();
	let mut miss_index_map: FxSmallMap<8, (ParamId, DirtyState), usize> = FxSmallMap::default();
	let mut stale_used: FxSmallSet<8, ParamId> = FxSmallSet::default();

	for &(param_id, allowed_tick) in fell_short.iter() {
		let Some(entry) = storage.entries.get(param_id) else { continue; };
		if entry.stored.is_some_and(|stored| stored >= allowed_tick) { continue; }
		let waited = entry.requesters.iter().any(|(_, (waiting, _))| waiting.contains(&allowed_tick));
		let in_flight = entry.fulfillers.iter().any(|(_, (passed_on, _))| passed_on.contains(&allowed_tick))
			|| entry.diffing.as_ref().is_some_and(|&(_, wanted, _)| wanted == Some(allowed_tick));
		if !waited || in_flight { continue; }
		let key = (param_id, allowed_tick);
		if miss_index_map.contains_key(&key) { continue; }
		let diffs_len = if !stale_used.contains(&param_id)
			&& entry.diffing.is_none()
			&& entry.stored.is_some()
			&& let Some(dirties) = entry.dirties.as_ref()
		{
			let blocked = dirties.iter().find(|(_, diff)| diff.is_none()).map(|&(tick, _)| tick);
			let (applicable, rest) = dirties.split_at(dirties.partition_point(|&(tick, _)| blocked.is_none_or(|blocked| tick < blocked)));
			let rest_state = rest.first().map_or(DirtyState::UpToDate, |&(tick, _)| DirtyState::Dirty { tick });
			if !applicable.is_empty() && rest_state.satisfies(allowed_tick) {
				stale_used.insert(param_id);
				applicable.len()
			} else {
				0
			}
		} else {
			0
		};
		let miss_idx = cost_args.len();
		miss_index_map.insert(key, miss_idx);
		cost_args.push(CostArgs {
			param_id,
			params: storage.params.get(param_id).expect("param_id must be allocated"),
			allowed_tick,
		});
		miss_diffs_lens.push(diffs_len);
		if diffs_len > 0 {
			diff_miss_indices.push(miss_idx);
		}
	}

	let count = cost_args.len();
	if count == 0 { return; }

	let mut fulfiller_set = storage_params.get::<StorageRequesterSystemParams<DT>>();
	let mut best: SmallVec<[Option<(f32, Entity, bool)>; 8]> = smallvec::smallvec![None; count];
	{
		let (fulfillers, mut fulfiller_params) = fulfiller_set.p0();
		for (entity, fulfiller) in fulfillers.iter() {
			let costs = fulfiller.cost(&mut fulfiller_params, &cost_args);
			for (best, cost) in best.iter_mut().zip(costs) {
				if let Some(cost) = cost && best.is_none_or(|(best_cost, ..)| cost < best_cost) {
					*best = Some((cost, entity, false));
				}
			}
		}
	}

	let mut diff_diffs: SmallVec<[SmallVec<[DT::Diff; 1]>; 8]> = SmallVec::new();
	let mut diff_winners: SmallVec<[(Entity, usize, usize); 8]> = SmallVec::new();
	if !diff_miss_indices.is_empty() {
		let (diff_fulfillers, mut diff_fulfiller_params) = fulfiller_set.p1();
		if diff_fulfillers.iter().next().is_some() {
			diff_diffs.reserve(diff_miss_indices.len());
			for &miss_idx in &diff_miss_indices {
				let param_id = cost_args[miss_idx].param_id;
				let diffs_len = miss_diffs_lens[miss_idx];
				let dirties = storage.entries.get(param_id).expect("The diffs came from here").dirties.as_ref().expect("The diffs came from here");
				diff_diffs.push(dirties[..diffs_len].iter().map(|(_, diff)| diff.clone().expect("before first dirty without a diff")).collect());
			}
			let diff_cost_args: SmallVec<[diff_api::CostArgs<'_, DT>; 8]> = diff_miss_indices.iter()
				.zip(&diff_diffs)
				.map(|(&miss_idx, diffs)| diff_api::CostArgs {
					param_id: cost_args[miss_idx].param_id,
					params: cost_args[miss_idx].params,
					allowed_tick: cost_args[miss_idx].allowed_tick,
					diffs,
				})
				.collect();
			for (entity, diff_fulfiller) in diff_fulfillers.iter() {
				let costs = diff_fulfiller.cost(&mut diff_fulfiller_params, &diff_cost_args);
				for (&miss_idx, cost) in diff_miss_indices.iter().zip(costs) {
					if let Some(cost) = cost && best[miss_idx].is_none_or(|(best_cost, ..)| cost < best_cost) {
						best[miss_idx] = Some((cost, entity, true));
					}
				}
			}
			for (pos, &miss_idx) in diff_miss_indices.iter().enumerate() {
				if let Some((_, entity, true)) = best[miss_idx] {
					diff_winners.push((entity, miss_idx, pos));
				}
			}
		}
	}

	let mut reg_winners: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
	for (miss_idx, winner) in best.into_iter().enumerate() {
		match winner {
			Some((_, _, true)) => {}
			Some((_, entity, false)) => reg_winners.push((entity, miss_idx)),
			None => panic!("No fulfiller of {} can fulfill the request", std::any::type_name::<DT>()),
		}
	}

	if !diff_winners.is_empty() {
		diff_winners.sort_by_key(|(entity, ..)| *entity);
		let (mut diff_fulfillers, mut diff_fulfiller_params) = fulfiller_set.p1();
		let mut diff_requests: SmallVec<[Option<diff_api::RequestArgs<DT>>; 4]> = SmallVec::new();
		for chunk in diff_winners.chunk_by(|a, b| a.0 == b.0) {
			let entity = chunk[0].0;
			diff_requests.clear();
			for &(_, idx, pos) in chunk {
				let arg = &cost_args[idx];
				let data = storage.entries.get(arg.param_id).expect("stored entry must have entry").data.clone().expect("stored entry must have data");
				diff_requests.push(Some(diff_api::RequestArgs {
					param_id: arg.param_id,
					params: arg.params.clone(),
					allowed_tick: arg.allowed_tick,
					data,
					diffs: std::mem::take(&mut diff_diffs[pos]),
				}));
			}
			let applied = diff_fulfillers.get_mut(entity).expect("It was just found").1
				.request(&mut diff_fulfiller_params, &mut diff_requests);
			for (&(_, miss_idx, _), applied_data) in chunk.iter().zip(applied) {
				let param_id = cost_args[miss_idx].param_id;
				let allowed_tick = cost_args[miss_idx].allowed_tick;
				let diffs_len = miss_diffs_lens[miss_idx];
				let entry = storage.entries.get_mut(param_id).expect("The diffs came from here");
				let dirties = entry.dirties.as_mut().expect("The diffs came from here");
				if let Some(data) = applied_data {
					entry.applied_through = dirties.drain(..diffs_len).last().map(|(tick, _)| tick);
					let dirty_state = dirties.first().map_or(DirtyState::UpToDate, |&(tick, _)| DirtyState::Dirty { tick });
					entry.stored = Some(dirty_state);
					storage.applied.push(param_id);
					entry.data = Some(data);
				} else {
					let handed = dirties.drain(..diffs_len).collect();
					entry.diffing = Some((entity, Some(allowed_tick), handed));
				}
			}
		}
	}

	if !reg_winners.is_empty() {
		reg_winners.sort_by_key(|(entity, _)| *entity);
		let (mut fulfillers, mut fulfiller_params) = fulfiller_set.p0();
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
			for &(_, miss_idx) in chunk {
				let param_id = cost_args[miss_idx].param_id;
				let allowed_tick = cost_args[miss_idx].allowed_tick;
				let entry = storage.entries.get_mut(param_id).expect("param_id must be allocated");
				if let Some((passed_on, _)) = entry.fulfillers.get_mut(&entity) {
					if let Err(pos) = passed_on.binary_search(&allowed_tick) {
						passed_on.insert(pos, allowed_tick);
					}
				} else {
					entry.fulfillers.insert(entity, (smallvec::smallvec![allowed_tick], None));
				}
			}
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
	if completed.is_empty() { return; }
	let mut gains: Vec<(Entity, Option<GainOwnershipArgs<DT>>)> = Vec::with_capacity(completed.len());
	let mut waiting: Vec<(Entity, Option<RequestArgs<DT>>)> = Vec::new();
	let mut maybe_unused: SmallVec<[ParamId; 8]> = SmallVec::new();
	for (param_id, item) in completed {
		let params = storage.params.get(param_id).cloned().expect("ParamId must be allocated during transfer");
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
	gains.sort_by_key(|(to, _)| *to);
	let mut batch: SmallVec<[Option<GainOwnershipArgs<DT>>; 8]> = SmallVec::new();
	for chunk in gains.chunk_by_mut(|a, b| a.0 == b.0) {
		let to = chunk[0].0;
		let Ok((_, mut to_node)) = fulfillers.get_mut(to) else { continue; };
		batch.clear();
		batch.extend(chunk.iter_mut().map(|(_, arg)| arg.take()));
		to_node.gain_ownership(&mut ownership_params, &mut batch);
	}
	if !waiting.is_empty() {
		waiting.sort_by_key(|(to, _)| *to);
		let mut send_reqs: Vec<Option<RequestArgs<DT>>> = Vec::new();
		for chunk in waiting.chunk_by_mut(|a, b| a.0 == b.0) {
			let to = chunk[0].0;
			let Ok((_, mut to_node)) = fulfillers.get_mut(to) else { continue; };
			let cost_reqs: SmallVec<[CostArgs<'_, DT>; 8]> = chunk.iter()
				.map(|(_, req)| {
					let req = req.as_ref().expect("Waiting entry populated");
					CostArgs { param_id: req.param_id, params: &req.params, allowed_tick: req.allowed_tick }
				})
				.collect();
			let costs = to_node.cost(&mut fulfiller_params, &cost_reqs);
			drop(cost_reqs);
			send_reqs.clear();
			for ((_, req_opt), cost) in chunk.iter_mut().zip(costs) {
				let req = req_opt.take().expect("Waiting entry populated");
				if cost.is_some() {
					let entry = storage.entries.get_mut(req.param_id).expect("param_id must be allocated");
					if let Some((passed_on, _)) = entry.fulfillers.get_mut(&to) {
						if let Err(pos) = passed_on.binary_search(&req.allowed_tick) {
							passed_on.insert(pos, req.allowed_tick);
						}
					} else {
						entry.fulfillers.insert(to, (smallvec::smallvec![req.allowed_tick], None));
					}
					send_reqs.push(Some(req));
				} else {
					debug_assert!(false, "new owner must accept requests after gain_ownership");
				}
			}
			if !send_reqs.is_empty() {
				to_node.request(&mut fulfiller_params, &mut send_reqs);
			}
		}
	}
	for param_id in maybe_unused {
		if !storage.entries.get(param_id).is_some_and(|e| !e.requesters.is_empty())
			&& !storage.transfers.contains(param_id)
			&& !storage.completed_transfers.contains(param_id)
		{
			storage.params.remove(param_id);
			storage.entries.remove(param_id);
		}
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
