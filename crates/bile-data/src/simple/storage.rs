use std::marker::PhantomData;

use small_map::{FxSmallMap, FxSmallSet};
use smallvec::SmallVec;
use tracy_client::span;

use bevy::prelude::*;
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

struct Entry<DT: DataType> {
	stored: Option<DirtyState>,
	data: Option<DT::Data>,
	requesters: FxSmallMap<2, Entity, (SmallVec<[DirtyState; 2]>, Option<DirtyState>)>, // Requester -> waiting (sorted), used
	fulfillers: FxSmallMap<2, Entity, (SmallVec<[DirtyState; 2]>, Option<DirtyState>)>, // Fulfiller -> passed_on (sorted), used
	diffing: Option<(Entity, Option<DirtyState>)>, // Diff fulfiller, wanted (None if superseded)
	diffs: Vec<(u64, DT::Diff)>, // Unapplied diffs by tick, in arrival order
	breaks: Vec<(usize, u64)>, // Diff-less dirties as (index in diffs, tick)
	source: Option<Entity>, // Fulfiller the stored data came from
}

impl<DT: DataType> Default for Entry<DT> {
	fn default() -> Self {
		Self {
			stored: None,
			data: None,
			requesters: FxSmallMap::default(),
			fulfillers: FxSmallMap::default(),
			diffing: None,
			diffs: Vec::new(),
			breaks: Vec::new(),
			source: None,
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

#[derive(Resource)]
pub struct Storage<DT: DataType> {
	params: ParamIdAllocator<DT::Params>,
	entries: IdMap<ParamId, Entry<DT>>,
	applied: Vec<ParamId>,
	fell_short: Vec<(ParamId, DirtyState)>,
}

impl<DT: DataType> Default for Storage<DT> {
	fn default() -> Self {
		Self {
			params: ParamIdAllocator::default(),
			entries: IdMap::default(),
			applied: Vec::new(),
			fell_short: Vec::new(),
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
		let _zone = span!("simple::StorageRequesterAPI::request");
		let mut out: SmallVec<[(ParamId, Option<(DT::Data, DirtyState)>); 1]> = SmallVec::with_capacity(requests.len());
		let mut param_ids: SmallVec<[ParamId; 4]> = SmallVec::with_capacity(requests.len());

		let mut cost_args: SmallVec<[CostArgs<'_, DT>; 8]> = SmallVec::new();
		let mut miss_diffs_lens: SmallVec<[usize; 4]> = SmallVec::new();
		let mut miss_targets: SmallVec<[SmallVec<[usize; 2]>; 4]> = SmallVec::new();
		let mut diff_miss_indices: SmallVec<[usize; 4]> = SmallVec::new();
		let mut miss_index_map: FxSmallMap<8, (ParamId, DirtyState), usize> = FxSmallMap::default();
		let mut stale_used: FxSmallSet<8, ParamId> = FxSmallSet::default();

		for (idx, request) in requests.iter().enumerate() {
			let (param_id, inserted) = self.params.allocate(request.params);
			if inserted {
				self.entries.insert(param_id, Entry::default());
			}
			param_ids.push(param_id);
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
				} else {
					entry.requesters.insert(requester, (SmallVec::new(), Some(request.allowed_tick)));
				}
				out.push((param_id, Some((data, dirty_state))));
				continue;
			}
			if let Some((waiting, _)) = entry.requesters.get_mut(&requester) {
				if let Err(pos) = waiting.binary_search(&request.allowed_tick) {
					waiting.insert(pos, request.allowed_tick);
				}
			} else {
				entry.requesters.insert(requester, (smallvec::smallvec![request.allowed_tick], None));
			}
			out.push((param_id, None));
			let in_flight = entry.fulfillers.iter().any(|(_, (passed_on, _))| passed_on.contains(&request.allowed_tick))
				|| entry.diffing.as_ref().is_some_and(|&(_, wanted)| wanted == Some(request.allowed_tick));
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
			{
				let applicable_len = entry.breaks.first().map_or(entry.diffs.len(), |&(idx, _)| idx);
				let rest_state = entry.breaks.first().map_or(DirtyState::UpToDate, |&(_, tick)| DirtyState::Dirty { tick });
				if applicable_len > 0 && rest_state.satisfies(request.allowed_tick) {
					stale_used.insert(param_id);
					applicable_len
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
						let diffs = &self.entries.get(param_id).expect("The diffs came from here").diffs;
						diff_diffs.push(diffs[..diffs_len].iter().map(|(_, diff)| diff.clone()).collect());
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
						let entry = self.entries.get(arg.param_id).expect("stored entry must have entry");
						let data = entry.data.clone().expect("stored entry must have data");
						let last_applied_tick = entry.diffs[miss_diffs_lens[idx] - 1].0;
						diff_requests.push(Some(diff_api::RequestArgs {
							param_id: arg.param_id,
							params: arg.params.clone(),
							allowed_tick: arg.allowed_tick,
							data,
							diffs: std::mem::take(&mut diff_diffs[pos]),
							last_applied_tick,
						}));
					}
					let applied = diff_fulfillers.get_mut(entity).expect("It was just found").1
						.request(&mut diff_fulfiller_params, &mut diff_requests);
					for (&(_, miss_idx, _), applied_data) in chunk.iter().zip(applied) {
						let param_id = cost_args[miss_idx].param_id;
						let allowed_tick = cost_args[miss_idx].allowed_tick;
						let diffs_len = miss_diffs_lens[miss_idx];
						let entry = self.entries.get_mut(param_id).expect("The diffs came from here");
						if let Some(data) = applied_data {
							entry.diffs.drain(..diffs_len);
							for (idx, _) in entry.breaks.iter_mut() { *idx -= diffs_len; }
							let dirty_state = match (entry.breaks.first(), entry.diffs.first()) {
								(Some(&(0, tick)), _) | (_, Some(&(tick, _))) => DirtyState::Dirty { tick },
								_ => DirtyState::UpToDate,
							};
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
							entry.diffing = Some((entity, Some(allowed_tick)));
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
				if out[idx].1.is_some() { continue; }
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
		let _zone = span!("simple::StorageRequesterAPI::cancel");
		let mut cancel_grouped: SmallVec<[(Entity, ParamId, DirtyState, Option<u64>); 8]> = SmallVec::new();
		let mut cancelled: SmallVec<[DirtyState; 8]> = SmallVec::new();
		let mut cancel_ranges: SmallVec<[(DirtyState, Option<u64>); 8]> = SmallVec::new();
		for &CancelArgs { param_id, latest, oldest } in cancels {
			let Some(entry) = self.entries.get_mut(param_id) else { continue; };
			let Some((waiting, usage)) = entry.requesters.get_mut(&requester) else { continue; };
			let prev_len = waiting.len();
			waiting.retain(|w| !in_cancel_range(*w, latest, oldest));
			let waited = waiting.len() != prev_len;
			let used = usage.is_some_and(|usage| in_cancel_range(usage, latest, oldest));
			if used { *usage = None; }
			if !waited && !used { continue; }
			if waiting.is_empty() && usage.is_none() { entry.requesters.remove(&requester); }
			if entry.requesters.is_empty() {
				let fulfillers = std::mem::take(&mut entry.fulfillers);
				let diffing = entry.diffing.take();
				cancel_grouped.extend(
					fulfillers.into_iter()
						.map(|(fulfiller, _)| fulfiller)
						.chain(diffing.map(|(diff_fulfiller, ..)| diff_fulfiller))
						.map(|fulfiller| (fulfiller, param_id, DirtyState::UpToDate, None)),
				);
				self.params.remove(param_id);
				self.entries.remove(param_id);
				continue;
			}
			let Entry { requesters, fulfillers, diffing, source, .. } = entry;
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
			if let Some((diff_fulfiller, Some(wanted))) = *diffing && unwaited(&wanted) {
				cancel_grouped.push((diff_fulfiller, param_id, latest, oldest));
				*diffing = None;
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
		let _zone = span!("simple::Storage::pass_data");
		let mut accepted: SmallVec<[usize; 8]> = SmallVec::new();
		let mut deliveries: SmallVec<[(Entity, usize, DirtyState); 8]> = SmallVec::new();
		for (idx, pass_slot) in passes.iter_mut().enumerate() {
			let Some(pass) = pass_slot.as_ref() else { continue; };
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
			if let Some((_, wanted)) = &mut entry.diffing && let Some(wanted) = wanted.take() {
				self.fell_short.push((pass.param_id, wanted));
			}
			match dirty_state {
				DirtyState::UpToDate => { entry.diffs.clear(); entry.breaks.clear(); }
				DirtyState::Dirty { tick } => {
					let drop_count = entry.diffs.partition_point(|&(t, _)| t < tick);
					entry.diffs.drain(..drop_count);
					entry.breaks.retain_mut(|(idx, t)| if *t < tick { false } else { *idx -= drop_count; true });
					let first = match (entry.breaks.first(), entry.diffs.first()) {
						(Some(&(0, t)), _) | (_, Some(&(t, _))) => Some(t),
						_ => None,
					};
					if first.is_none_or(|t| t > tick) {
						if let Some(front) = entry.breaks.first_mut() && front.0 == 0 { front.1 = tick; }
						else { entry.breaks.insert(0, (0, tick)); }
					}
				}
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
		let _zone = span!("simple::Storage::dirty_data");
		let mut deliveries: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
		for (idx, &DirtyDataArgs { param_id, last_clean_tick, diff }) in dirtied.iter().enumerate() {
			let Some(entry) = self.entries.get_mut(param_id) else { continue; };
			if let Some(stored) = &mut entry.stored {
				*stored = (*stored).min(DirtyState::Dirty { tick: last_clean_tick });
				if let Some(diff) = diff {
					entry.diffs.push((last_clean_tick, diff.clone()));
				} else if entry.breaks.last().is_none_or(|&(idx, _)| idx != entry.diffs.len()) {
					entry.breaks.push((entry.diffs.len(), last_clean_tick));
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
		let _zone = span!("simple::Storage::pass_diff_data");
		let mut accepted: SmallVec<[usize; 8]> = SmallVec::new();
		let mut deliveries: SmallVec<[(Entity, usize, DirtyState); 8]> = SmallVec::new();
		for (idx, pass_slot) in passes.iter_mut().enumerate() {
			let Some(pass) = pass_slot.as_ref() else { continue; };
			let Some(entry) = self.entries.get_mut(pass.param_id) else {
				*pass_slot = None;
				continue;
			};
			if !entry.diffing.as_ref().is_some_and(|&(diff_fulfiller, _)| diff_fulfiller == fulfiller) {
				*pass_slot = None;
				continue;
			}
			let (_, wanted) = entry.diffing.take().expect("It was just found");
			let Some(wanted) = wanted else {
				*pass_slot = None;
				continue;
			};
			let Ok(applied_idx) = entry.diffs.binary_search_by_key(&pass.last_applied_tick, |&(t, _)| t) else {
				*pass_slot = None;
				continue;
			};
			let drop_count = applied_idx + 1;
			entry.diffs.drain(..drop_count);
			entry.breaks.retain_mut(|(idx, _)| if *idx < drop_count { false } else { *idx -= drop_count; true });
			let dirty_state = match (entry.breaks.first(), entry.diffs.first()) {
				(Some(&(0, tick)), _) | (_, Some(&(tick, _))) => DirtyState::Dirty { tick },
				_ => DirtyState::UpToDate,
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

fn pass_applied<DT: DataType>(
	mut storage: ResMut<Storage<DT>>,
	mut requesters: Query<One<&mut dyn RequesterAPI<DT>>>,
	mut requester_params: DynRequesterParams<DT>,
	mut applied: Local<Vec<ParamId>>,
) {
	let _zone = span!("simple::Storage::pass_applied");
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
	let _zone = span!("simple::Storage::request_again");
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
			|| entry.diffing.as_ref().is_some_and(|&(_, wanted)| wanted == Some(allowed_tick));
		if !waited || in_flight { continue; }
		let key = (param_id, allowed_tick);
		if miss_index_map.contains_key(&key) { continue; }
		let diffs_len = if !stale_used.contains(&param_id)
			&& entry.diffing.is_none()
			&& entry.stored.is_some()
		{
			let applicable_len = entry.breaks.first().map_or(entry.diffs.len(), |&(idx, _)| idx);
			let rest_state = entry.breaks.first().map_or(DirtyState::UpToDate, |&(_, tick)| DirtyState::Dirty { tick });
			if applicable_len > 0 && rest_state.satisfies(allowed_tick) {
				stale_used.insert(param_id);
				applicable_len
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
				let diffs = &storage.entries.get(param_id).expect("The diffs came from here").diffs;
				diff_diffs.push(diffs[..diffs_len].iter().map(|(_, diff)| diff.clone()).collect());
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
				let entry = storage.entries.get(arg.param_id).expect("stored entry must have entry");
				let data = entry.data.clone().expect("stored entry must have data");
				let last_applied_tick = entry.diffs[miss_diffs_lens[idx] - 1].0;
				diff_requests.push(Some(diff_api::RequestArgs {
					param_id: arg.param_id,
					params: arg.params.clone(),
					allowed_tick: arg.allowed_tick,
					data,
					diffs: std::mem::take(&mut diff_diffs[pos]),
					last_applied_tick,
				}));
			}
			let applied = diff_fulfillers.get_mut(entity).expect("It was just found").1
				.request(&mut diff_fulfiller_params, &mut diff_requests);
			for (&(_, miss_idx, _), applied_data) in chunk.iter().zip(applied) {
				let param_id = cost_args[miss_idx].param_id;
				let allowed_tick = cost_args[miss_idx].allowed_tick;
				let diffs_len = miss_diffs_lens[miss_idx];
				let entry = storage.entries.get_mut(param_id).expect("The diffs came from here");
				if let Some(data) = applied_data {
					entry.diffs.drain(..diffs_len);
					for (idx, _) in entry.breaks.iter_mut() { *idx -= diffs_len; }
					let dirty_state = match (entry.breaks.first(), entry.diffs.first()) {
						(Some(&(0, tick)), _) | (_, Some(&(tick, _))) => DirtyState::Dirty { tick },
						_ => DirtyState::UpToDate,
					};
					entry.stored = Some(dirty_state);
					storage.applied.push(param_id);
					entry.data = Some(data);
				} else {
					entry.diffing = Some((entity, Some(allowed_tick)));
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
