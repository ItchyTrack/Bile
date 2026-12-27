use std::marker::PhantomData;

use small_map::{FxSmallMap, FxSmallSet};
use smallvec::SmallVec;
use tracy_client::span;

use bevy::prelude::*;
use bevy_trait_query::{One, RegisterExt};

use crate::dyn_system_params::{DynParam, RegisterDynParam};
use crate::id::IdMap;
use crate::params::ParamIdAllocator;
use crate::setup::DirtiedTick;
use crate::{cancel_range::{for_each_unheld_range, in_cancel_range}, DataType, DirtyState, ParamId};
use super::api::{
	StorageRequestArgs, CancelArgs, DirtyDataArgs, DynFulfillerParams, DynRequesterParams, DynStorageFulfillerParams, DynStorageRequesterParams, FailArgs, FulfillerAPI,
	PassDataArgs, CostArgs, RequestArgs, RequesterAPI, StorageFailParams, StorageFulfillerAPI, StorageFulfillerParams, StoragePassDataArgs, StorageRequesterAPI, StorageRequesterParams
};
use super::diff as diff_api;

struct Entry<DT: DataType> {
	stored_data: Option<(DT::Data, DirtyState, Entity)>, // data, dirty state, source fulfiller
	requesters: FxSmallMap<2, Entity, (SmallVec<[DirtyState; 2]>, Option<DirtyState>)>, // Requester -> waiting (sorted), used
	fulfillers: FxSmallMap<2, Entity, SmallVec<[DirtyState; 2]>>, // Fulfiller -> passed_on (sorted)
}

impl<DT: DataType> Default for Entry<DT> {
	fn default() -> Self {
		Self {
			stored_data: None,
			requesters: FxSmallMap::default(),
			fulfillers: FxSmallMap::default(),
		}
	}
}

impl<DT: DataType> Entry<DT> {
	/// The requesters that wait for this data, directly or because they wait for newer data from a requester that does. When a
	/// fulfiller of this data failed, they must not be asked for it instead, because they would wait for themselves.
	fn waiting_for(&self, allowed_tick: DirtyState) -> SmallVec<[Entity; 2]> {
		let mut found: SmallVec<[Entity; 2]> = SmallVec::new();
		loop {
			let comes_from_found = |w: &DirtyState| *w > allowed_tick && found.iter().any(|fulfiller| self.fulfillers.get(fulfiller).is_some_and(|passed_on| passed_on.contains(w)));
			let is_next = |waiting: &[DirtyState]| waiting.iter().any(|w| *w == allowed_tick || comes_from_found(w));
			let next = self.requesters.iter().find(|(requester, (waiting, _))| !found.contains(requester) && is_next(waiting));
			let Some((&next, _)) = next else { return found };
			found.push(next);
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
	diffs: diff_api::DiffManager<DT>,
}

impl<DT: DataType> Default for Storage<DT> {
	fn default() -> Self {
		Self {
			params: ParamIdAllocator::default(),
			entries: IdMap::default(),
			diffs: diff_api::DiffManager::default(),
		}
	}
}

impl<DT: DataType> Storage<DT> {
	pub fn get(&self, params: &DT::Params) -> Option<(DirtyState, DT::Data)> {
		let param_id = self.params.id(params)?;
		let entry = self.entries.get(param_id)?;
		let (data, dirty_state, _) = entry.stored_data.as_ref()?;
		Some((*dirty_state, data.clone()))
	}

	/// Requests from the best fulfillers, and returns the indices of the requests that none can fulfill. If a fulfiller
	/// `failed` then that one is not asked, and neither are the requesters that are [waiting for](Entry::waiting_for) the data.
	fn pass_on(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		cost_args: &[CostArgs<'_, DT>],
		failed: Option<Entity>,
	) -> SmallVec<[usize; 1]> {
		let mut fulfiller_set = storage_params.get::<StorageRequesterSystemParams<DT>>();
		let mut best: SmallVec<[Option<(f32, Entity, bool)>; 8]> = smallvec::smallvec![None; cost_args.len()];
		let waiting: SmallVec<[SmallVec<[Entity; 2]>; 8]> = cost_args.iter()
			.map(|args| if failed.is_some() { self.entries[args.param_id].waiting_for(args.allowed_tick) } else { SmallVec::new() })
			.collect();
		{
			let (fulfillers, mut fulfiller_params) = fulfiller_set.p0();
			for (entity, fulfiller) in fulfillers.iter() {
				if failed == Some(entity) { continue; }
				let costs = fulfiller.cost(&mut fulfiller_params, cost_args);
				for ((best, cost), waiting) in best.iter_mut().zip(costs).zip(&waiting) {
					if waiting.contains(&entity) { continue; }
					if let Some(cost) = cost && best.is_none_or(|(best_cost, ..)| cost < best_cost) {
						*best = Some((cost, entity, false));
					}
				}
			}
		}

		{
			let (mut diff_fulfillers, mut diff_fulfiller_params) = fulfiller_set.p1();
			let entries = &self.entries;
			self.diffs.dispatch(
				cost_args,
				&mut best,
				|param_id| entries.get(param_id).is_some_and(|e| e.stored_data.is_some()),
				|param_id| entries.get(param_id).expect("diff winner has entry").stored_data.as_ref().expect("diff winner has data").0.clone(),
				&mut diff_fulfillers,
				&mut diff_fulfiller_params,
			);
		}

		let mut unfulfilled: SmallVec<[usize; 1]> = SmallVec::new();
		let mut reg_winners: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
		for (miss_idx, winner) in best.into_iter().enumerate() {
			match winner {
				Some((_, _, true)) => {}
				Some((_, entity, false)) => reg_winners.push((entity, miss_idx)),
				None => unfulfilled.push(miss_idx),
			}
		}

		if !reg_winners.is_empty() {
			reg_winners.sort_by_key(|(entity, _)| *entity);
			let (mut fulfillers, mut fulfiller_params) = fulfiller_set.p0();
			let mut reg_requests: Vec<RequestArgs<DT>> = Vec::default();
			for chunk in reg_winners.chunk_by(|a, b| a.0 == b.0) {
				let entity = chunk[0].0;
				reg_requests.clear();
				reg_requests.extend(chunk.iter().map(|&(_, idx)| {
					RequestArgs {
						param_id: cost_args[idx].param_id,
						params: cost_args[idx].params.clone(),
						allowed_tick: cost_args[idx].allowed_tick,
					}
				}));
				fulfillers.get_mut(entity).expect("It was just found").1.request(&mut fulfiller_params, &mut reg_requests);
				for &(_, miss_idx) in chunk {
					let param_id = cost_args[miss_idx].param_id;
					let allowed_tick = cost_args[miss_idx].allowed_tick;
					let entry = self.entries.get_mut(param_id).expect("param_id must be allocated");
					if let Some(passed_on) = entry.fulfillers.get_mut(&entity) {
						if let Err(pos) = passed_on.binary_search(&allowed_tick) {
							passed_on.insert(pos, allowed_tick);
						}
					} else {
						entry.fulfillers.insert(entity, smallvec::smallvec![allowed_tick]);
					}
				}
			}
		}
		unfulfilled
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

		let mut cost_args: SmallVec<[CostArgs<'_, DT>; 8]> = SmallVec::new();
		let mut seen_misses: FxSmallSet<8, (ParamId, DirtyState)> = FxSmallSet::default();

		for request in requests.iter() {
			let (param_id, _) = self.params.allocate(request.params);
			let entry = self.entries.get_or_default(param_id);
			if let Some((data, dirty_state, _)) = &entry.stored_data && *dirty_state >= request.allowed_tick {
				let dirty_state = *dirty_state;
				let data = data.clone();
				if let Some((waiting, usage)) = entry.requesters.get_mut(&requester) {
					let count = waiting.partition_point(|&w| w <= dirty_state);
					let mut wanted = request.allowed_tick;
					if count > 0 {
						wanted = wanted.max(waiting[count - 1]);
						waiting.drain(..count);
					}
					*usage = Some(usage.map_or(wanted, |u| u.max(wanted)));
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
			let in_flight = entry.fulfillers.iter().any(|(_, passed_on)| passed_on.contains(&request.allowed_tick));
			if in_flight {
				continue;
			}
			let key = (param_id, request.allowed_tick);
			if !seen_misses.insert(key) {
				continue;
			}
			cost_args.push(CostArgs {
				param_id,
				params: request.params,
				allowed_tick: request.allowed_tick,
			});
		}

		if !cost_args.is_empty() {
			let unfulfilled = self.pass_on(storage_params, &cost_args, None);
			assert!(unfulfilled.is_empty(), "No fulfiller of {} can fulfill the request", std::any::type_name::<DT>());
		}
		out
	}

	fn cancel(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		requester: Entity,
		cancels: &[CancelArgs],
	) {
		self.cancel_requests(storage_params, requester, cancels, false);
	}
}

impl<DT: DataType> Storage<DT> {
	/// With `keep_used` only the waiting requests are canceled, and the requester goes on using the data that it has.
	fn cancel_requests(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		requester: Entity,
		cancels: &[CancelArgs],
		keep_used: bool,
	) {
		let _zone = span!("simple::StorageRequesterAPI::cancel");
		let mut cancel_grouped: SmallVec<[(Entity, ParamId, DirtyState, Option<DirtiedTick>); 8]> = SmallVec::new();
		let mut cancelled: SmallVec<[DirtyState; 8]> = SmallVec::new();
		let mut cancel_ranges: SmallVec<[(DirtyState, Option<DirtiedTick>); 8]> = SmallVec::new();
		for &CancelArgs { param_id, latest, oldest } in cancels {
			let Some(entry) = self.entries.get_mut(param_id) else { continue; };
			let Some((waiting, usage)) = entry.requesters.get_mut(&requester) else { continue; };
			let prev_len = waiting.len();
			waiting.retain(|w| !in_cancel_range(*w, latest, oldest));
			let waited = waiting.len() != prev_len;
			let used = !keep_used && usage.is_some_and(|usage| in_cancel_range(usage, latest, oldest));
			if used { *usage = None; }
			if !waited && !used { continue; }
			if waiting.is_empty() && usage.is_none() { entry.requesters.remove(&requester); }
			if entry.requesters.is_empty() {
				let fulfillers = std::mem::take(&mut entry.fulfillers);
				cancel_grouped.extend(
					fulfillers.into_iter()
						.map(|(fulfiller, _)| (fulfiller, param_id, DirtyState::UpToDate, None)),
				);
				self.diffs.clear_param(param_id);
				self.params.remove(param_id);
				self.entries.remove(param_id);
				continue;
			}
			let Entry { requesters, fulfillers, stored_data, .. } = entry;
			let source = stored_data.as_ref().map(|&(_, dirty_state, source)| (dirty_state, source));
			let unwaited = |dirty_state: &DirtyState| in_cancel_range(*dirty_state, latest, oldest) && !requesters.iter().any(|(_, (waiting, _))| waiting.contains(dirty_state));
			if fulfillers.iter().any(|(_, passed_on)| passed_on.iter().any(unwaited)) {
				fulfillers.retain(|&fulfiller, passed_on| {
					cancelled.clear();
					cancelled.extend(passed_on.iter().copied().filter(unwaited));
					let held = passed_on.iter().copied().filter(|dirty_state| !cancelled.contains(dirty_state))
						.chain(source.filter(|&(_, s)| s == fulfiller).map(|(d, _)| d));
					cancel_ranges.clear();
					for_each_unheld_range(held, latest, oldest, |l, o| {
						if cancelled.iter().any(|&dirty_state| in_cancel_range(dirty_state, l, o)) {
							cancel_ranges.push((l, o));
						}
					});
					passed_on.retain(|dirty_state| !cancel_ranges.iter().any(|&(l, o)| in_cancel_range(*dirty_state, l, o)));
					cancel_grouped.extend(cancel_ranges.drain(..).map(|(l, o)| (fulfiller, param_id, l, o)));
					!passed_on.is_empty() || source.is_some_and(|(_, s)| s == fulfiller)
				});
			}
			// The result of the diffs is also passed to requesters that wait for older data
			self.diffs.cancel(param_id, |wanted| in_cancel_range(*wanted, latest, oldest) && !requesters.iter().any(|(_, (waiting, _))| waiting.iter().any(|w| w <= wanted)));
		}
		if !cancel_grouped.is_empty() {
			cancel_grouped.sort_by_key(|(entity, ..)| *entity);
			let mut fulfiller_set = storage_params.get::<StorageRequesterSystemParams<DT>>();
			let (mut fulfillers, mut fulfiller_params) = fulfiller_set.p0();
			let mut args: SmallVec<[CancelArgs; 8]> = SmallVec::new();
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
		passes: &mut Vec<StoragePassDataArgs<DT>>,
	) {
		let _zone = span!("simple::Storage::pass_data");
		let mut deliveries: SmallVec<[(Entity, ParamId); 8]> = SmallVec::new();
		for StoragePassDataArgs::<DT> { param_id, dirty_state, data } in passes.drain(..) {
			let Some(entry) = self.entries.get_mut(param_id) else {
				continue;
			};
			let Some(passed_on) = entry.fulfillers.get_mut(&fulfiller) else {
				continue;
			};
			let count = passed_on.partition_point(|&w| w <= dirty_state);
			if count > 0 {
				passed_on.drain(..count);
			}
			let empty = passed_on.is_empty();
			if entry.stored_data.as_ref().is_some_and(|&(_, stored, _)| stored >= dirty_state) {
				if empty && entry.stored_data.as_ref().is_some_and(|&(_, _, source)| source != fulfiller) {
					entry.fulfillers.remove(&fulfiller);
				}
				continue;
			}
			if let Some((_, _, old_source)) = entry.stored_data.replace((data, dirty_state, fulfiller))
				&& old_source != fulfiller
				&& entry.fulfillers.get(&old_source).is_some_and(SmallVec::is_empty)
			{
				entry.fulfillers.remove(&old_source);
			}
			self.diffs.rebase(param_id, dirty_state);
			entry.requesters.retain(|&requester, (waiting, usage)| {
				let count = waiting.partition_point(|&w| w <= dirty_state);
				if count > 0 {
					*usage = Some(usage.map_or(waiting[count - 1], |u| u.max(waiting[count - 1])));
					waiting.drain(..count);
					deliveries.push((requester, param_id));
				}
				true
			});
		}
		if !deliveries.is_empty() {
			let (mut requesters, mut requester_params) = storage_params.get::<StorageFulfillerSystemParams<DT>>();
			deliveries.sort_unstable();
			deliveries.dedup();
			let mut args: SmallVec<[PassDataArgs<'_, DT>; 8]> = SmallVec::new();
			for chunk in deliveries.chunk_by(|a, b| a.0 == b.0) {
				let Ok(mut requester) = requesters.get_mut(chunk[0].0) else { continue; };
				args.clear();
				for &(_, param_id) in chunk {
					let (data, dirty_state, _) = self.entries.get(param_id).expect("accepted entry must exist").stored_data.as_ref().expect("accepted entry must have data");
					args.push(PassDataArgs { param_id, dirty_state: *dirty_state, data });
				}
				requester.pass_data(&mut requester_params, &args);
			}
		}
	}

	fn dirty_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		dirtied: &[DirtyDataArgs<'_, DT>],
	) {
		let _zone = span!("simple::Storage::dirty_data");
		let mut deliveries: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
		for (idx, &DirtyDataArgs { param_id, dirtied_tick, diff }) in dirtied.iter().enumerate() {
			let Some(entry) = self.entries.get_mut(param_id) else { continue; };
			if let Some((_, stored, _)) = &mut entry.stored_data {
				*stored = (*stored).min(DirtyState::Dirty(dirtied_tick));
				self.diffs.record_dirty(param_id, dirtied_tick, diff);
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
						dirtied_tick: dirty.dirtied_tick,
						diff: dirty.diff,
					});
				}
				requester.dirty_data(&mut requester_params, &args);
			}
		}
	}

	fn fail(&mut self, storage_params: &mut StorageFailParams<DT>, fulfiller: Entity, fails: &[FailArgs]) {
		let _zone = span!("simple::Storage::fail");
		let current_tick = storage_params.p2().dirtied_tick();
		let mut dirtied: SmallVec<[DirtyDataArgs<'_, DT>; 8]> = SmallVec::new();
		let mut waited: SmallVec<[(FailArgs, DT::Params, DirtyState); 8]> = SmallVec::new();
		for &args in fails {
			let FailArgs { param_id, oldest } = args;
			let Some(entry) = self.entries.get_mut(param_id) else { continue; };
			let Some(passed_on) = entry.fulfillers.get_mut(&fulfiller) else { continue; };
			passed_on.retain(|dirty_state| !args.fails(*dirty_state));
			if passed_on.is_empty() { entry.fulfillers.remove(&fulfiller); }
			let is_source = entry.stored_data.as_ref().is_some_and(|&(_, _, source)| source == fulfiller);
			let dirtied_tick = is_source.then_some(oldest.unwrap_or(current_tick));
			dirtied.extend(dirtied_tick.map(|dirtied_tick| DirtyDataArgs { param_id, dirtied_tick, diff: None }));

			let params = self.params.get(param_id).expect("param_id must be allocated");
			let mut seen: FxSmallSet<2, DirtyState> = FxSmallSet::default();
			for &allowed_tick in entry.requesters.iter().flat_map(|(_, (waiting, _))| waiting) {
				// The data stays dirty from `dirtied_tick` on, so diffs that are being applied only help if that is fresh enough
				let in_flight = entry.fulfillers.iter().any(|(_, passed_on)| passed_on.contains(&allowed_tick))
					|| self.diffs.is_in_flight(param_id, allowed_tick) && dirtied_tick.is_none_or(|tick| DirtyState::Dirty(tick) >= allowed_tick);
				if args.fails(allowed_tick) && !in_flight && seen.insert(allowed_tick) {
					waited.push((args, params.clone(), allowed_tick));
				}
			}
		}
		if !dirtied.is_empty() { self.dirty_data(&mut storage_params.p1(), &dirtied); }
		if waited.is_empty() { return; }

		// Newest first, because `waiting_for` has to know who was asked for the newer data when the older data is requested
		waited.sort_by_key(|(.., allowed_tick)| std::cmp::Reverse(*allowed_tick));
		let mut unfulfilled: SmallVec<[(FailArgs, DirtyState); 8]> = SmallVec::new();
		for chunk in waited.chunk_by(|a, b| a.2 == b.2) {
			let cost_args: SmallVec<[CostArgs<'_, DT>; 8]> = chunk.iter()
				.map(|(args, params, allowed_tick)| CostArgs { param_id: args.param_id, params, allowed_tick: *allowed_tick })
				.collect();
			let indices = self.pass_on(&mut storage_params.p0(), &cost_args, Some(fulfiller));
			unfulfilled.extend(indices.into_iter().map(|idx| (chunk[idx].0, chunk[idx].2)));
		}
		unfulfilled.sort_by_key(|(args, _)| args.param_id);
		let mut failed: SmallVec<[(Entity, FailArgs); 8]> = SmallVec::new();
		for chunk in unfulfilled.chunk_by(|a, b| a.0 == b.0) {
			let args = chunk[0].0;
			let ticks: SmallVec<[DirtyState; 2]> = chunk.iter().map(|&(_, allowed_tick)| allowed_tick).collect();
			let entry = self.entries.get(args.param_id).expect("It is still waited for");
			failed.extend(entry.requesters.iter().filter_map(|(&requester, (waiting, _))| Some((requester, args.for_requester(waiting, &ticks)?))));
		}
		for &(requester, args) in &failed {
			self.cancel_requests(&mut storage_params.p0(), requester, &[CancelArgs { param_id: args.param_id, latest: DirtyState::UpToDate, oldest: args.oldest }], true);
		}
		failed.sort_by_key(|(requester, _)| *requester);
		let mut fulfiller_params = storage_params.p1();
		let (mut requesters, mut requester_params) = fulfiller_params.get::<StorageFulfillerSystemParams<DT>>();
		for chunk in failed.chunk_by(|a, b| a.0 == b.0) {
			let Ok(mut requester) = requesters.get_mut(chunk[0].0) else { continue };
			let args: SmallVec<[FailArgs; 8]> = chunk.iter().map(|&(_, args)| args).collect();
			requester.fail(&mut requester_params, &args);
		}
	}
}

impl<DT: DataType> diff_api::StorageDiffFulfillerAPI<DT> for Storage<DT> {
	fn pass_diff_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		fulfiller: Entity,
		passes: &mut Vec<diff_api::StorageDiffPassDataArgs<DT>>,
	) {
		let _zone = span!("simple::Storage::pass_diff_data");
		let mut deliveries: SmallVec<[(Entity, ParamId); 8]> = SmallVec::new();
		for diff_api::StorageDiffPassDataArgs::<DT> { param_id, last_applied_tick, data } in passes.drain(..) {
			let Some(entry) = self.entries.get_mut(param_id) else {
				continue;
			};
			let Some((stored_data, stored_dirty_state, _)) = &mut entry.stored_data else {
				continue;
			};
			let Some(dirty_state) = self.diffs.accept_pass(fulfiller, param_id, last_applied_tick, *stored_dirty_state) else {
				continue;
			};
			*stored_data = data;
			*stored_dirty_state = dirty_state;
			entry.requesters.retain(|&requester, (waiting, usage)| {
				let count = waiting.partition_point(|&w| w <= dirty_state);
				if count > 0 {
					*usage = Some(usage.map_or(waiting[count - 1], |u| u.max(waiting[count - 1])));
					waiting.drain(..count);
					deliveries.push((requester, param_id));
				}
				true
			});
		}
		if !deliveries.is_empty() {
			let (mut requesters, mut requester_params) = storage_params.get::<StorageFulfillerSystemParams<DT>>();
			deliveries.sort_unstable();
			deliveries.dedup();
			let mut args: SmallVec<[PassDataArgs<'_, DT>; 8]> = SmallVec::new();
			for chunk in deliveries.chunk_by(|a, b| a.0 == b.0) {
				let Ok(mut requester) = requesters.get_mut(chunk[0].0) else { continue; };
				args.clear();
				for &(_, param_id) in chunk {
					let (data, dirty_state, _) = self.entries.get(param_id).expect("accepted entry must exist").stored_data.as_ref().expect("accepted entry must have data");
					args.push(PassDataArgs { param_id, dirty_state: *dirty_state, data });
				}
				requester.pass_data(&mut requester_params, &args);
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
	}
}
