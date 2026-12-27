use bevy::prelude::*;
use bevy_trait_query::One;
use bile_data::{
	DirtyState, ParamId, cancel_range::{for_each_unheld_range, in_cancel_range}, dyn_system_params::DynParam, setup::DirtiedTick, simple::api::{
		CancelArgs, CostArgs, DynFulfillerParams, DynStorageRequesterParams, FulfillerAPI, RequestArgs, StorageRequestArgs, StorageRequesterAPI,
		StorageRequesterParams,
	},
};
use small_map::FxSmallSet;
use smallvec::SmallVec;

use crate::{SceneNodeData, SceneNodeEntry};
use super::{Entry, NodeQuery, SceneStorage};

pub(super) struct RequesterSystemParams;

impl DynParam<StorageRequesterParams<SceneNodeData>> for RequesterSystemParams {
	type Param = (
		Query<'static, 'static, (Entity, One<&'static mut dyn FulfillerAPI<SceneNodeData>>)>,
		DynFulfillerParams<'static, 'static, SceneNodeData>,
		NodeQuery<'static, 'static>,
	);
}

impl Entry {
	/// The requester waits until data that is at least this fresh is passed.
	fn wait(&mut self, requester: Entity, allowed_tick: DirtyState) {
		if let Some((waiting, _)) = self.requesters.get_mut(&requester) {
			if let Err(pos) = waiting.binary_search(&allowed_tick) { waiting.insert(pos, allowed_tick); }
		} else {
			self.requesters.insert(requester, (smallvec::smallvec![allowed_tick], None));
		}
	}

	/// The requester gets the stored data right away.
	fn answer(&mut self, requester: Entity, allowed_tick: DirtyState, dirty_state: DirtyState) {
		if let Some((waiting, usage)) = self.requesters.get_mut(&requester) {
			let count = waiting.partition_point(|&w| w <= dirty_state);
			let mut wanted = allowed_tick;
			if count > 0 {
				wanted = wanted.max(waiting[count - 1]);
				waiting.drain(..count);
			}
			*usage = Some(usage.map_or(wanted, |u| u.max(wanted)));
		} else {
			self.requesters.insert(requester, (SmallVec::new(), Some(allowed_tick)));
		}
	}

	fn pass_on(&mut self, fulfiller: Entity, allowed_tick: DirtyState) {
		if let Some(passed_on) = self.fulfillers.get_mut(&fulfiller) {
			if let Err(pos) = passed_on.binary_search(&allowed_tick) { passed_on.insert(pos, allowed_tick); }
		} else {
			self.fulfillers.insert(fulfiller, smallvec::smallvec![allowed_tick]);
		}
	}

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

	pub(super) fn is_in_flight(&self, allowed_tick: DirtyState) -> bool {
		self.fulfillers.iter().any(|(_, passed_on)| passed_on.contains(&allowed_tick))
	}
}

impl SceneStorage {
	/// Requests from the best fulfillers, and returns the indices of the requests that none can fulfill. If a fulfiller
	/// `failed` then that one is not asked, and neither are the requesters that are [waiting for](Entry::waiting_for) the data.
	pub(super) fn pass_on(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<SceneNodeData>,
		cost_args: &[CostArgs<'_, SceneNodeData>],
		failed: Option<Entity>,
	) -> SmallVec<[usize; 1]> {
		let (mut fulfillers, mut fulfiller_params, _) = storage_params.get::<RequesterSystemParams>();
		let mut best: SmallVec<[Option<(f32, Entity)>; 8]> = smallvec::smallvec![None; cost_args.len()];
		let waiting: SmallVec<[SmallVec<[Entity; 2]>; 8]> = cost_args.iter()
			.map(|args| if failed.is_some() { self.entries[args.param_id].waiting_for(args.allowed_tick) } else { SmallVec::new() })
			.collect();
		for (entity, fulfiller) in fulfillers.iter().filter(|&(entity, _)| failed != Some(entity)) {
			let costs = fulfiller.cost(&mut fulfiller_params, cost_args);
			for ((best, cost), waiting) in best.iter_mut().zip(costs).zip(&waiting) {
				if waiting.contains(&entity) { continue; }
				if let Some(cost) = cost && best.is_none_or(|(best_cost, _)| cost < best_cost) { *best = Some((cost, entity)); }
			}
		}

		let mut unfulfilled: SmallVec<[usize; 1]> = SmallVec::new();
		let mut winners: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
		for (miss_idx, winner) in best.into_iter().enumerate() {
			match winner {
				Some((_, entity)) => winners.push((entity, miss_idx)),
				None => unfulfilled.push(miss_idx),
			}
		}
		winners.sort_by_key(|(entity, _)| *entity);
		for chunk in winners.chunk_by(|a, b| a.0 == b.0) {
			let entity = chunk[0].0;
			let mut requests: Vec<RequestArgs<SceneNodeData>> = Vec::with_capacity(chunk.len());
			for &(_, miss_idx) in chunk {
				let CostArgs { param_id, params: &params, allowed_tick } = cost_args[miss_idx];
				self.entries.get_mut(param_id).expect("param_id must be allocated").pass_on(entity, allowed_tick);
				requests.push(RequestArgs { param_id, params, allowed_tick });
			}
			fulfillers.get_mut(entity).expect("It was just found").1.request(&mut fulfiller_params, &mut requests);
		}
		unfulfilled
	}
}

impl StorageRequesterAPI<SceneNodeData> for SceneStorage {
	fn request(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<SceneNodeData>,
		requester: Entity,
		requests: &[StorageRequestArgs<'_, SceneNodeData>],
	) -> SmallVec<[(ParamId, Option<(Option<SceneNodeEntry>, DirtyState)>); 1]> {
		let (.., nodes) = storage_params.get::<RequesterSystemParams>();
		let mut out: SmallVec<[(ParamId, Option<(Option<SceneNodeEntry>, DirtyState)>); 1]> = SmallVec::with_capacity(requests.len());
		let mut cost_args: SmallVec<[CostArgs<'_, SceneNodeData>; 8]> = SmallVec::new();
		let mut seen_misses: FxSmallSet<8, (ParamId, DirtyState)> = FxSmallSet::default();
		for &StorageRequestArgs { params, allowed_tick } in requests {
			let (param_id, _) = self.params.allocate(params);
			let entry = self.entries.get_or_default(param_id);
			if let Some((_, dirty_state, _)) = entry.stored_data && dirty_state >= allowed_tick {
				out.push((param_id, entry.data(&nodes).map(|data| (data, dirty_state))));
				entry.answer(requester, allowed_tick, dirty_state);
				continue;
			}
			out.push((param_id, None));
			entry.wait(requester, allowed_tick);
			if entry.is_in_flight(allowed_tick) || !seen_misses.insert((param_id, allowed_tick)) { continue; }
			cost_args.push(CostArgs { param_id, params, allowed_tick });
		}
		if !cost_args.is_empty() && let Some(&idx) = self.pass_on(storage_params, &cost_args, None).first() {
			panic!("No source has {:?}", cost_args[idx].params);
		}
		out
	}

	fn cancel(&mut self, storage_params: &mut DynStorageRequesterParams<SceneNodeData>, requester: Entity, cancels: &[CancelArgs]) {
		self.cancel_requests(storage_params, requester, cancels, false);
	}
}

impl SceneStorage {
	/// With `keep_used` only the waiting requests are canceled, and the requester goes on using the data that it has.
	pub(super) fn cancel_requests(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<SceneNodeData>,
		requester: Entity,
		cancels: &[CancelArgs],
		keep_used: bool,
	) {
		let mut cancel_grouped: SmallVec<[(Entity, CancelArgs); 8]> = SmallVec::new();
		for &CancelArgs { param_id, latest, oldest } in cancels {
			let Some(entry) = self.entries.get_mut(param_id) else { continue };
			let Some((waiting, usage)) = entry.requesters.get_mut(&requester) else { continue };
			let prev_len = waiting.len();
			waiting.retain(|w| !in_cancel_range(*w, latest, oldest));
			let waited = waiting.len() != prev_len;
			let used = !keep_used && usage.is_some_and(|usage| in_cancel_range(usage, latest, oldest));
			if used { *usage = None; }
			if !waited && !used { continue; }
			if waiting.is_empty() && usage.is_none() { entry.requesters.remove(&requester); }

			if entry.requesters.is_empty() {
				let fulfillers = std::mem::take(&mut entry.fulfillers);
				cancel_grouped.extend(fulfillers.into_iter().map(|(fulfiller, _)| (fulfiller, CancelArgs { param_id, latest: DirtyState::UpToDate, oldest: None })));
				self.params.remove(param_id);
				self.entries.remove(param_id);
			} else {
				entry.cancel_unwaited(param_id, latest, oldest, &mut cancel_grouped);
			}
		}
		if cancel_grouped.is_empty() { return; }
		cancel_grouped.sort_by_key(|(entity, _)| *entity);
		let (mut fulfillers, mut fulfiller_params, _) = storage_params.get::<RequesterSystemParams>();
		for chunk in cancel_grouped.chunk_by(|a, b| a.0 == b.0) {
			let Ok((_, mut fulfiller)) = fulfillers.get_mut(chunk[0].0) else { continue };
			let args: SmallVec<[CancelArgs; 8]> = chunk.iter().map(|&(_, CancelArgs { param_id, latest, oldest })| CancelArgs { param_id, latest, oldest }).collect();
			fulfiller.cancel(&mut fulfiller_params, &args);
		}
	}
}

impl Entry {
	/// Cancels the requests to the fulfillers in this range that no requester waits for anymore. The source of the stored data
	/// keeps the request for that data, because it has to dirty it.
	fn cancel_unwaited(&mut self, param_id: ParamId, latest: DirtyState, oldest: Option<DirtiedTick>, cancels: &mut SmallVec<[(Entity, CancelArgs); 8]>) {
		let Self { requesters, fulfillers, stored_data, .. } = self;
		let source = stored_data.as_ref().map(|&(_, dirty_state, source)| (dirty_state, source));
		let unwaited = |dirty_state: &DirtyState| {
			in_cancel_range(*dirty_state, latest, oldest) && !requesters.iter().any(|(_, (waiting, _))| waiting.contains(dirty_state))
		};
		if !fulfillers.iter().any(|(_, passed_on)| passed_on.iter().any(unwaited)) { return; }
		fulfillers.retain(|&fulfiller, passed_on| {
			let cancelled: SmallVec<[DirtyState; 8]> = passed_on.iter().copied().filter(unwaited).collect();
			let held = passed_on.iter().copied().filter(|dirty_state| !cancelled.contains(dirty_state))
				.chain(source.filter(|&(_, source)| source == fulfiller).map(|(dirty_state, _)| dirty_state));
			let mut ranges: SmallVec<[(DirtyState, Option<DirtiedTick>); 8]> = SmallVec::new();
			for_each_unheld_range(held, latest, oldest, |latest, oldest| {
				if cancelled.iter().any(|&dirty_state| in_cancel_range(dirty_state, latest, oldest)) { ranges.push((latest, oldest)); }
			});
			passed_on.retain(|dirty_state| !ranges.iter().any(|&(latest, oldest)| in_cancel_range(*dirty_state, latest, oldest)));
			cancels.extend(ranges.into_iter().map(|(latest, oldest)| (fulfiller, CancelArgs { param_id, latest, oldest })));
			!passed_on.is_empty() || source.is_some_and(|(_, source)| source == fulfiller)
		});
	}
}
