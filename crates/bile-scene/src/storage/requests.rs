use bevy::prelude::*;
use bevy_trait_query::One;
use bile_data::{
	DirtyState, ParamId,
	cancel_range::{for_each_unheld_range, in_cancel_range},
	dyn_system_params::DynParam,
	simple::{
		api::{
			CancelArgs, CostArgs, DynFulfillerParams, DynStorageRequesterParams, FulfillerAPI, RequestArgs, StorageRequestArgs, StorageRequesterAPI,
			StorageRequesterParams,
		},
		diff as diff_api,
	},
};
use small_map::FxSmallSet;
use smallvec::SmallVec;

use crate::{SceneNodeData, SceneNodeEntry};
use super::{Entry, NodeQuery, SceneStorage};

pub(super) struct RequesterSystemParams;

impl DynParam<StorageRequesterParams<SceneNodeData>> for RequesterSystemParams {
	type Param = (
		ParamSet<'static, 'static, (
			(Query<'static, 'static, (Entity, One<&'static mut dyn FulfillerAPI<SceneNodeData>>)>, DynFulfillerParams<'static, 'static, SceneNodeData>),
			(
				Query<'static, 'static, (Entity, One<&'static mut dyn diff_api::FulfillerAPI<SceneNodeData>>)>,
				diff_api::DynFulfillerParams<'static, 'static, SceneNodeData>,
			),
		)>,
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

	pub(super) fn pass_on(&mut self, fulfiller: Entity, allowed_tick: DirtyState) {
		if let Some(passed_on) = self.fulfillers.get_mut(&fulfiller) {
			if let Err(pos) = passed_on.binary_search(&allowed_tick) { passed_on.insert(pos, allowed_tick); }
		} else {
			self.fulfillers.insert(fulfiller, smallvec::smallvec![allowed_tick]);
		}
	}

	pub(super) fn is_in_flight(&self, allowed_tick: DirtyState) -> bool {
		self.fulfillers.iter().any(|(_, passed_on)| passed_on.contains(&allowed_tick))
	}
}

impl StorageRequesterAPI<SceneNodeData> for SceneStorage {
	fn request(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<SceneNodeData>,
		requester: Entity,
		requests: &[StorageRequestArgs<'_, SceneNodeData>],
	) -> SmallVec<[(ParamId, Option<(Option<SceneNodeEntry>, DirtyState)>); 1]> {
		let (mut fulfiller_set, nodes) = storage_params.get::<RequesterSystemParams>();
		let mut out: SmallVec<[(ParamId, Option<(Option<SceneNodeEntry>, DirtyState)>); 1]> = SmallVec::with_capacity(requests.len());
		let mut transfer_probe_indices: SmallVec<[usize; 4]> = SmallVec::new();
		let mut transfer_probe_reqs: SmallVec<[CostArgs<'_, SceneNodeData>; 4]> = SmallVec::new();
		for (idx, request) in requests.iter().enumerate() {
			let (param_id, _) = self.params.allocate(request.params);
			let entry = self.entries.get_or_default(param_id);
			let is_answered = entry.stored_data.as_ref().is_some_and(|&(_, dirty_state, _)| dirty_state >= request.allowed_tick);
			out.push((param_id, None));
			if (self.transfers.contains(param_id) || self.completed_transfers.contains(param_id)) && !is_answered {
				transfer_probe_indices.push(idx);
				transfer_probe_reqs.push(CostArgs { param_id, params: request.params, allowed_tick: request.allowed_tick });
			}
		}

		// Nothing owns the node until the new source gains it
		let mut blocked_during_transfer: SmallVec<[bool; 8]> = smallvec::smallvec![false; requests.len()];
		if !transfer_probe_reqs.is_empty() {
			let mut has_fulfillers: SmallVec<[bool; 8]> = smallvec::smallvec![false; transfer_probe_reqs.len()];
			let (fulfillers, mut fulfiller_params) = fulfiller_set.p0();
			for (_, fulfiller) in fulfillers.iter() {
				let costs = fulfiller.cost(&mut fulfiller_params, &transfer_probe_reqs);
				for (has, cost) in has_fulfillers.iter_mut().zip(costs) { *has |= cost.is_some(); }
			}
			for (idx, has_fulfiller) in transfer_probe_indices.into_iter().zip(has_fulfillers) {
				blocked_during_transfer[idx] = !has_fulfiller;
			}
		}

		let mut cost_args: SmallVec<[CostArgs<'_, SceneNodeData>; 8]> = SmallVec::new();
		let mut seen_misses: FxSmallSet<8, (ParamId, DirtyState)> = FxSmallSet::default();
		for (idx, &StorageRequestArgs { params, allowed_tick }) in requests.iter().enumerate() {
			let param_id = out[idx].0;
			let entry = self.entries.get_mut(param_id).expect("param_id must be allocated");
			if let Some((_, dirty_state, _)) = entry.stored_data && dirty_state >= allowed_tick {
				out[idx].1 = entry.data(&nodes).map(|data| (data, dirty_state));
				entry.answer(requester, allowed_tick, dirty_state);
				continue;
			}
			entry.wait(requester, allowed_tick);
			if blocked_during_transfer[idx] {
				let waiting = match self.transfers.get_mut(param_id) {
					Some(transfer) => &mut transfer.waiting,
					None => &mut self.completed_transfers.get_mut(param_id).expect("It is transferred").waiting,
				};
				if !waiting.contains(&allowed_tick) { waiting.push(allowed_tick); }
				continue;
			}
			if entry.is_in_flight(allowed_tick) || !seen_misses.insert((param_id, allowed_tick)) { continue; }
			cost_args.push(CostArgs { param_id, params, allowed_tick });
		}
		if cost_args.is_empty() { return out; }

		let mut best: SmallVec<[Option<(f32, Entity, bool)>; 8]> = smallvec::smallvec![None; cost_args.len()];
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
		{
			let (mut diff_fulfillers, mut diff_fulfiller_params) = fulfiller_set.p1();
			let entries = &self.entries;
			self.diffs.dispatch(
				&cost_args,
				&mut best,
				|param_id| entries.get(param_id).is_some_and(|entry| entry.stored_data.is_some()),
				|param_id| entries.get(param_id).and_then(|entry| entry.data(&nodes)).expect("diff winner has data"),
				&mut diff_fulfillers,
				&mut diff_fulfiller_params,
			);
		}

		let mut winners: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
		for (miss_idx, winner) in best.into_iter().enumerate() {
			match winner {
				Some((_, _, true)) => {}
				Some((_, entity, false)) => winners.push((entity, miss_idx)),
				None => panic!("No source has {:?}", cost_args[miss_idx].params),
			}
		}
		winners.sort_by_key(|(entity, _)| *entity);
		let (mut fulfillers, mut fulfiller_params) = fulfiller_set.p0();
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
		out
	}

	fn cancel(&mut self, storage_params: &mut DynStorageRequesterParams<SceneNodeData>, requester: Entity, cancels: &[CancelArgs]) {
		let mut cancel_grouped: SmallVec<[(Entity, CancelArgs); 8]> = SmallVec::new();
		for &CancelArgs { param_id, latest, oldest } in cancels {
			let Some(entry) = self.entries.get_mut(param_id) else { continue };
			let Some((waiting, usage)) = entry.requesters.get_mut(&requester) else { continue };
			let prev_len = waiting.len();
			waiting.retain(|w| !in_cancel_range(*w, latest, oldest));
			let waited = waiting.len() != prev_len;
			let used = usage.is_some_and(|usage| in_cancel_range(usage, latest, oldest));
			if used { *usage = None; }
			if !waited && !used { continue; }
			if waiting.is_empty() && usage.is_none() { entry.requesters.remove(&requester); }

			if entry.requesters.is_empty() {
				let source = entry.stored_data.take().map(|(_, _, source)| source);
				// What it still has to pass is for the transfer then
				let source = source.filter(|&source| self.transfers.get(param_id).is_none_or(|transfer| transfer.from != source));
				let mut fulfillers: SmallVec<[Entity; 4]> = std::mem::take(&mut entry.fulfillers).into_iter().map(|(fulfiller, _)| fulfiller).collect();
				if let Some(source) = source && !fulfillers.contains(&source) { fulfillers.push(source); }
				cancel_grouped.extend(fulfillers.into_iter().map(|fulfiller| (fulfiller, CancelArgs { param_id, latest: DirtyState::UpToDate, oldest: None })));
				self.diffs.clear_param(param_id);
				self.remove_unused(param_id);
			} else {
				entry.cancel_unwaited(param_id, latest, oldest, &mut cancel_grouped);
				// What the others wait for can be on its way as a diff
				let is_waited_for = entry.requesters.iter().any(|(_, (waiting, _))| waiting.iter().any(|&tick| in_cancel_range(tick, latest, oldest)));
				if !is_waited_for { self.diffs.cancel(param_id, latest, oldest); }
			}

			let entry = self.entries.get(param_id);
			let is_waited_for = |tick: &DirtyState| entry.is_some_and(|entry| entry.requesters.iter().any(|(_, (waiting, _))| waiting.contains(tick)));
			if let Some(transfer) = self.transfers.get_mut(param_id) { transfer.waiting.retain(|tick| is_waited_for(tick)); }
			if let Some(completed) = self.completed_transfers.get_mut(param_id) { completed.waiting.retain(|tick| is_waited_for(tick)); }
		}
		if cancel_grouped.is_empty() { return; }
		cancel_grouped.sort_by_key(|(entity, _)| *entity);
		let (mut fulfiller_set, _) = storage_params.get::<RequesterSystemParams>();
		let (mut fulfillers, mut fulfiller_params) = fulfiller_set.p0();
		for chunk in cancel_grouped.chunk_by(|a, b| a.0 == b.0) {
			let Ok((_, mut fulfiller)) = fulfillers.get_mut(chunk[0].0) else { continue };
			let args: SmallVec<[CancelArgs; 8]> = chunk.iter().map(|&(_, CancelArgs { param_id, latest, oldest })| CancelArgs { param_id, latest, oldest }).collect();
			fulfiller.cancel(&mut fulfiller_params, &args);
		}
	}
}

impl Entry {
	/// Cancels what no other requester waits for anymore.
	fn cancel_unwaited(&mut self, param_id: ParamId, latest: DirtyState, oldest: Option<u64>, cancels: &mut SmallVec<[(Entity, CancelArgs); 8]>) {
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
			let mut ranges: SmallVec<[(DirtyState, Option<u64>); 8]> = SmallVec::new();
			for_each_unheld_range(held, latest, oldest, |latest, oldest| {
				if cancelled.iter().any(|&dirty_state| in_cancel_range(dirty_state, latest, oldest)) { ranges.push((latest, oldest)); }
			});
			passed_on.retain(|dirty_state| !ranges.iter().any(|&(latest, oldest)| in_cancel_range(*dirty_state, latest, oldest)));
			cancels.extend(ranges.into_iter().map(|(latest, oldest)| (fulfiller, CancelArgs { param_id, latest, oldest })));
			!passed_on.is_empty() || source.is_some_and(|(_, source)| source == fulfiller)
		});
	}
}

impl SceneStorage {
	/// Forgets the node, if nothing requests or transfers it.
	pub(super) fn remove_unused(&mut self, param_id: ParamId) {
		if self.entries.get(param_id).is_some_and(|entry| !entry.requesters.is_empty())
			|| self.transfers.contains(param_id)
			|| self.completed_transfers.contains(param_id)
		{
			return;
		}
		self.params.remove(param_id);
		self.entries.remove(param_id);
	}
}
