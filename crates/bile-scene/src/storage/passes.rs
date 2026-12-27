use bevy::prelude::*;
use bevy_trait_query::One;
use bile_data::{
	DirtyState, ParamId,
	cancel_range::CancelRange,
	dyn_system_params::DynParam,
	simple::api::{
		CancelArgs, CostArgs, DirtyDataArgs, DynRequesterParams, DynStorageFulfillerParams, FailArgs, PassDataArgs, RequesterAPI,
		StorageFailParams, StorageFulfillerAPI, StorageFulfillerParams, StoragePassDataArgs,
	},
};
use smallvec::SmallVec;

use crate::{SceneNodeData, SceneNodeId};
use super::{Entry, Location, NodeQuery, SceneStorage};

pub(super) struct FulfillerSystemParams;

impl DynParam<StorageFulfillerParams<SceneNodeData>> for FulfillerSystemParams {
	type Param = (
		Query<'static, 'static, One<&'static mut dyn RequesterAPI<SceneNodeData>>>,
		DynRequesterParams<'static, 'static, SceneNodeData>,
		NodeQuery<'static, 'static>,
	);
}

type Deliveries = SmallVec<[(Entity, ParamId); 8]>;

impl Entry {
	/// Finds the requesters with waiting requests that this data satisfies. They use the data from now on.
	fn deliver(&mut self, param_id: ParamId, dirty_state: DirtyState, deliveries: &mut Deliveries) {
		self.requesters.retain(|&requester, (waiting, usage)| {
			let count = waiting.partition_point(|&w| w <= dirty_state);
			if count > 0 {
				*usage = Some(usage.map_or(waiting[count - 1], |u| u.max(waiting[count - 1])));
				waiting.drain(..count);
				deliveries.push((requester, param_id));
			}
			true
		});
	}
}

impl SceneStorage {
	/// The storage is also a requester, for the loaders. Its own data is not passed here, [`load_nodes`](super::loading::load_nodes)
	/// moves it into the world.
	fn pass_deliveries(&mut self, storage_params: &mut DynStorageFulfillerParams<SceneNodeData>, mut deliveries: Deliveries) {
		self.needs_loading = true;
		self.needs_requests = true;
		if deliveries.is_empty() { return; }
		deliveries.sort_unstable();
		deliveries.dedup();
		let (mut requesters, mut requester_params, _) = storage_params.get::<FulfillerSystemParams>();
		for chunk in deliveries.chunk_by(|a, b| a.0 == b.0) {
			let Ok(mut requester) = requesters.get_mut(chunk[0].0) else { continue };
			let mut args: SmallVec<[PassDataArgs<'_, SceneNodeData>; 8]> = SmallVec::new();
			for &(_, param_id) in chunk {
				let entry = self.entries.get(param_id).expect("accepted entry must exist");
				let Some((Location::Column(data), dirty_state, _)) = &entry.stored_data else { unreachable!("The data was just passed") };
				args.push(PassDataArgs { param_id, dirty_state: *dirty_state, data });
			}
			requester.pass_data(&mut requester_params, &args);
		}
	}
}

impl StorageFulfillerAPI<SceneNodeData> for SceneStorage {
	fn pass_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<SceneNodeData>,
		fulfiller: Entity,
		passes: &mut Vec<StoragePassDataArgs<SceneNodeData>>,
	) {
		let mut deliveries = Deliveries::new();
		for StoragePassDataArgs { param_id, dirty_state, data } in passes.drain(..) {
			let Some(entry) = self.entries.get_mut(param_id) else { continue };
			let Some(passed_on) = entry.fulfillers.get_mut(&fulfiller) else { continue };
			let count = passed_on.partition_point(|&w| w <= dirty_state);
			passed_on.drain(..count);
			let is_empty = passed_on.is_empty();
			if let Some((_, stored, source)) = entry.stored_data && stored >= dirty_state {
				if is_empty && source != fulfiller { entry.fulfillers.remove(&fulfiller); }
				continue;
			}
			if let Some((_, _, old_source)) = entry.stored_data.replace((Location::Column(data), dirty_state, fulfiller))
				&& old_source != fulfiller
				&& entry.fulfillers.get(&old_source).is_some_and(SmallVec::is_empty)
			{
				entry.fulfillers.remove(&old_source);
			}
			entry.deliver(param_id, dirty_state, &mut deliveries);
		}
		self.pass_deliveries(storage_params, deliveries);
	}

	fn dirty_data(&mut self, storage_params: &mut DynStorageFulfillerParams<SceneNodeData>, dirtied: &[DirtyDataArgs<'_, SceneNodeData>]) {
		let (mut requesters, mut requester_params, nodes) = storage_params.get::<FulfillerSystemParams>();
		let mut deliveries: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
		for (idx, &DirtyDataArgs { param_id, dirtied_tick, diff }) in dirtied.iter().enumerate() {
			let Some(entry) = self.entries.get_mut(param_id) else { continue };
			let data = entry.data(&nodes).flatten();
			if let Some((location, dirty_state, _)) = &mut entry.stored_data {
				match (data, diff) {
					(Some(mut data), Some(&diff)) if *dirty_state == DirtyState::UpToDate => {
						data.apply(diff);
						*location = Location::Column(Some(data));
						self.needs_loading = true;
					}
					// Diffs can only be applied to clean data, so it has to be requested again
					_ => *dirty_state = (*dirty_state).min(DirtyState::Dirty(dirtied_tick)),
				}
				self.needs_requests = true;
			}
			deliveries.extend(entry.requesters.iter().map(|(&requester, _)| (requester, idx)));
		}
		if deliveries.is_empty() { return; }
		deliveries.sort_by_key(|(entity, _)| *entity);
		for chunk in deliveries.chunk_by(|a, b| a.0 == b.0) {
			let Ok(mut requester) = requesters.get_mut(chunk[0].0) else { continue };
			let args: SmallVec<[DirtyDataArgs<'_, SceneNodeData>; 8]> = chunk.iter()
				.map(|&(_, idx)| DirtyDataArgs { param_id: dirtied[idx].param_id, dirtied_tick: dirtied[idx].dirtied_tick, diff: dirtied[idx].diff })
				.collect();
			requester.dirty_data(&mut requester_params, &args);
		}
	}

	fn fail(&mut self, storage_params: &mut StorageFailParams<SceneNodeData>, fulfiller: Entity, fails: &[FailArgs]) {
		let current_tick = storage_params.p2().dirtied_tick();
		let mut dirtied: SmallVec<[DirtyDataArgs<'_, SceneNodeData>; 8]> = SmallVec::new();
		let mut waited: SmallVec<[(FailArgs, SceneNodeId, DirtyState); 8]> = SmallVec::new();
		for &args in fails {
			let FailArgs { param_id, oldest } = args;
			let Some(entry) = self.entries.get_mut(param_id) else { continue };
			let Some(passed_on) = entry.fulfillers.get_mut(&fulfiller) else { continue };
			passed_on.retain(|dirty_state| !args.fails(*dirty_state));
			if passed_on.is_empty() { entry.fulfillers.remove(&fulfiller); }
			if entry.stored_data.as_ref().is_some_and(|&(_, _, source)| source == fulfiller) {
				dirtied.push(DirtyDataArgs { param_id, dirtied_tick: oldest.unwrap_or(current_tick), diff: None });
			}

			let id = *self.params.get(param_id).expect("param_id must be allocated");
			let mut ticks: SmallVec<[DirtyState; 2]> = SmallVec::new();
			for &allowed_tick in entry.requesters.iter().flat_map(|(_, (waiting, _))| waiting) {
				if args.fails(allowed_tick) && !entry.is_in_flight(allowed_tick) && !ticks.contains(&allowed_tick) { ticks.push(allowed_tick); }
			}
			waited.extend(ticks.into_iter().map(|allowed_tick| (args, id, allowed_tick)));
		}
		if !dirtied.is_empty() { self.dirty_data(&mut storage_params.p1(), &dirtied); }
		if waited.is_empty() { return; }

		// Newest first, because `waiting_for` has to know who was asked for the newer data when the older data is requested
		waited.sort_by_key(|(.., allowed_tick)| std::cmp::Reverse(*allowed_tick));
		let mut unfulfilled: SmallVec<[(FailArgs, DirtyState); 8]> = SmallVec::new();
		for chunk in waited.chunk_by(|a, b| a.2 == b.2) {
			let cost_args: SmallVec<[CostArgs<'_, SceneNodeData>; 8]> = chunk.iter()
				.map(|(args, id, allowed_tick)| CostArgs { param_id: args.param_id, params: id, allowed_tick: *allowed_tick })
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
			self.cancel_requests(&mut storage_params.p0(), requester, &[CancelArgs { param_id: args.param_id, range: CancelRange::after(args.oldest) }], true);
			self.needs_requests |= requester == self.entity;
		}
		failed.sort_by_key(|(requester, _)| *requester);
		let mut fulfiller_params = storage_params.p1();
		let (mut requesters, mut requester_params, _) = fulfiller_params.get::<FulfillerSystemParams>();
		for chunk in failed.chunk_by(|a, b| a.0 == b.0) {
			let Ok(mut requester) = requesters.get_mut(chunk[0].0) else { continue };
			let args: SmallVec<[FailArgs; 8]> = chunk.iter().map(|&(_, args)| args).collect();
			requester.fail(&mut requester_params, &args);
		}
	}
}
