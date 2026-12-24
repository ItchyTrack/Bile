use bevy::prelude::*;
use bevy_trait_query::One;
use bile_data::{
	DirtyState, ParamId,
	dyn_system_params::DynParam,
	simple::{
		api::{
			DirtyDataArgs, DynRequesterParams, DynStorageFulfillerParams, PassDataArgs, RequesterAPI, StorageFulfillerAPI, StorageFulfillerParams,
			StoragePassDataArgs,
		},
		diff::{StorageDiffFulfillerAPI, StorageDiffPassDataArgs},
	},
};
use smallvec::SmallVec;

use crate::SceneNodeData;
use super::{Entry, Location, SceneStorage, ownership::CompletedTransfer};

pub(super) struct FulfillerSystemParams;

impl DynParam<StorageFulfillerParams<SceneNodeData>> for FulfillerSystemParams {
	type Param = (
		Query<'static, 'static, One<&'static mut dyn RequesterAPI<SceneNodeData>>>,
		DynRequesterParams<'static, 'static, SceneNodeData>,
	);
}

type Deliveries = SmallVec<[(Entity, ParamId); 8]>;

impl Entry {
	/// The requesters that waited for data like this get it.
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
	/// The storage is the requester of what the loaders want, but does not deliver to itself. The entities are updated at
	/// the end of the bile update.
	fn pass_deliveries(&mut self, storage_params: &mut DynStorageFulfillerParams<SceneNodeData>, mut deliveries: Deliveries) {
		self.moved = true;
		self.unsatisfied = true;
		if deliveries.is_empty() { return; }
		deliveries.sort_unstable();
		deliveries.dedup();
		let (mut requesters, mut requester_params) = storage_params.get::<FulfillerSystemParams>();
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
			if self.transfers.get(param_id).is_some_and(|transfer| transfer.from == fulfiller) {
				let transfer = self.transfers.remove(param_id).expect("It was just found");
				self.completed_transfers.insert(param_id, CompletedTransfer { to: transfer.to, dirty_state, data, waiting: transfer.waiting });
				continue;
			}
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
			self.diffs.rebase(param_id, dirty_state);
			entry.deliver(param_id, dirty_state, &mut deliveries);
		}
		self.pass_deliveries(storage_params, deliveries);
	}

	fn dirty_data(&mut self, storage_params: &mut DynStorageFulfillerParams<SceneNodeData>, dirtied: &[DirtyDataArgs<'_, SceneNodeData>]) {
		let mut deliveries: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
		for (idx, &DirtyDataArgs { param_id, last_clean_tick, diff }) in dirtied.iter().enumerate() {
			let Some(entry) = self.entries.get_mut(param_id) else { continue };
			if let Some((_, stored, _)) = &mut entry.stored_data {
				*stored = (*stored).min(DirtyState::Dirty { tick: last_clean_tick });
				self.diffs.record_dirty(param_id, last_clean_tick, diff);
				self.unsatisfied = true;
			}
			deliveries.extend(entry.requesters.iter().map(|(&requester, _)| (requester, idx)));
		}
		if deliveries.is_empty() { return; }
		deliveries.sort_by_key(|(entity, _)| *entity);
		let (mut requesters, mut requester_params) = storage_params.get::<FulfillerSystemParams>();
		for chunk in deliveries.chunk_by(|a, b| a.0 == b.0) {
			let Ok(mut requester) = requesters.get_mut(chunk[0].0) else { continue };
			let args: SmallVec<[DirtyDataArgs<'_, SceneNodeData>; 8]> = chunk.iter()
				.map(|&(_, idx)| DirtyDataArgs { param_id: dirtied[idx].param_id, last_clean_tick: dirtied[idx].last_clean_tick, diff: dirtied[idx].diff })
				.collect();
			requester.dirty_data(&mut requester_params, &args);
		}
	}
}

impl StorageDiffFulfillerAPI<SceneNodeData> for SceneStorage {
	fn pass_diff_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<SceneNodeData>,
		fulfiller: Entity,
		passes: &mut Vec<StorageDiffPassDataArgs<SceneNodeData>>,
	) {
		let mut deliveries = Deliveries::new();
		for StorageDiffPassDataArgs { param_id, last_applied_tick, data } in passes.drain(..) {
			let Some(entry) = self.entries.get_mut(param_id) else { continue };
			let Some((location, stored, _)) = &mut entry.stored_data else { continue };
			let Some(dirty_state) = self.diffs.accept_pass(fulfiller, param_id, last_applied_tick, *stored) else { continue };
			(*location, *stored) = (Location::Column(data), dirty_state);
			entry.deliver(param_id, dirty_state, &mut deliveries);
		}
		self.pass_deliveries(storage_params, deliveries);
	}
}
