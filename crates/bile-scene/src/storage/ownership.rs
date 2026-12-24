use bevy::prelude::*;
use bevy_trait_query::One;
use bile_data::{
	DirtyState, ParamId,
	dyn_system_params::DynParam,
	simple::{
		api::{CancelArgs, CostArgs, DynFulfillerParams, RequestArgs},
		ownership::api::{
			DynOwnershipFulfillerParams, DynStorageOwnershipParams, GainOwnershipArgs, OwnershipFulfillerAPI, StorageOwnershipAPI, StorageOwnershipParams,
			TransferArgs,
		},
	},
};

use crate::{SceneNodeData, SceneNodeEntry, SceneNodeId};
use super::{Entry, SceneStorage};

pub(super) struct PendingTransfer {
	pub from: Entity,
	pub to: Entity,
	pub waiting: Vec<DirtyState>, // requests that no source has the node for
}

/// The source that had the node has passed the data, it goes to the other one at the end of the bile update.
pub(super) struct CompletedTransfer {
	pub to: Entity,
	pub dirty_state: DirtyState,
	pub data: Option<SceneNodeEntry>,
	pub waiting: Vec<DirtyState>,
}

pub(super) struct OwnershipSystemParams;

impl DynParam<StorageOwnershipParams<SceneNodeData>> for OwnershipSystemParams {
	type Param = SourceParams<'static, 'static>;
}

type SourceParams<'w, 's> = (
	Query<'w, 's, (Entity, One<&'static mut dyn OwnershipFulfillerAPI<SceneNodeData>>)>,
	DynFulfillerParams<'w, 's, SceneNodeData>,
	DynOwnershipFulfillerParams<'w, 's, SceneNodeData>,
);

/// Calls every source once with all that is for it.
fn for_each_source<T>(mut items: Vec<(Entity, T)>, mut call: impl FnMut(Entity, Vec<T>)) {
	items.sort_by_key(|(source, _)| *source);
	let mut items = items.into_iter().peekable();
	while let Some((source, first)) = items.next() {
		let mut batch = vec![first];
		while let Some((_, item)) = items.next_if(|(other, _)| *other == source) { batch.push(item); }
		call(source, batch);
	}
}

fn gain((sources, _, ownership_params): &mut SourceParams, gains: Vec<(Entity, GainOwnershipArgs<SceneNodeData>)>) {
	for_each_source(gains, |to, mut gains| {
		if let Ok((_, mut source)) = sources.get_mut(to) { source.gain_ownership(ownership_params, &mut gains); }
	});
}

impl Entry {
	/// What the requesters wait for and no source works on.
	fn not_in_flight(&self) -> Vec<DirtyState> {
		let mut found = Vec::new();
		for &allowed_tick in self.requesters.iter().flat_map(|(_, (waiting, _))| waiting) {
			if !self.is_in_flight(allowed_tick) && !found.contains(&allowed_tick) { found.push(allowed_tick); }
		}
		found
	}

	/// The new source of the stored data, it only has to know about the node's requesters if there are some.
	fn change_source(&mut self, param_id: ParamId, to: Entity) -> Option<ParamId> {
		if let Some((_, _, source)) = &mut self.stored_data { *source = to; }
		(!self.requesters.is_empty()).then_some(param_id)
	}
}

impl SceneStorage {
	/// Requests from the sources that have the nodes now, or that get them.
	fn request_from(&mut self, (sources, fulfiller_params, _): &mut SourceParams, requests: Vec<(Entity, RequestArgs<SceneNodeData>)>) {
		for_each_source(requests, |to, requests| {
			let Ok((_, mut source)) = sources.get_mut(to) else { return };
			let cost_args: Vec<CostArgs<'_, SceneNodeData>> = requests.iter()
				.map(|request| CostArgs { param_id: request.param_id, params: &request.params, allowed_tick: request.allowed_tick })
				.collect();
			let costs = source.cost(fulfiller_params, &cost_args);
			let mut accepted = Vec::new();
			for (request, cost) in requests.into_iter().zip(costs) {
				if cost.is_some() {
					self.entries.get_mut(request.param_id).expect("param_id must be allocated").pass_on(to, request.allowed_tick);
					accepted.push(request);
				} else if let Some(transfer) = self.transfers.get_mut(request.param_id) {
					if !transfer.waiting.contains(&request.allowed_tick) { transfer.waiting.push(request.allowed_tick); }
				} else {
					debug_assert!(false, "new owner must accept requests after gain_ownership");
				}
			}
			if !accepted.is_empty() { source.request(fulfiller_params, &mut accepted); }
		});
	}

	/// Gives the nodes to their new sources.
	fn complete(&mut self, params: &mut SourceParams, completed: Vec<(ParamId, CompletedTransfer)>) {
		let mut gains = Vec::with_capacity(completed.len());
		let mut requests = Vec::new();
		for (param_id, CompletedTransfer { to, dirty_state, data, waiting }) in completed {
			let id = *self.params.get(param_id).expect("ParamId must be allocated during transfer");
			let gain_param_id = self.entries.get_mut(param_id).and_then(|entry| entry.change_source(param_id, to));
			gains.push((to, GainOwnershipArgs { param_id: gain_param_id, params: id, dirty_state, data: Some(data) }));
			requests.extend(waiting.into_iter().map(|allowed_tick| (to, RequestArgs { param_id, params: id, allowed_tick })));
		}
		gain(params, gains);
		self.request_from(params, requests);
	}
}

impl StorageOwnershipAPI<SceneNodeData> for SceneStorage {
	fn transfer(&mut self, storage_params: &mut DynStorageOwnershipParams<SceneNodeData>, transfers: &mut Vec<TransferArgs<SceneNodeData>>) {
		let mut params = storage_params.get::<OwnershipSystemParams>();
		let mut taken: Vec<(ParamId, SceneNodeId, Entity)> = Vec::with_capacity(transfers.len());
		let mut completed_now = Vec::new();
		let mut maybe_unused = Vec::with_capacity(transfers.len());
		for TransferArgs { to, params: id } in transfers.drain(..) {
			let (param_id, _) = self.params.allocate(&id);
			self.entries.get_or_default(param_id);
			maybe_unused.push(param_id);
			if let Some(completed) = self.completed_transfers.remove(param_id) {
				let same_target = completed.to == to;
				completed_now.push((param_id, completed));
				if same_target { continue; }
			}
			taken.push((param_id, id, to));
		}
		self.complete(&mut params, completed_now);

		let mut loses: Vec<(Entity, SceneNodeId)> = Vec::new();
		let mut requests: Vec<(Entity, RequestArgs<SceneNodeData>)> = Vec::new();
		let mut new: Vec<(ParamId, SceneNodeId, Entity)> = Vec::new();
		for (param_id, id, to) in taken {
			let Some(transfer) = self.transfers.get_mut(param_id) else {
				new.push((param_id, id, to));
				continue;
			};
			if transfer.to == to { continue; }
			let previous_to = std::mem::replace(&mut transfer.to, to);
			let mut waiting = std::mem::take(&mut transfer.waiting);
			loses.push((previous_to, id));
			if let Some(entry) = self.entries.get_mut(param_id) {
				entry.fulfillers.remove(&previous_to);
				for allowed_tick in entry.not_in_flight() {
					if !waiting.contains(&allowed_tick) { waiting.push(allowed_tick); }
				}
			}
			requests.extend(waiting.into_iter().map(|allowed_tick| (to, RequestArgs { param_id, params: id, allowed_tick })));
		}

		// The sources that have the nodes pass the data once more, for the new source
		let mut gains: Vec<(Entity, GainOwnershipArgs<SceneNodeData>)> = Vec::new();
		let mut cancels: Vec<(Entity, CancelArgs)> = Vec::new();
		let mut last_requests: Vec<(Entity, RequestArgs<SceneNodeData>)> = Vec::new();
		let owners = self.find_owners(&mut params, &new);
		for ((param_id, id, to), owner) in new.into_iter().zip(owners) {
			let entry = self.entries.get_mut(param_id).expect("param_id must be allocated");
			if let Some(from) = owner {
				let passed_on = entry.fulfillers.remove(&from).unwrap_or_default();
				if !passed_on.contains(&DirtyState::UpToDate) {
					if !passed_on.is_empty() { cancels.push((from, CancelArgs { param_id, latest: DirtyState::Dirty { tick: u64::MAX }, oldest: None })); }
					last_requests.push((from, RequestArgs { param_id, params: id, allowed_tick: DirtyState::UpToDate }));
				}
				loses.push((from, id));
				self.transfers.insert(param_id, PendingTransfer { from, to, waiting: Vec::new() });
			} else {
				let param_id = entry.change_source(param_id, to);
				gains.push((to, GainOwnershipArgs { param_id, params: id, dirty_state: DirtyState::UpToDate, data: None }));
			}
			requests.extend(entry.not_in_flight().into_iter().map(|allowed_tick| (to, RequestArgs { param_id, params: id, allowed_tick })));
		}
		let (sources, fulfiller_params, ownership_params) = &mut params;
		for_each_source(cancels, |from, cancels| {
			if let Ok((_, mut source)) = sources.get_mut(from) { source.cancel(fulfiller_params, &cancels); }
		});
		for_each_source(last_requests, |from, mut requests| {
			if let Ok((_, mut source)) = sources.get_mut(from) { source.request(fulfiller_params, &mut requests); }
		});
		for_each_source(loses, |from, ids| {
			let Ok((_, mut source)) = sources.get_mut(from) else { return };
			source.lose_ownership(ownership_params, &ids.iter().collect::<Vec<_>>());
		});
		gain(&mut params, gains);
		self.request_from(&mut params, requests);
		for param_id in maybe_unused { self.remove_unused(param_id); }
	}
}

impl SceneStorage {
	/// The source that each of the nodes is taken from, `None` if there is no other one that has it.
	fn find_owners(&self, (sources, fulfiller_params, _): &mut SourceParams, nodes: &[(ParamId, SceneNodeId, Entity)]) -> Vec<Option<Entity>> {
		if nodes.is_empty() { return Vec::new(); }
		let probes: Vec<CostArgs<'_, SceneNodeData>> = nodes.iter()
			.map(|(param_id, id, _)| CostArgs { param_id: *param_id, params: id, allowed_tick: DirtyState::UpToDate })
			.collect();
		let mut best: Vec<Option<(f32, Entity)>> = vec![None; nodes.len()];
		for (entity, source) in sources.iter() {
			for ((best, &(_, _, to)), cost) in best.iter_mut().zip(nodes).zip(source.cost(fulfiller_params, &probes)) {
				if let Some(cost) = cost && entity != to && best.is_none_or(|(best_cost, _)| cost < best_cost) { *best = Some((cost, entity)); }
			}
		}
		best.into_iter().map(|best| best.map(|(_, entity)| entity)).collect()
	}
}

pub(super) fn finish_transfers(
	mut storage: ResMut<SceneStorage>,
	sources: Query<(Entity, One<&'static mut dyn OwnershipFulfillerAPI<SceneNodeData>>)>,
	fulfiller_params: DynFulfillerParams<SceneNodeData>,
	ownership_params: DynOwnershipFulfillerParams<SceneNodeData>,
) {
	if storage.completed_transfers.is_empty() { return; }
	let completed: Vec<_> = storage.completed_transfers.drain().collect();
	let param_ids: Vec<ParamId> = completed.iter().map(|&(param_id, _)| param_id).collect();
	storage.complete(&mut (sources, fulfiller_params, ownership_params), completed);
	for param_id in param_ids { storage.remove_unused(param_id); }
}
