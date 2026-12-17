use std::marker::PhantomData;

use bevy::{ecs::{resource::IsResource, system::SystemParam}, prelude::*};
use bevy_trait_query::{One, RegisterExt};
use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use tracy_client::span;

use crate::{DirtyState, cancel_range::in_cancel_range, dyn_system_params::{DynParam, DynSystemParams, RegisterDynParam}, setup::{DataType, Request}};
use super::api::{CancelArgs, DynStorageFulfillerParams, StorageFulfillerAPI, StoragePassDataArgs};

// ============================ Diff Fulfiller API ============================

pub struct DiffFulfillerParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> Default for DiffFulfillerParams<DT> {
	fn default() -> Self { Self(Default::default()) }
}

pub type DynDiffFulfillerParams<'w, 's, DT: DataType> = DynSystemParams<'w, 's, DiffFulfillerParams<DT>>;

pub struct DiffCostArgs<'a, DT: DataType> {
	pub request: &'a Request<DT>,
	pub diffs: &'a [DT::Diff],
}

pub struct DiffRequestArgs<DT: DataType> {
	pub request: Request<DT>,
	pub data: DT::Data,
	pub diffs: SmallVec<[DT::Diff; 1]>,
}

// The diffs are the first dirties the stored data lacks, whole ticks up to the first dirty without a diff.
// A storage that keeps them asks these next to the fulfillers, with the out of date data.
#[bevy_trait_query::queryable]
pub trait DiffFulfillerAPI<DT: DataType> {
	fn cost(
		&self,
		fulfiller_params: &mut DynDiffFulfillerParams<DT>,
		requests: &[DiffCostArgs<'_, DT>],
	) -> SmallVec<[Option<f32>; 4]>; // None if the diffs can not be applied
	// Returns the data with the diffs applied, or None and it is passed later
	fn request(
		&mut self,
		fulfiller_params: &mut DynDiffFulfillerParams<DT>,
		requests: &mut [Option<DiffRequestArgs<DT>>],
	) -> SmallVec<[Option<DT::Data>; 1]>;
	fn cancel(
		&mut self,
		fulfiller_params: &mut DynDiffFulfillerParams<DT>,
		cancels: &[CancelArgs<'_, DT>],
	);
}

// ============================ Diff Applying API ============================

pub struct DiffApplyArgs<'a, DT: DataType> {
	pub params: &'a DT::Params,
	pub data: &'a mut DT::Data,
	pub diffs: SmallVec<[DT::Diff; 1]>,
}

#[bevy_trait_query::queryable]
pub trait DiffApplyingNode<DT: DataType> {
	fn diff_cost(&self, requests: &[DiffCostArgs<'_, DT>]) -> SmallVec<[Option<f32>; 4]>; // None if the node can not apply the diffs
	// Edit the data and return true, or return false and pass the new data later.
	fn apply(&mut self, requests: &mut [Option<DiffApplyArgs<'_, DT>>]) -> SmallVec<[bool; 4]>;
}

pub type DiffApplyingNodes<'w, 's, DT> = Query<'w, 's, (One<&'static mut dyn DiffApplyingNode<DT>>, Entity)>;

// ============================ Diff Fulfiller ============================

pub struct DiffFulfillerSystemParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> DynParam<DiffFulfillerParams<DT>> for DiffFulfillerSystemParams<DT> {
	type Param = DiffApplyingNodes<'static, 'static, DT>;
}

#[derive(Resource)]
pub struct DiffFulfiller<DT: DataType> {
	this_entity: Entity,
	applying: FxHashMap<DT::Params, FxHashMap<Entity, Option<DirtyState>>>, // Params -> Diff applying node -> The requested dirty state, None if that was cancelled
}

impl<DT: DataType> DiffFulfiller<DT> {
	// A node that passes data later is not asked again for the same params until then, so its data is known to have
	// exactly the diffs it was given
	fn best_nodes(
		&self,
		diff_applying_nodes: &DiffApplyingNodes<DT>,
		requests: &[DiffCostArgs<'_, DT>],
	) -> SmallVec<[Option<(f32, Entity)>; 8]> {
		let mut best: SmallVec<[Option<(f32, Entity)>; 8]> = smallvec::smallvec![None; requests.len()];
		if requests.is_empty() { return best; }
		let mut node_reqs: SmallVec<[DiffCostArgs<'_, DT>; 8]> = SmallVec::new();
		let mut node_indices: SmallVec<[usize; 8]> = SmallVec::new();
		for (node, entity) in diff_applying_nodes.iter() {
			node_reqs.clear();
			node_indices.clear();
			for (i, req) in requests.iter().enumerate() {
				if self.applying.get(&req.request.params).is_some_and(|applying| applying.contains_key(&entity)) {
					continue;
				}
				node_reqs.push(DiffCostArgs { request: req.request, diffs: req.diffs });
				node_indices.push(i);
			}
			if node_reqs.is_empty() { continue; }
			let costs = {
				let _zone = span!("node_cost");
				node.diff_cost(&node_reqs)
			};
			for (orig_idx, cost) in node_indices.iter().copied().zip(costs) {
				let Some(cost) = cost else { continue; };
				if best[orig_idx].is_none_or(|(best_cost, _)| cost < best_cost) {
					best[orig_idx] = Some((cost, entity));
				}
			}
		}
		best
	}
	// If the node was asked for the data and that was not cancelled
	fn applied(&mut self, source_entity: Entity, params: &DT::Params) -> bool {
		let Some(applying) = self.applying.get_mut(params) else { return false; };
		let wanted = applying.remove(&source_entity).flatten();
		if applying.is_empty() { self.applying.remove(params); }
		wanted.is_some()
	}
}

impl<DT: DataType> DiffFulfillerAPI<DT> for DiffFulfiller<DT> {
	fn cost(
		&self,
		fulfiller_params: &mut DynDiffFulfillerParams<DT>,
		requests: &[DiffCostArgs<'_, DT>],
	) -> SmallVec<[Option<f32>; 4]> {
		let nodes = fulfiller_params.get::<DiffFulfillerSystemParams<DT>>();
		self.best_nodes(&nodes, requests).into_iter().map(|best| best.map(|(cost, _)| cost)).collect()
	}

	fn request(
		&mut self,
		fulfiller_params: &mut DynDiffFulfillerParams<DT>,
		requests: &mut [Option<DiffRequestArgs<DT>>],
	) -> SmallVec<[Option<DT::Data>; 1]> {
		let mut diff_applying_nodes = fulfiller_params.get::<DiffFulfillerSystemParams<DT>>();
		let mut out = SmallVec::with_capacity(requests.len());
		out.resize_with(requests.len(), || None);

		let winners: SmallVec<[Option<(f32, Entity)>; 8]> = {
			let mut cost_reqs: SmallVec<[DiffCostArgs<'_, DT>; 8]> = SmallVec::with_capacity(requests.len());
			let mut orig_indices: SmallVec<[usize; 8]> = SmallVec::with_capacity(requests.len());
			for (i, req) in requests.iter().enumerate() {
				if let Some(req) = req.as_ref() {
					cost_reqs.push(DiffCostArgs { request: &req.request, diffs: &req.diffs });
					orig_indices.push(i);
				}
			}
			let best = self.best_nodes(&diff_applying_nodes, &cost_reqs);
			let mut winners = smallvec::smallvec![None; requests.len()];
			for (orig_idx, winner) in orig_indices.into_iter().zip(best) {
				winners[orig_idx] = winner;
			}
			winners
		};

		let mut work: Vec<(Entity, usize, Option<DiffRequestArgs<DT>>)> = Vec::new();
		for (i, winner) in winners.into_iter().enumerate() {
			let Some((_, entity)) = winner else { continue; };
			if let Some(req) = requests[i].take() {
				work.push((entity, i, Some(req)));
			}
		}
		if work.is_empty() { return out; }
		work.sort_unstable_by_key(|(entity, idx, _)| (*entity, *idx));

		for group in work.chunk_by_mut(|a, b| a.0 == b.0) {
			let entity = group[0].0;
			let mut apply_args: SmallVec<[Option<DiffApplyArgs<'_, DT>>; 8]> = SmallVec::with_capacity(group.len());
			for (_, _, item) in group.iter_mut() {
				let req = item.as_mut().expect("Work entry is populated");
				apply_args.push(Some(DiffApplyArgs {
					params: &req.request.params,
					data: &mut req.data,
					diffs: std::mem::take(&mut req.diffs),
				}));
			}
			let applied = diff_applying_nodes.get_mut(entity).expect("It was just found").0.apply(&mut apply_args);
			drop(apply_args);
			for (applied, (_, orig_idx, item)) in applied.into_iter().zip(group.iter_mut()) {
				let req = item.take().expect("Work entry is populated");
				if applied {
					out[*orig_idx] = Some(req.data);
				} else {
					self.applying.entry(req.request.params).or_default().insert(entity, Some(req.request.allowed_tick));
				}
			}
		}
		out
	}

	fn cancel(
		&mut self,
		_fulfiller_params: &mut DynDiffFulfillerParams<DT>,
		cancels: &[CancelArgs<'_, DT>],
	) {
		for cancel in cancels {
			// A node can not be told to stop. So it is not asked again until it passes its data, which is dropped then.
			for wanted in self.applying.get_mut(cancel.params).into_iter().flat_map(FxHashMap::values_mut) {
				if wanted.is_some_and(|wanted| in_cancel_range(wanted, cancel.latest, cancel.oldest)) { *wanted = None; }
			}
		}
	}
}

// ============================ Data Passer ============================

pub struct DiffPassDataArgs<'a, DT: DataType> {
	pub source_entity: Entity,
	pub params: &'a DT::Params,
	pub data: DT::Data,
}

#[derive(SystemParam)]
pub struct DataPasser<'w, 's, DT: DataType> {
	diff_fulfiller: ResMut<'w, DiffFulfiller<DT>>,
	storage: Single<'w, 's, One<&'static mut dyn StorageFulfillerAPI<DT>>, With<IsResource>>,
	storage_params: DynStorageFulfillerParams<'w, 's, DT>,
}

impl<DT: DataType> DataPasser<'_, '_, DT> {
	// A diff applying node passes the data it did not apply the diffs to right away
	pub fn pass_data(&mut self, passes: &mut [Option<DiffPassDataArgs<'_, DT>>]) {
		let mut batch: SmallVec<[Option<StoragePassDataArgs<'_, DT>>; 8]> = SmallVec::with_capacity(passes.len());
		for pass in passes {
			let Some(pass) = pass.take() else { continue; };
			if !self.diff_fulfiller.applied(pass.source_entity, pass.params) { continue; }
			// The storage knows the state from the dirties it gave, this one means nothing
			batch.push(Some(StoragePassDataArgs {
				fulfiller: self.diff_fulfiller.this_entity,
				params: pass.params,
				dirty_state: DirtyState::Dirty { tick: 0 },
				data: pass.data,
			}));
		}
		if !batch.is_empty() {
			self.storage.pass_data(&mut self.storage_params, &mut batch);
		}
	}
}

pub trait BileRegisterDiff {
	fn register_diff_applier<DT, C>(&mut self) -> &mut Self
	where DT: DataType, C: Component + DiffApplyingNode<DT>;
}

impl BileRegisterDiff for App {
	fn register_diff_applier<DT, C>(&mut self) -> &mut Self
	where DT: DataType, C: Component + DiffApplyingNode<DT>,
	{
		if !self.world().contains_resource::<DiffFulfiller<DT>>() {
			self.insert_resource(DiffFulfiller::<DT> { this_entity: Entity::PLACEHOLDER, applying: FxHashMap::default() });
			self.world_mut().resource_mut::<DiffFulfiller<DT>>().this_entity = self.world().resource_entity::<DiffFulfiller<DT>>().expect("It was just inserted");
		}
		self.register_component_as::<dyn DiffApplyingNode<DT>, C>()
			.register_component_as::<dyn DiffFulfillerAPI<DT>, DiffFulfiller<DT>>()
			.register_dyn_param::<DiffFulfillerParams<DT>, DiffFulfillerSystemParams<DT>>()
	}
}
