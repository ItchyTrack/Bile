use std::marker::PhantomData;

use bevy::{ecs::{resource::IsResource, system::SystemParam}, prelude::*};
use bevy_trait_query::{One, RegisterExt};
use smallvec::SmallVec;
use tracy_client::span;

use crate::{DirtyState, ParamId, dyn_system_params::{DynParam, DynSystemParams, RegisterDynParam}, id::IdMap, setup::{DataType, DirtiedTick}};
use super::api::{CancelArgs, CostArgs as RegularCostArgs, DynStorageFulfillerParams};

// ============================ Diff Fulfiller API ============================

pub struct FulfillerParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> Default for FulfillerParams<DT> {
	fn default() -> Self { Self(Default::default()) }
}

pub type DynFulfillerParams<'w, 's, DT: DataType> = DynSystemParams<'w, 's, FulfillerParams<DT>>;

pub struct CostArgs<'a, DT: DataType> {
	pub param_id: ParamId,
	pub params: &'a DT::Params,
	pub allowed_tick: DirtyState,
	pub diffs: &'a [DT::Diff],
}

pub struct RequestArgs<DT: DataType> {
	pub param_id: ParamId,
	pub params: DT::Params,
	pub allowed_tick: DirtyState,
	pub data: DT::Data,
	pub diffs: SmallVec<[DT::Diff; 1]>,
	pub last_applied_tick: DirtiedTick,
}

// The diffs are the first dirties the stored data lacks, whole ticks up to the first dirty without a diff.
// A storage that keeps them asks these next to the fulfillers, with the out of date data.
#[bevy_trait_query::queryable]
pub trait FulfillerAPI<DT: DataType> {
	fn cost(
		&self,
		fulfiller_params: &mut DynFulfillerParams<DT>,
		requests: &[CostArgs<'_, DT>],
	) -> SmallVec<[Option<f32>; 4]>; // None if the diffs can not be applied
	// Passes the data back later via DataPasser::pass_data.
	fn request(
		&mut self,
		fulfiller_params: &mut DynFulfillerParams<DT>,
		requests: &mut Vec<RequestArgs<DT>>,
	);
	fn cancel(
		&mut self,
		fulfiller_params: &mut DynFulfillerParams<DT>,
		cancels: &[CancelArgs],
	);
}

// ============================ Diff Applying API ============================

pub struct DiffApplyArgs<DT: DataType> {
	pub param_id: ParamId,
	pub params: DT::Params,
	pub data: DT::Data,
	pub diffs: SmallVec<[DT::Diff; 1]>,
	pub last_applied_tick: DirtiedTick,
}

#[bevy_trait_query::queryable]
pub trait DiffApplyingNode<DT: DataType> {
	fn diff_cost(&self, requests: &[CostArgs<'_, DT>]) -> SmallVec<[Option<f32>; 4]>; // None if the node can not apply the diffs
	// Apply the diffs and pass the new data back via DataPasser::pass_data.
	fn apply(&mut self, requests: &mut Vec<DiffApplyArgs<DT>>);
}

pub type DiffApplyingNodes<'w, 's, DT> = Query<'w, 's, (One<&'static mut dyn DiffApplyingNode<DT>>, Entity)>;

// ============================ Diff Fulfiller ============================

pub struct FulfillerSystemParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> DynParam<FulfillerParams<DT>> for FulfillerSystemParams<DT> {
	type Param = DiffApplyingNodes<'static, 'static, DT>;
}

#[derive(Resource)]
pub struct Fulfiller<DT: DataType> {
	this_entity: Entity,
	_marker: PhantomData<fn() -> DT>,
}

impl<DT: DataType> Fulfiller<DT> {
	fn best_nodes(
		&self,
		diff_applying_nodes: &DiffApplyingNodes<DT>,
		requests: &[CostArgs<'_, DT>],
	) -> SmallVec<[Option<(f32, Entity)>; 8]> {
		let mut best: SmallVec<[Option<(f32, Entity)>; 8]> = smallvec::smallvec![None; requests.len()];
		if requests.is_empty() { return best; }
		for (node, entity) in diff_applying_nodes.iter() {
			let costs = {
				let _zone = span!("node_cost");
				node.diff_cost(requests)
			};
			for (best_slot, cost) in best.iter_mut().zip(costs) {
				let Some(cost) = cost else { continue; };
				if best_slot.is_none_or(|(best_cost, _)| cost < best_cost) {
					*best_slot = Some((cost, entity));
				}
			}
		}
		best
	}
}

impl<DT: DataType> FulfillerAPI<DT> for Fulfiller<DT> {
	fn cost(
		&self,
		fulfiller_params: &mut DynFulfillerParams<DT>,
		requests: &[CostArgs<'_, DT>],
	) -> SmallVec<[Option<f32>; 4]> {
		let nodes = fulfiller_params.get::<FulfillerSystemParams<DT>>();
		self.best_nodes(&nodes, requests).into_iter().map(|best| best.map(|(cost, _)| cost)).collect()
	}

	fn request(
		&mut self,
		fulfiller_params: &mut DynFulfillerParams<DT>,
		requests: &mut Vec<RequestArgs<DT>>,
	) {
		let mut diff_applying_nodes = fulfiller_params.get::<FulfillerSystemParams<DT>>();
		let winners: SmallVec<[Option<(f32, Entity)>; 8]> = {
			let cost_reqs: Vec<CostArgs<'_, DT>> = requests.iter()
				.map(|req| CostArgs { param_id: req.param_id, params: &req.params, allowed_tick: req.allowed_tick, diffs: &req.diffs })
				.collect();
			self.best_nodes(&diff_applying_nodes, &cost_reqs)
		};

		let mut work: Vec<(Entity, RequestArgs<DT>)> = Vec::new();
		for (req, winner) in requests.drain(..).zip(winners) {
			let Some((_, entity)) = winner else { continue; };
			work.push((entity, req));
		}
		if work.is_empty() { return; }
		work.sort_unstable_by_key(|(entity, _)| *entity);

		let mut apply_args: Vec<DiffApplyArgs<DT>> = Vec::new();
		let mut iter = work.into_iter().peekable();
		while let Some((entity, first_req)) = iter.next() {
			apply_args.push(DiffApplyArgs {
				param_id: first_req.param_id,
				params: first_req.params,
				data: first_req.data,
				diffs: first_req.diffs,
				last_applied_tick: first_req.last_applied_tick,
			});
			while let Some((_, req)) = iter.next_if(|(e, _)| *e == entity) {
				apply_args.push(DiffApplyArgs {
					param_id: req.param_id,
					params: req.params,
					data: req.data,
					diffs: req.diffs,
					last_applied_tick: req.last_applied_tick,
				});
			}
			diff_applying_nodes.get_mut(entity).expect("It was just found").0.apply(&mut apply_args);
			apply_args.clear();
		}
	}

	fn cancel(
		&mut self,
		_fulfiller_params: &mut DynFulfillerParams<DT>,
		_cancels: &[CancelArgs],
	) {}
}

// ============================ Diff Manager ============================

struct InFlight {
	fulfiller: Entity,
	wanted: DirtyState,
	last_applied_tick: DirtiedTick,
	applied_len: usize, // Number of diffs that it applies, from the front of `diffs`. More diffs with the same tick can arrive later
}

struct DiffEntry<DT: DataType> {
	in_flight: SmallVec<[InFlight; 2]>,
	diffs: Vec<(DirtiedTick, DT::Diff)>,                         // Unapplied diffs by tick, in arrival order
	breaks: Vec<(usize, DirtiedTick, DirtiedTick)>,                      // Diff-less dirties as (index in diffs, oldest tick, newest tick)
}

impl<DT: DataType> DiffEntry<DT> {
	/// The dirty state of the data after the first `count` diffs are applied.
	fn state_after(&self, count: usize) -> DirtyState {
		let breaks = self.breaks.iter().filter(|&&(idx, ..)| idx >= count).map(|&(_, first, _)| first);
		let first = self.diffs[count..].iter().map(|&(tick, _)| tick).chain(breaks).min();
		first.map_or(DirtyState::UpToDate, |tick| DirtyState::Dirty(tick))
	}

	fn drop_diffs(&mut self, count: usize) {
		self.diffs.drain(..count);
		for in_flight in &mut self.in_flight {
			in_flight.applied_len = in_flight.applied_len.saturating_sub(count);
		}
	}
}

impl<DT: DataType> Default for DiffEntry<DT> {
	fn default() -> Self {
		Self {
			in_flight: SmallVec::new(),
			diffs: Vec::new(),
			breaks: Vec::new(),
		}
	}
}

pub struct DiffManager<DT: DataType> {
	entries: IdMap<ParamId, DiffEntry<DT>>,
}

impl<DT: DataType> Default for DiffManager<DT> {
	fn default() -> Self {
		Self { entries: IdMap::default() }
	}
}

impl<DT: DataType> DiffManager<DT> {
	pub fn record_dirty(&mut self, param_id: ParamId, dirtied_tick: DirtiedTick, diff: Option<&DT::Diff>) {
		let entry = self.entries.get_or_default(param_id);
		if let Some(diff) = diff {
			entry.diffs.push((dirtied_tick, diff.clone()));
		} else if let Some((_, first, last)) = entry.breaks.last_mut().filter(|(idx, ..)| *idx == entry.diffs.len()) {
			(*first, *last) = (dirtied_tick.min(*first), dirtied_tick.max(*last));
		} else {
			entry.breaks.push((entry.diffs.len(), dirtied_tick, dirtied_tick));
		}
	}

	pub fn rebase(&mut self, param_id: ParamId, dirty_state: DirtyState) {
		let DirtyState::Dirty(tick) = dirty_state else { return self.clear_param(param_id); };
		let entry = self.entries.get_or_default(param_id);
		entry.in_flight.retain(|in_flight| in_flight.wanted > dirty_state);
		let drop_count = entry.diffs.partition_point(|&(t, _)| t < tick);
		entry.drop_diffs(drop_count);
		entry.breaks.retain_mut(|(idx, _, last)| {
			*idx = idx.saturating_sub(drop_count);
			*last >= tick
		});
		if entry.state_after(0) > dirty_state { entry.breaks.insert(0, (0, tick, tick)); }
	}

	/// Checks if diffs are being applied for a request that is at least as fresh as `allowed_tick`, and the result still will be.
	pub fn is_in_flight(&self, param_id: ParamId, allowed_tick: DirtyState) -> bool {
		self.entries.get(param_id).is_some_and(|entry| {
			entry.in_flight.iter().any(|in_flight| in_flight.wanted.min(entry.state_after(in_flight.applied_len)) >= allowed_tick)
		})
	}

	pub fn cancel(&mut self, param_id: ParamId, unwaited: impl Fn(&DirtyState) -> bool) {
		let Some(entry) = self.entries.get_mut(param_id) else { return; };
		entry.in_flight.retain(|in_flight| !unwaited(&in_flight.wanted));
	}

	pub fn clear_param(&mut self, param_id: ParamId) {
		self.entries.remove(param_id);
	}

	pub fn accept_pass(
		&mut self,
		fulfiller: Entity,
		param_id: ParamId,
		last_applied_tick: DirtiedTick,
		stored_dirty_state: DirtyState,
	) -> Option<DirtyState> {
		let entry = self.entries.get_mut(param_id)?;
		let req_pos = entry.in_flight.iter().position(|in_flight| in_flight.fulfiller == fulfiller && in_flight.last_applied_tick == last_applied_tick)?;
		let drop_count = entry.in_flight.remove(req_pos).applied_len;
		if drop_count == 0 { return None; }
		let dirty_state = entry.state_after(drop_count);
		if stored_dirty_state > dirty_state {
			return None;
		}
		entry.drop_diffs(drop_count);
		entry.breaks.retain_mut(|(idx, ..)| if *idx < drop_count { false } else { *idx -= drop_count; true });
		Some(dirty_state)
	}

	pub fn dispatch(
		&mut self,
		cost_args: &[RegularCostArgs<'_, DT>],
		best: &mut [Option<(f32, Entity, bool)>],
		has_data: impl Fn(ParamId) -> bool,
		get_data: impl Fn(ParamId) -> DT::Data,
		diff_fulfillers: &mut Query<'_, '_, (Entity, One<&'static mut dyn FulfillerAPI<DT>>)>,
		diff_fulfiller_params: &mut DynFulfillerParams<'_, '_, DT>,
	) {
		if diff_fulfillers.is_empty() { return; }
		let mut candidates: Vec<(usize, DirtiedTick)> = Vec::new(); // (miss_idx, last_applied_tick)
		let mut diff_diffs: Vec<SmallVec<[DT::Diff; 1]>> = Vec::new();
		for (miss_idx, arg) in cost_args.iter().enumerate() {
			let Some(entry) = self.entries.get(arg.param_id) else { continue; };
			let applicable_len = entry.breaks.first().map_or(entry.diffs.len(), |&(idx, ..)| idx);
			if applicable_len == 0 || !entry.state_after(applicable_len).satisfies(arg.allowed_tick) || !has_data(arg.param_id) {
				continue;
			}
			let last_applied_tick = entry.diffs[applicable_len - 1].0;
			candidates.push((miss_idx, last_applied_tick));
			diff_diffs.push(entry.diffs[..applicable_len].iter().map(|(_, diff)| diff.clone()).collect());
		}
		if candidates.is_empty() { return; }

		let diff_cost_args: Vec<CostArgs<'_, DT>> = candidates.iter()
			.zip(&diff_diffs)
			.map(|(&(miss_idx, _), diffs)| CostArgs {
				param_id: cost_args[miss_idx].param_id,
				params: cost_args[miss_idx].params,
				allowed_tick: cost_args[miss_idx].allowed_tick,
				diffs,
			})
			.collect();
		for (entity, diff_fulfiller) in diff_fulfillers.iter() {
			let costs = diff_fulfiller.cost(diff_fulfiller_params, &diff_cost_args);
			for (&(miss_idx, _), cost) in candidates.iter().zip(costs) {
				if let Some(cost) = cost && best[miss_idx].is_none_or(|(best_cost, ..)| cost < best_cost) {
					best[miss_idx] = Some((cost, entity, true));
				}
			}
		}
		drop(diff_cost_args);

		let mut diff_winners: Vec<(Entity, usize, usize, DirtiedTick)> = Vec::new(); // (entity, miss_idx, pos, last_applied_tick)
		for (pos, &(miss_idx, last_applied_tick)) in candidates.iter().enumerate() {
			if let Some((_, entity, true)) = best[miss_idx] {
				diff_winners.push((entity, miss_idx, pos, last_applied_tick));
			}
		}
		if diff_winners.is_empty() { return; }
		diff_winners.sort_by_key(|(entity, ..)| *entity);

		let mut diff_requests: Vec<RequestArgs<DT>> = Vec::new();
		for chunk in diff_winners.chunk_by(|a, b| a.0 == b.0) {
			let entity = chunk[0].0;
			for &(_, miss_idx, pos, last_applied_tick) in chunk {
				let arg = &cost_args[miss_idx];
				self.entries.get_or_default(arg.param_id).in_flight.push(InFlight {
					fulfiller: entity,
					wanted: arg.allowed_tick,
					last_applied_tick,
					applied_len: diff_diffs[pos].len(),
				});
				diff_requests.push(RequestArgs {
					param_id: arg.param_id,
					params: arg.params.clone(),
					allowed_tick: arg.allowed_tick,
					data: get_data(arg.param_id),
					diffs: std::mem::take(&mut diff_diffs[pos]),
					last_applied_tick,
				});
			}
			diff_fulfillers.get_mut(entity).expect("It was just found").1
				.request(diff_fulfiller_params, &mut diff_requests);
			diff_requests.clear();
		}
	}
}

// ============================ Storage Diff Fulfiller API ============================

pub struct StorageDiffPassDataArgs<DT: DataType> {
	pub param_id: ParamId,
	pub last_applied_tick: DirtiedTick,
	pub data: DT::Data,
}

#[bevy_trait_query::queryable]
pub trait StorageDiffFulfillerAPI<DT: DataType> {
	fn pass_diff_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		fulfiller: Entity,
		passes: &mut Vec<StorageDiffPassDataArgs<DT>>,
	);
}

// ============================ Data Passer ============================

#[derive(SystemParam)]
pub struct DataPasser<'w, 's, DT: DataType> {
	diff_fulfiller: Res<'w, Fulfiller<DT>>,
	storage: Single<'w, 's, One<&'static mut dyn StorageDiffFulfillerAPI<DT>>, With<IsResource>>,
	storage_params: DynStorageFulfillerParams<'w, 's, DT>,
}

impl<DT: DataType> DataPasser<'_, '_, DT> {
	pub fn pass_data(&mut self, passes: &mut Vec<StorageDiffPassDataArgs<DT>>) {
		self.storage.pass_diff_data(&mut self.storage_params, self.diff_fulfiller.this_entity, passes);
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
		if !self.world().contains_resource::<Fulfiller<DT>>() {
			self.insert_resource(Fulfiller::<DT> { this_entity: Entity::PLACEHOLDER, _marker: PhantomData });
			self.world_mut().resource_mut::<Fulfiller<DT>>().this_entity = self.world().resource_entity::<Fulfiller<DT>>().expect("It was just inserted");
		}
		self.register_component_as::<dyn DiffApplyingNode<DT>, C>()
			.register_component_as::<dyn FulfillerAPI<DT>, Fulfiller<DT>>()
			.register_dyn_param::<FulfillerParams<DT>, FulfillerSystemParams<DT>>()
	}
}
