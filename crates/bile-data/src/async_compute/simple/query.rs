use std::marker::PhantomData;

use bevy::prelude::*;
use bevy_trait_query::RegisterExt;
use rustc_hash::FxHashMap;
use small_map::FxSmallMap;
use smallvec::SmallVec;

use crate::{
	DataType, DirtyState, ParamId, dyn_system_params::{DynParam, DynSystemParams, RegisterDynParam}, id::IdMap, setup::DirtiedTick, simple::api as simple_api,
};
use super::super::query_source::{CompletedBatch, QuerySource, mark_query_source_registered, record_dirtied, release_hold_id};

/// Queries a `bile_data::simple` [`DataType`].
pub struct Simple<DT: DataType>(PhantomData<fn() -> DT>);

#[derive(Component)]
pub struct SimpleQuerySlot<DT: DataType> {
	active: IdMap<ParamId, FxSmallMap<2, DirtyState, usize>>,
	passed: CompletedBatch<ParamId, DT::Data>,
	dirtied: FxHashMap<ParamId, DirtiedTick>,
}

impl<DT: DataType> Default for SimpleQuerySlot<DT> {
	fn default() -> Self {
		Self {
			active: IdMap::default(),
			passed: CompletedBatch::default(),
			dirtied: FxHashMap::default(),
		}
	}
}

impl<DT: DataType> simple_api::SimpleRequesterAPI<DT> for SimpleQuerySlot<DT> {
	fn pass_data(&mut self, passed: &[simple_api::PassDataArgs<'_, DT>]) {
		for pass in passed {
			self.passed.push_ref(&pass.param_id, pass.dirty_state, pass.data.clone());
		}
	}

	fn dirty_data(&mut self, dirtied: &[simple_api::DirtyDataArgs<'_, DT>]) {
		for dirty in dirtied {
			record_dirtied(&mut self.dirtied, &dirty.param_id, dirty.dirtied_tick);
		}
	}

	// TODO: the node should fail its own requests that depend on this data
	fn fail(&mut self, _: &[simple_api::FailArgs]) {
		panic!("No fulfiller of {} can fulfill the request", std::any::type_name::<DT>());
	}
}

struct SimpleSlotDynParam<DT: DataType>(PhantomData<fn() -> DT>);

impl<K: ?Sized + 'static, DT: DataType> DynParam<K> for SimpleSlotDynParam<DT> {
	type Param = (
		Query<'static, 'static, &'static mut SimpleQuerySlot<DT>>,
		simple_api::Requester<'static, 'static, DT>,
	);
}

impl<DT: DataType> QuerySource for Simple<DT> {
	type Params = DT::Params;
	type Output = DT::Data;

	fn register_and_spawn_slot<K: ?Sized + 'static>(app: &mut App) -> Entity {
		if mark_query_source_registered::<SimpleQuerySlot<DT>>(app) {
			app.register_component_as::<dyn simple_api::RequesterAPI<DT>, SimpleQuerySlot<DT>>();
		}
		app.register_dyn_param::<K, SimpleSlotDynParam<DT>>();
		app.world_mut().spawn((Name::new("SimpleQuerySlot"), SimpleQuerySlot::<DT>::default())).id()
	}

	fn acquire<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		requests: &[(&Self::Params, DirtyState)],
	) -> SmallVec<[(ParamId, Option<(Self::Output, DirtyState)>); 1]> {
		if requests.is_empty() { return SmallVec::new(); }
		let (mut slots, mut requester) = dyn_params.get::<SimpleSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("SimpleQuerySlot entity missing");
		let mut reqs: SmallVec<[simple_api::StorageRequestArgs<'_, DT>; 8]> = SmallVec::with_capacity(requests.len());
		for &(params, allowed_tick) in requests {
			reqs.push(simple_api::StorageRequestArgs { params, allowed_tick });
		}
		let results = requester.request(slot, &reqs);
		for (&(_, allowed_tick), &(param_id, _)) in requests.iter().zip(results.iter()) {
			let ticks = slot_data.active.get_or_default(param_id);
			if let Some(count) = ticks.get_mut(&allowed_tick) {
				*count += 1;
			} else {
				ticks.insert(allowed_tick, 1);
			}
		}
		results
	}

	fn release<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		releases: &[(ParamId, DirtyState)],
	) {
		if releases.is_empty() { return; }
		let (mut slots, mut requester) = dyn_params.get::<SimpleSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("SimpleQuerySlot entity missing");
		let mut cancels: SmallVec<[simple_api::CancelArgs; 8]> = SmallVec::new();
		for &(param_id, allowed_tick) in releases {
			release_hold_id(&mut slot_data.active, param_id, allowed_tick, |latest, oldest| {
				cancels.push(simple_api::CancelArgs { param_id, latest, oldest });
			});
		}
		if !cancels.is_empty() {
			requester.cancel(slot, &cancels);
		}
	}

	fn drain_dirtied<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		out: &mut FxHashMap<ParamId, DirtiedTick>,
	) {
		out.clear();
		let (mut slots, _) = dyn_params.get::<SimpleSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("SimpleQuerySlot entity missing");
		std::mem::swap(&mut slot_data.dirtied, out);
	}

	fn drain_completed<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		out: &mut CompletedBatch<ParamId, Self::Output>,
	) {
		out.clear();
		let (mut slots, _) = dyn_params.get::<SimpleSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("SimpleQuerySlot entity missing");
		std::mem::swap(&mut slot_data.passed, out);
	}
}
