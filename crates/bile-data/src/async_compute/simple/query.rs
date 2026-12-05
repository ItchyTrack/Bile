use std::marker::PhantomData;

use bevy::prelude::*;
use bevy_trait_query::RegisterExt;
use rustc_hash::FxHashMap;

use crate::{
	DataType, DirtyState, Request,
	dyn_system_params::{DynParam, DynSystemParams, RegisterDynParam},
	simple::api as simple_api,
};
use super::super::query_source::{QuerySource, drain_dirtied_map, mark_query_source_registered, release_hold};

/// Queries a `bile_data::simple` [`DataType`].
pub struct Simple<DT: DataType>(PhantomData<fn() -> DT>);

#[derive(Component)]
pub struct SimpleQuerySlot<DT: DataType> {
	active: FxHashMap<DT::Params, FxHashMap<DirtyState, usize>>,
	passed: Vec<(DT::Params, DirtyState, DT::Data)>,
	dirtied: Vec<(DT::Params, u64)>,
}

impl<DT: DataType> Default for SimpleQuerySlot<DT> {
	fn default() -> Self {
		Self {
			active: FxHashMap::default(),
			passed: Vec::new(),
			dirtied: Vec::new(),
		}
	}
}

impl<DT: DataType> simple_api::SimpleRequesterAPI<DT> for SimpleQuerySlot<DT> {
	fn pass_data(&mut self, params: &DT::Params, dirty_state: DirtyState, data: &DT::Data) {
		self.passed.push((params.clone(), dirty_state, data.clone()));
	}

	fn dirty_data(&mut self, params: &DT::Params, last_clean_tick: u64, _diff: Option<&DT::Diff>) {
		self.dirtied.push((params.clone(), last_clean_tick));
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
		params: &Self::Params,
		allowed_tick: DirtyState,
	) -> Option<(Self::Output, DirtyState)> {
		let (mut slots, mut requester) = dyn_params.get::<SimpleSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("SimpleQuerySlot entity missing");
		*slot_data.active.entry(params.clone()).or_default().entry(allowed_tick).or_default() += 1;
		requester.request(slot, &Request::new(params.clone(), allowed_tick))
	}

	fn release<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		params: &Self::Params,
		allowed_tick: DirtyState,
	) {
		let (mut slots, mut requester) = dyn_params.get::<SimpleSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("SimpleQuerySlot entity missing");
		release_hold(&mut slot_data.active, params, allowed_tick, |latest, oldest| {
			requester.cancel(slot, params, latest, oldest);
		});
	}

	fn drain_dirtied<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
	) -> FxHashMap<Self::Params, u64> {
		let (mut slots, _) = dyn_params.get::<SimpleSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("SimpleQuerySlot entity missing");
		drain_dirtied_map(&mut slot_data.dirtied)
	}

	fn drain_completed<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
	) -> FxHashMap<Self::Params, Vec<(DirtyState, Self::Output)>> {
		let (mut slots, _) = dyn_params.get::<SimpleSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("SimpleQuerySlot entity missing");
		if slot_data.passed.is_empty() { return FxHashMap::default(); }
		let drained = std::mem::take(&mut slot_data.passed);
		let mut out: FxHashMap<Self::Params, Vec<(DirtyState, Self::Output)>> =
			FxHashMap::with_capacity_and_hasher(drained.len(), Default::default());
		for (params, dirty_state, data) in drained {
			out.entry(params).or_default().push((dirty_state, data));
		}
		out
	}
}
