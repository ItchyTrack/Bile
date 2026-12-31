use std::marker::PhantomData;

use bevy::{ecs::{schedule::InternedSystemSet, system::SystemParamItem}, prelude::*};
use rustc_hash::FxHashMap;
use small_map::FxSmallMap;
use smallvec::SmallVec;

use super::super::query_source::{CompletedBatch, QuerySource, record_dirtied, release_hold_id};
use crate::{DataType, DirtyState, ParamId, ParamIdAllocator, id::IdMap, setup::DirtiedTick, simple::requester_api as simple_api};

/// Queries a `bile_data::simple` [`DataType`].
pub struct Simple<DT: DataType>(PhantomData<fn() -> DT>);

#[derive(Component)]
pub struct SimpleQuerySlot<DT: DataType> {
	ids: ParamIdAllocator<DT::Params>,
	active: IdMap<ParamId, FxSmallMap<2, DirtyState, usize>>,
	marker: PhantomData<fn() -> DT>,
}

impl<DT: DataType> Default for SimpleQuerySlot<DT> {
	fn default() -> Self { Self { ids: default(), active: default(), marker: PhantomData } }
}

impl<DT: DataType> QuerySource for Simple<DT> {
	type Params = DT::Params;
	type Output = DT::Data;

	type Access = Query<
		'static,
		'static,
		(
			&'static mut SimpleQuerySlot<DT>,
			&'static mut simple_api::Requests<DT>,
			&'static mut simple_api::Cancels<DT>,
			&'static mut simple_api::Passed<DT>,
			&'static simple_api::Failed<DT>,
		),
	>;
	type DirtyAccess = (Res<'static, crate::StateTick>, Query<'static, 'static, &'static mut simple_api::Dirtied<DT>>);

	fn upstream_cancels(out: &mut Vec<InternedSystemSet>) {
		out.push(simple_api::DataSet::<DT>::Cancel.intern());
	}

	fn register_and_spawn_slot(app: &mut App) -> Entity {
		use crate::async_compute::{Propagate, SlotActivity, builder::register_node_once};
		register_node_once::<SimpleQuerySlot<DT>>(app, |app| {
			app.add_systems(
				crate::PropagateDirtySchedule,
				(|mut slots: Query<(&simple_api::Dirtied<DT>, &mut SlotActivity), (With<SimpleQuerySlot<DT>>, Changed<simple_api::Dirtied<DT>>)>| {
					for (replies, mut slot) in &mut slots {
						slot.dirty = !replies.is_empty();
					}
				})
				.in_set(simple_api::DataSet::<DT>::PropagateDirty)
				.before(Propagate),
			);
			app.add_systems(
				Update,
				(|mut slots: Query<
					(&simple_api::Passed<DT>, &simple_api::Failed<DT>, &mut SlotActivity),
					(With<SimpleQuerySlot<DT>>, Or<(Changed<simple_api::Passed<DT>>, Changed<simple_api::Failed<DT>>)>),
				>| {
					for (replies, end, mut slot) in &mut slots {
						slot.completed = !replies.is_empty() || !end.is_empty();
					}
				})
				.in_set(simple_api::DataSet::<DT>::PassData),
			);
		});
		app.world_mut()
			.spawn((
				SlotActivity::default(),
				Name::new("SimpleQuerySlot"),
				SimpleQuerySlot::<DT>::default(),
				simple_api::Requests::<DT>::default(),
				simple_api::Cancels::<DT>::default(),
				simple_api::Dirtied::<DT>::default(),
				simple_api::Passed::<DT>::default(),
				simple_api::Failed::<DT>::default(),
			))
			.id()
	}

	fn acquire(
		access: &mut SystemParamItem<'_, '_, Self::Access>, slot: Entity, requests: &[(&Self::Params, DirtyState)],
	) -> SmallVec<[(ParamId, Option<(Self::Output, DirtyState)>); 1]> {
		if requests.is_empty() { return SmallVec::new(); }
		let (mut slot_data, mut requester, ..) = access.get_mut(slot).expect("query slot missing");
		let mut results = SmallVec::new();
		for &(params, allowed_tick) in requests {
			let (param_id, _) = slot_data.ids.allocate(params);
			requester.push(simple_api::RequestArgs {
				param_id: simple_api::RequesterParamId(param_id),
				params: params.clone(),
				allowed_tick,
			});
			results.push((param_id, None));
			let ticks = slot_data.active.get_or_default(param_id);
			if let Some(count) = ticks.get_mut(&allowed_tick) {
				*count += 1;
			} else {
				ticks.insert(allowed_tick, 1);
			}
		}
		results
	}

	fn release(access: &mut SystemParamItem<'_, '_, Self::Access>, slot: Entity, releases: &[(ParamId, DirtyState)]) {
		if releases.is_empty() {
			return;
		}
		let (mut slot_data, _, mut output, ..) = access.get_mut(slot).expect("query slot missing");
		let slot_data = &mut *slot_data;
		for &(param_id, allowed_tick) in releases {
			release_hold_id(&mut slot_data.active, param_id, allowed_tick, |range| {
				if range.is_all() {
					slot_data.ids.remove(param_id);
				}
				output.push(simple_api::CancelArgs { param_id: simple_api::RequesterParamId(param_id), range });
			});
		}
	}

	fn drain_dirtied(access: &mut SystemParamItem<'_, '_, Self::DirtyAccess>, slot: Entity, out: &mut FxHashMap<ParamId, DirtiedTick>) {
		out.clear();
		let mut replies = access.1.get_mut(slot).expect("query slot missing");
		for dirty in replies.drain(..) {
			record_dirtied(out, &dirty.param_id.0, access.0.dirtied_tick());
		}
	}

	fn drain_completed(access: &mut SystemParamItem<'_, '_, Self::Access>, slot: Entity, out: &mut CompletedBatch<ParamId, Self::Output>) {
		out.clear();
		let (.., mut replies, end) = access.get_mut(slot).expect("query slot missing");
		assert!(end.is_empty(), "No fulfiller of {} can fulfill the request", std::any::type_name::<DT>());
		for pass in replies.drain(..) {
			out.push_ref(&pass.param_id.0, pass.dirty_state, pass.data);
		}
	}
}
