use std::marker::PhantomData;

use bevy::{ecs::system::SystemParamItem, prelude::*};
use rustc_hash::FxHashMap;
use small_map::FxSmallMap;
use smallvec::SmallVec;

use super::super::query_source::{CompletedBatch, QuerySource, record_dirtied, release_hold_id};
use crate::{DataType, DirtyState, ParamId, id::IdMap, setup::DirtiedTick, simple::api as simple_api};

/// Queries a `bile_data::simple` [`DataType`].
pub struct Simple<DT: DataType>(PhantomData<fn() -> DT>);

#[derive(Component)]
pub struct SimpleQuerySlot<DT: DataType> {
	active: IdMap<ParamId, FxSmallMap<2, DirtyState, usize>>,
	marker: PhantomData<fn() -> DT>,
}

impl<DT: DataType> Default for SimpleQuerySlot<DT> {
	fn default() -> Self { Self { active: default(), marker: PhantomData } }
}

impl<DT: DataType> QuerySource for Simple<DT> {
	type Params = DT::Params;
	type Output = DT::Data;

	type Access = (
		Res<'static, crate::StateTick>,
		Query<'static, 'static, (&'static mut SimpleQuerySlot<DT>, &'static mut simple_api::Requests<DT>, &'static mut simple_api::Replies<DT>)>,
	);

	fn register_and_spawn_slot(app: &mut App) -> Entity {
		use crate::async_compute::{Propagate, SlotActivity, builder::register_node_once};
		register_node_once::<SimpleQuerySlot<DT>>(app, |app| {
			app.add_systems(
				crate::PropagateDirtySchedule,
				(|mut slots: Query<(&simple_api::Replies<DT>, &mut SlotActivity), (With<SimpleQuerySlot<DT>>, Changed<simple_api::Replies<DT>>)>| {
					for (replies, mut slot) in &mut slots {
						slot.dirty = !replies.dirtied.is_empty();
					}
				})
				.in_set(crate::simple::PropagateDirtySet::<DT>::Notify)
				.before(Propagate),
			);
			app.add_systems(
				crate::PassDataSchedule,
				(|mut slots: Query<(&simple_api::Replies<DT>, &mut SlotActivity), (With<SimpleQuerySlot<DT>>, Changed<simple_api::Replies<DT>>)>| {
					for (replies, mut slot) in &mut slots {
						slot.completed = !replies.passed.is_empty() || !replies.failed.is_empty();
					}
				})
				.in_set(crate::simple::PassDataSet::<DT>::Notify),
			);
		});
		app.world_mut()
			.spawn((
				SlotActivity::default(),
				Name::new("SimpleQuerySlot"),
				SimpleQuerySlot::<DT>::default(),
				simple_api::Requests::<DT>::default(),
				simple_api::Replies::<DT>::default(),
			))
			.id()
	}

	fn acquire(
		access: &mut SystemParamItem<'_, '_, Self::Access>, slot: Entity, requests: &[(&Self::Params, DirtyState)],
	) -> SmallVec<[(ParamId, Option<(Self::Output, DirtyState)>); 1]> {
		if requests.is_empty() { return SmallVec::new(); }
		let (mut slot_data, mut requester, _) = access.1.get_mut(slot).expect("query slot missing");
		let mut results = SmallVec::new();
		for &(params, allowed_tick) in requests {
			let param_id = requester.request(simple_api::StorageRequestArgs { params, allowed_tick });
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
		let (mut slot_data, mut requester, _) = access.1.get_mut(slot).expect("query slot missing");
		let mut cancels: SmallVec<[simple_api::CancelArgs; 8]> = SmallVec::new();
		for &(param_id, allowed_tick) in releases {
			release_hold_id(&mut slot_data.active, param_id, allowed_tick, |range| {
				cancels.push(simple_api::CancelArgs { param_id, range });
			});
		}
		if !cancels.is_empty() {
			requester.cancel(&cancels);
		}
	}

	fn drain_dirtied(access: &mut SystemParamItem<'_, '_, Self::Access>, slot: Entity, out: &mut FxHashMap<ParamId, DirtiedTick>) {
		out.clear();
		let (_, _, mut replies) = access.1.get_mut(slot).expect("query slot missing");
		for dirty in replies.dirtied.drain(..) {
			record_dirtied(out, &dirty.param_id, access.0.dirtied_tick());
		}
	}

	fn drain_completed(access: &mut SystemParamItem<'_, '_, Self::Access>, slot: Entity, out: &mut CompletedBatch<ParamId, Self::Output>) {
		out.clear();
		let (_, _, mut replies) = access.1.get_mut(slot).expect("query slot missing");
		assert!(replies.failed.is_empty(), "No fulfiller of {} can fulfill the request", std::any::type_name::<DT>());
		for pass in replies.passed.drain(..) {
			out.push_ref(&pass.param_id, pass.dirty_state, pass.data);
		}
	}
}
