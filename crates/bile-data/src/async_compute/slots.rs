use std::{hash::Hash, marker::PhantomData};

use bevy::prelude::*;
use bevy_trait_query::RegisterExt;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{
	DataType, DirtyState, Request,
	cancel_range::{in_cancel_range, unheld_ranges},
	dyn_system_params::{DynParam, DynSystemParams, RegisterDynParam},
	simple::api as simple_api,
	streaming::api as streaming_api,
};

/// Key for [`DynSystemParams`] used by [`AsyncComputeNode`](super::AsyncComputeNode) query slots.
pub struct AsyncQueryParams;

#[derive(Resource, Default)]
struct RegisteredQuerySources(FxHashSet<std::any::TypeId>);

/// A transport-agnostic queryable Bile source (such as [`Simple`] or [`Stream`]).
///
/// Each query item in a node spawns its own slot entity implementing the transport's
/// `RequesterAPI`, keeping node components decoupled from specific Bile API types.
pub trait QuerySource: Send + Sync + 'static {
	type Params: Clone + Eq + Hash + Send + Sync + 'static;
	type Output: Clone + Send + Sync + 'static;

	fn register_and_spawn_slot(app: &mut App) -> Entity;

	/// Acquires a hold on `(params, allowed_tick)` for this slot and issues the upstream request if needed.
	/// Returns `Some((output, dirty_state))` immediately if available synchronously.
	fn acquire(
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
		slot: Entity,
		params: &Self::Params,
		allowed_tick: DirtyState,
	) -> Option<(Self::Output, DirtyState)>;

	/// Releases one hold on `(params, allowed_tick)` for this slot, cancelling upstream when unheld.
	fn release(
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
		slot: Entity,
		params: &Self::Params,
		allowed_tick: DirtyState,
	);

	/// Drains newly reported dirty notifications for this slot.
	fn drain_dirtied(
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
		slot: Entity,
	) -> Vec<(Self::Params, u64)>;

	/// Drains completed responses for this slot (restarting stale streams if applicable).
	fn drain_completed(
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
		slot: Entity,
	) -> Vec<(Self::Params, DirtyState, Self::Output)>;
}

// ============================ Simple Query Source ============================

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

impl<DT: DataType> DynParam<AsyncQueryParams> for SimpleSlotDynParam<DT> {
	type Param = (
		Query<'static, 'static, &'static mut SimpleQuerySlot<DT>>,
		simple_api::Requester<'static, 'static, DT>,
	);
}

impl<DT: DataType> QuerySource for Simple<DT> {
	type Params = DT::Params;
	type Output = DT::Data;

	fn register_and_spawn_slot(app: &mut App) -> Entity {
		let newly_registered = app
			.world_mut()
			.get_resource_or_init::<RegisteredQuerySources>()
			.0
			.insert(std::any::TypeId::of::<SimpleQuerySlot<DT>>());
		if newly_registered {
			app.register_component_as::<dyn simple_api::RequesterAPI<DT>, SimpleQuerySlot<DT>>()
				.register_dyn_param::<AsyncQueryParams, SimpleSlotDynParam<DT>>();
		}
		app.world_mut().spawn((Name::new("SimpleQuerySlot"), SimpleQuerySlot::<DT>::default())).id()
	}

	fn acquire(
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
		slot: Entity,
		params: &Self::Params,
		allowed_tick: DirtyState,
	) -> Option<(Self::Output, DirtyState)> {
		let (mut slots, mut requester) = dyn_params.get::<SimpleSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("SimpleQuerySlot entity missing");
		*slot_data.active.entry(params.clone()).or_default().entry(allowed_tick).or_default() += 1;
		requester.request(slot, &Request::new(params.clone(), allowed_tick))
	}

	fn release(
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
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

	fn drain_dirtied(
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
		slot: Entity,
	) -> Vec<(Self::Params, u64)> {
		let (mut slots, _) = dyn_params.get::<SimpleSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("SimpleQuerySlot entity missing");
		std::mem::take(&mut slot_data.dirtied)
	}

	fn drain_completed(
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
		slot: Entity,
	) -> Vec<(Self::Params, DirtyState, Self::Output)> {
		let (mut slots, _) = dyn_params.get::<SimpleSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("SimpleQuerySlot entity missing");
		std::mem::take(&mut slot_data.passed)
	}
}

// ============================ Stream Query Source ============================

/// Queries a `bile_data::streaming` [`DataType`] by collecting its streamed parts until completion.
pub struct Stream<DT: DataType>(PhantomData<fn() -> DT>);

struct StreamGathering<DT: DataType> {
	params: DT::Params,
	allowed_tick: DirtyState,
	min_dirty: DirtyState,
	parts: Vec<DT::Data>,
	finished: bool,
}

#[derive(Component)]
pub struct StreamQuerySlot<DT: DataType> {
	active: FxHashMap<DT::Params, FxHashMap<DirtyState, usize>>,
	in_flight: FxHashMap<streaming_api::StreamId, StreamGathering<DT>>,
	streams_by_key: FxHashMap<(DT::Params, DirtyState), streaming_api::StreamId>,
	finished: Vec<streaming_api::StreamId>,
	dirtied: Vec<(DT::Params, u64)>,
}

impl<DT: DataType> Default for StreamQuerySlot<DT> {
	fn default() -> Self {
		Self {
			active: FxHashMap::default(),
			in_flight: FxHashMap::default(),
			streams_by_key: FxHashMap::default(),
			finished: Vec::new(),
			dirtied: Vec::new(),
		}
	}
}

impl<DT: DataType> streaming_api::SimpleRequesterAPI<DT> for StreamQuerySlot<DT> {
	fn push(&mut self, stream_id: streaming_api::StreamId, _params: &DT::Params, dirty_state: DirtyState, data: DT::Data) {
		let Some(gathering) = self.in_flight.get_mut(&stream_id).filter(|g| !g.finished) else { return };
		gathering.min_dirty = gathering.min_dirty.min(dirty_state);
		gathering.parts.push(data);
	}

	fn finish(&mut self, stream_id: streaming_api::StreamId, _params: &DT::Params) {
		let Some(gathering) = self.in_flight.get_mut(&stream_id).filter(|g| !g.finished) else { return };
		gathering.finished = true;
		self.finished.push(stream_id);
	}

	fn dirty_data(&mut self, params: &DT::Params, last_clean_tick: u64, _diff: Option<&DT::Diff>) {
		for gathering in self.in_flight.values_mut() {
			if &gathering.params == params {
				gathering.min_dirty = gathering.min_dirty.min(DirtyState::Dirty { tick: last_clean_tick });
			}
		}
		self.dirtied.push((params.clone(), last_clean_tick));
	}
}

struct StreamSlotDynParam<DT: DataType>(PhantomData<fn() -> DT>);

impl<DT: DataType> DynParam<AsyncQueryParams> for StreamSlotDynParam<DT> {
	type Param = (
		Query<'static, 'static, &'static mut StreamQuerySlot<DT>>,
		streaming_api::Requester<'static, 'static, DT>,
	);
}

impl<DT: DataType> QuerySource for Stream<DT> {
	type Params = DT::Params;
	type Output = Vec<DT::Data>;

	fn register_and_spawn_slot(app: &mut App) -> Entity {
		let newly_registered = app
			.world_mut()
			.get_resource_or_init::<RegisteredQuerySources>()
			.0
			.insert(std::any::TypeId::of::<StreamQuerySlot<DT>>());
		if newly_registered {
			app.register_component_as::<dyn streaming_api::RequesterAPI<DT>, StreamQuerySlot<DT>>()
				.register_dyn_param::<AsyncQueryParams, StreamSlotDynParam<DT>>();
		}
		app.world_mut().spawn((Name::new("StreamQuerySlot"), StreamQuerySlot::<DT>::default())).id()
	}

	fn acquire(
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
		slot: Entity,
		params: &Self::Params,
		allowed_tick: DirtyState,
	) -> Option<(Self::Output, DirtyState)> {
		let (mut slots, mut requester) = dyn_params.get::<StreamSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("StreamQuerySlot entity missing");
		*slot_data.active.entry(params.clone()).or_default().entry(allowed_tick).or_default() += 1;
		let key = (params.clone(), allowed_tick);
		if !slot_data.streams_by_key.contains_key(&key) {
			let stream_id = requester.request(Request::new(params.clone(), allowed_tick), slot);
			slot_data.streams_by_key.insert(key, stream_id);
			slot_data.in_flight.insert(stream_id, StreamGathering {
				params: params.clone(),
				allowed_tick,
				min_dirty: DirtyState::UpToDate,
				parts: Vec::new(),
				finished: false,
			});
		}
		None
	}

	fn release(
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
		slot: Entity,
		params: &Self::Params,
		allowed_tick: DirtyState,
	) {
		let (mut slots, mut requester) = dyn_params.get::<StreamSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("StreamQuerySlot entity missing");
		let slot_data = &mut *slot_data;
		let mut cancelled_ranges = Vec::new();
		release_hold(&mut slot_data.active, params, allowed_tick, |latest, oldest| {
			cancelled_ranges.push((latest, oldest));
			requester.cancel(params, latest, oldest, slot);
		});
		let streams_by_key = &mut slot_data.streams_by_key;
		let finished = &mut slot_data.finished;
		for (latest, oldest) in cancelled_ranges {
			slot_data.in_flight.retain(|stream_id, g| {
				if &g.params == params && in_cancel_range(g.allowed_tick, latest, oldest) {
					streams_by_key.remove(&(g.params.clone(), g.allowed_tick));
					finished.retain(|id| id != stream_id);
					false
				} else {
					true
				}
			});
		}
	}

	fn drain_dirtied(
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
		slot: Entity,
	) -> Vec<(Self::Params, u64)> {
		let (mut slots, _) = dyn_params.get::<StreamSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("StreamQuerySlot entity missing");
		std::mem::take(&mut slot_data.dirtied)
	}

	fn drain_completed(
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
		slot: Entity,
	) -> Vec<(Self::Params, DirtyState, Self::Output)> {
		let (mut slots, mut requester) = dyn_params.get::<StreamSlotDynParam<DT>>();
		let mut slot_data = slots.get_mut(slot).expect("StreamQuerySlot entity missing");
		let slot_data = &mut *slot_data;
		let mut completed = Vec::new();
		for stream_id in std::mem::take(&mut slot_data.finished) {
			let Some(gathering) = slot_data.in_flight.remove(&stream_id) else { continue };
			let key = (gathering.params.clone(), gathering.allowed_tick);
			if slot_data.streams_by_key.get(&key) == Some(&stream_id) {
				slot_data.streams_by_key.remove(&key);
			}
			if gathering.min_dirty.satisfies(gathering.allowed_tick) {
				completed.push((gathering.params, gathering.min_dirty, gathering.parts));
			} else if slot_data.active.get(&gathering.params).is_some_and(|m| m.contains_key(&gathering.allowed_tick)) {
				let new_id = requester.request(Request::new(gathering.params.clone(), gathering.allowed_tick), slot);
				slot_data.streams_by_key.insert(key, new_id);
				slot_data.in_flight.insert(new_id, StreamGathering {
					params: gathering.params,
					allowed_tick: gathering.allowed_tick,
					min_dirty: DirtyState::UpToDate,
					parts: Vec::new(),
					finished: false,
				});
			}
		}
		completed
	}
}

fn release_hold<P: Eq + Hash>(
	active: &mut FxHashMap<P, FxHashMap<DirtyState, usize>>,
	params: &P,
	allowed_tick: DirtyState,
	mut cancel: impl FnMut(DirtyState, Option<u64>),
) {
	let Some(holds) = active.get_mut(params) else { return };
	let Some(count) = holds.get_mut(&allowed_tick) else { return };
	*count -= 1;
	if *count > 0 { return; }
	holds.remove(&allowed_tick);
	if holds.is_empty() {
		active.remove(params);
		cancel(DirtyState::UpToDate, None);
		return;
	}
	let held = holds.keys().copied();
	for (latest, oldest) in unheld_ranges(held, DirtyState::UpToDate, None) {
		if in_cancel_range(allowed_tick, latest, oldest) {
			cancel(latest, oldest);
		}
	}
}
