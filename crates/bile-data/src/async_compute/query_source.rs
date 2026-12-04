use std::{any::TypeId, hash::Hash};

use bevy::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{
	DirtyState,
	cancel_range::{in_cancel_range, unheld_ranges},
	dyn_system_params::DynSystemParams,
};

/// Key for [`DynSystemParams`] used by [`AsyncComputeNode`](super::AsyncComputeNode) query slots.
pub struct AsyncQueryParams;

#[derive(Resource, Default)]
struct RegisteredQuerySources(FxHashSet<TypeId>);

/// Marks a `QuerySource` type as registered once on `app`, returning `true` the first time.
pub fn mark_query_source_registered<T: 'static>(app: &mut App) -> bool {
	app.world_mut()
		.get_resource_or_init::<RegisteredQuerySources>()
		.0
		.insert(TypeId::of::<T>())
}

/// A transport-agnostic queryable source for async compute nodes.
///
/// Each query item in a node spawns its own slot entity, keeping node components
/// decoupled from specific Bile API types.
pub trait QuerySource: Send + Sync + 'static {
	type Params: Clone + Eq + Hash + Send + Sync + 'static;
	type Output: Clone + Send + Sync + 'static;

	fn register_and_spawn_slot(app: &mut App) -> Entity;

	/// Acquires a hold on `(params, allowed_tick)` for this slot and issues any upstream request.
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

	/// Drains completed responses for this slot.
	fn drain_completed(
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
		slot: Entity,
	) -> Vec<(Self::Params, DirtyState, Self::Output)>;
}

/// Shared refcount helper for releasing `(params, allowed_tick)` holds on a slot.
pub fn release_hold<P: Eq + Hash>(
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
