use std::{any::TypeId, hash::Hash, marker::PhantomData};

use bevy::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{
	DirtyState,
	cancel_range::{in_cancel_range, unheld_ranges},
	dyn_system_params::DynSystemParams,
};

/// Key for [`DynSystemParams`] used by async compute query slots of a specific [`NodeQuery`](super::NodeQuery).
pub struct NodeQueryParams<K: ?Sized + 'static>(PhantomData<fn(&K)>);

/// Legacy global key type retained only for API compatibility.
pub struct AsyncQueryParams;

#[derive(Resource, Default)]
struct RegisteredQuerySources(FxHashSet<(TypeId, TypeId)>);

/// Marks a `(scope, QuerySource)` pair as registered once on `app`, returning `true` the first time.
pub fn mark_query_source_registered<T: 'static>(app: &mut App) -> bool {
	mark_query_source_registered_for::<AsyncQueryParams, T>(app)
}

/// Marks a `QuerySource` type as registered once for `K` on `app`, returning `true` the first time.
pub fn mark_query_source_registered_for<K: ?Sized + 'static, T: 'static>(app: &mut App) -> bool {
	app.world_mut()
		.get_resource_or_init::<RegisteredQuerySources>()
		.0
		.insert((TypeId::of::<K>(), TypeId::of::<T>()))
}

/// A transport-agnostic queryable source for async compute nodes.
///
/// Each query item in a node spawns its own slot entity, keeping node components
/// decoupled from specific Bile API types.
pub trait QuerySource: Send + Sync + 'static {
	type Params: Clone + Eq + Hash + Send + Sync + 'static;
	type Output: Clone + Send + Sync + 'static;

	fn register_and_spawn_slot<K: ?Sized + 'static>(app: &mut App) -> Entity;

	/// Acquires a hold on `(params, allowed_tick)` for this slot and issues any upstream request.
	/// Returns `Some((output, dirty_state))` immediately if available synchronously.
	fn acquire<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		params: &Self::Params,
		allowed_tick: DirtyState,
	) -> Option<(Self::Output, DirtyState)>;

	/// Releases one hold on `(params, allowed_tick)` for this slot, cancelling upstream when unheld.
	fn release<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		params: &Self::Params,
		allowed_tick: DirtyState,
	);

	/// Drains newly reported dirty notifications for this slot (minimum clean tick per dependency param).
	fn drain_dirtied<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
	) -> FxHashMap<Self::Params, u64>;

	/// Drains completed responses for this slot, grouped by dependency param.
	fn drain_completed<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
	) -> FxHashMap<Self::Params, Vec<(DirtyState, Self::Output)>>;
}

/// Reverse-indexed dependency tracker mapping upstream dependency params `P` to downstream node keys `Out`.
///
/// Maintains exact refcounts per `(P, Out)` so overlapping runs/delivered deps and multi-item `Vec` queries
/// balance in `O(1)` amortized per edge without scanning all node entries.
pub struct SingleDepTracker<P: Eq + Hash + Clone, Out: Eq + Hash + Clone> {
	waiting: FxHashMap<P, FxHashMap<Out, usize>>,
	// Tracks `(active_run_count, delivered_count)` separately so dirty notifications distinguish
	// dependencies only used by an active run from already-delivered output dependencies.
	held: FxHashMap<P, FxHashMap<Out, (usize, usize)>>,
}

impl<P: Eq + Hash + Clone, Out: Eq + Hash + Clone> Default for SingleDepTracker<P, Out> {
	fn default() -> Self {
		Self {
			waiting: FxHashMap::default(),
			held: FxHashMap::default(),
		}
	}
}

impl<P: Eq + Hash + Clone, Out: Eq + Hash + Clone> SingleDepTracker<P, Out> {
	pub fn track_waiting(&mut self, p: &P, out: &Out) {
		let waiters = self.waiting.entry(p.clone()).or_default();
		*waiters.entry(out.clone()).or_default() += 1;
	}

	pub fn untrack_waiting_n(&mut self, p: &P, out: &Out, n: usize) {
		if n == 0 { return; }
		let Some(waiters) = self.waiting.get_mut(p) else { return };
		if let Some(count) = waiters.get_mut(out) {
			if *count <= n {
				waiters.remove(out);
			} else {
				*count -= n;
			}
		}
		if waiters.is_empty() {
			self.waiting.remove(p);
		}
	}

	pub fn untrack_waiting(&mut self, p: &P, out: &Out) {
		self.untrack_waiting_n(p, out, 1);
	}

	pub fn track_held(&mut self, p: &P, out: &Out, delivered: bool) {
		let holders = self.held.entry(p.clone()).or_default();
		let counts = holders.entry(out.clone()).or_default();
		if delivered {
			counts.1 += 1;
		} else {
			counts.0 += 1;
		}
	}

	pub fn untrack_held(&mut self, p: &P, out: &Out, delivered: bool) {
		let Some(holders) = self.held.get_mut(p) else { return };
		if let Some(counts) = holders.get_mut(out) {
			if delivered {
				counts.1 = counts.1.saturating_sub(1);
			} else {
				counts.0 = counts.0.saturating_sub(1);
			}
			if *counts == (0, 0) {
				holders.remove(out);
			}
		}
		if holders.is_empty() {
			self.held.remove(p);
		}
	}

	pub fn promote_held(&mut self, p: &P, out: &Out) {
		let Some(holders) = self.held.get_mut(p) else {
			self.track_held(p, out, true);
			return;
		};
		let counts = holders.entry(out.clone()).or_default();
		counts.0 = counts.0.saturating_sub(1);
		counts.1 += 1;
	}

	pub fn for_each_waiting_completed<V>(
		&self,
		completed: &FxHashMap<P, V>,
		mut f: impl FnMut(&Out),
	) {
		if self.waiting.is_empty() || completed.is_empty() { return; }
		if completed.len() <= self.waiting.len() {
			for p in completed.keys() {
				if let Some(waiters) = self.waiting.get(p) {
					for out in waiters.keys() {
						f(out);
					}
				}
			}
		} else {
			for (p, waiters) in &self.waiting {
				if completed.contains_key(p) {
					for out in waiters.keys() {
						f(out);
					}
				}
			}
		}
	}

	pub fn for_each_held_dirtied(
		&self,
		dirtied: &FxHashMap<P, u64>,
		mut f: impl FnMut(&Out, u64, bool, bool),
	) {
		if self.held.is_empty() || dirtied.is_empty() { return; }
		if dirtied.len() <= self.held.len() {
			for (p, &tick) in dirtied {
				if let Some(holders) = self.held.get(p) {
					for (out, &(active, delivered)) in holders {
						f(out, tick, active > 0, delivered > 0);
					}
				}
			}
		} else {
			for (p, holders) in &self.held {
				if let Some(&tick) = dirtied.get(p) {
					for (out, &(active, delivered)) in holders {
						f(out, tick, active > 0, delivered > 0);
					}
				}
			}
		}
	}
}

/// Folds a slot's raw dirty notifications into the minimum clean tick per parameter.
pub fn drain_dirtied_map<P: Eq + Hash>(dirtied: &mut Vec<(P, u64)>) -> FxHashMap<P, u64> {
	if dirtied.is_empty() { return FxHashMap::default(); }
	let drained = std::mem::take(dirtied);
	let mut out = FxHashMap::with_capacity_and_hasher(drained.len(), Default::default());
	for (params, tick) in drained {
		out.entry(params)
			.and_modify(|prev: &mut u64| *prev = (*prev).min(tick))
			.or_insert(tick);
	}
	out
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
