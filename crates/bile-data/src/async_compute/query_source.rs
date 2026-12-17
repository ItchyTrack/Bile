use std::{any::TypeId, hash::Hash, marker::PhantomData};

use bevy::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::{
	DirtyState,
	cancel_range::{for_each_unheld_range, in_cancel_range},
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

	/// Acquires holds on `(params, allowed_tick)` for this slot and issues any upstream requests in bulk.
	/// Returns `Some((output, dirty_state))` per entry where available synchronously.
	fn acquire<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		requests: &[(&Self::Params, DirtyState)],
	) -> SmallVec<[Option<(Self::Output, DirtyState)>; 1]>;

	/// Releases holds on `(params, allowed_tick)` for this slot, cancelling upstream in bulk when unheld.
	fn release<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		releases: &[(&Self::Params, DirtyState)],
	);

	/// Drains newly reported dirty notifications for this slot (minimum clean tick per dependency param).
	fn drain_dirtied<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		out: &mut FxHashMap<Self::Params, u64>,
	);

	/// Drains completed responses for this slot into `out`.
	fn drain_completed<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		out: &mut CompletedBatch<Self::Params, Self::Output>,
	);
}

/// Reusable flat batch of completed query responses grouped by param key without per-key `Vec` allocations.
pub struct CompletedBatch<P, Out> {
	items: Vec<(DirtyState, Out, Option<usize>)>,
	latest_by_param: FxHashMap<P, usize>,
}

impl<P, Out> Default for CompletedBatch<P, Out> {
	fn default() -> Self {
		Self {
			items: Vec::new(),
			latest_by_param: FxHashMap::default(),
		}
	}
}

impl<P: Eq + Hash, Out> CompletedBatch<P, Out> {
	pub fn clear(&mut self) {
		self.items.clear();
		self.latest_by_param.clear();
	}

	pub fn is_empty(&self) -> bool {
		self.latest_by_param.is_empty()
	}

	pub fn len(&self) -> usize {
		self.latest_by_param.len()
	}

	pub fn push(&mut self, params: P, dirty_state: DirtyState, output: Out) {
		let idx = self.items.len();
		let prev = self.latest_by_param.insert(params, idx);
		self.items.push((dirty_state, output, prev));
	}

	pub fn push_ref(&mut self, params: &P, dirty_state: DirtyState, output: Out)
	where
		P: Clone,
	{
		let idx = self.items.len();
		if let Some(head) = self.latest_by_param.get_mut(params) {
			let prev = *head;
			*head = idx;
			self.items.push((dirty_state, output, Some(prev)));
		} else {
			self.latest_by_param.insert(params.clone(), idx);
			self.items.push((dirty_state, output, None));
		}
	}

	pub fn contains_key(&self, params: &P) -> bool {
		self.latest_by_param.contains_key(params)
	}

	pub fn keys(&self) -> impl Iterator<Item = &P> {
		self.latest_by_param.keys()
	}

	pub fn iter_heads(&self) -> impl Iterator<Item = (&P, usize)> {
		self.latest_by_param.iter().map(|(p, &head)| (p, head))
	}

	pub fn head(&self, params: &P) -> Option<usize> {
		self.latest_by_param.get(params).copied()
	}

	/// Finds the newest completed item for `params` satisfying `allowed_tick`.
	pub fn find_satisfying(&self, params: &P, allowed_tick: DirtyState) -> Option<(DirtyState, &Out)> {
		let head = *self.latest_by_param.get(params)?;
		self.find_satisfying_from(head, allowed_tick)
	}

	/// Finds the newest completed item reachable from `head` satisfying `allowed_tick`.
	pub fn find_satisfying_from(&self, mut idx: usize, allowed_tick: DirtyState) -> Option<(DirtyState, &Out)> {
		loop {
			let (ds, out, prev) = &self.items[idx];
			if ds.satisfies(allowed_tick) {
				return Some((*ds, out));
			}
			idx = (*prev)?;
		}
	}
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
		completed: &CompletedBatch<P, V>,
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

/// Records the minimum clean tick per dirtied parameter in a slot's buffer.
pub fn record_dirtied<P: Eq + Hash + Clone>(
	dirtied: &mut FxHashMap<P, u64>,
	params: &P,
	last_clean_tick: u64,
) {
	if let Some(prev) = dirtied.get_mut(params) {
		*prev = (*prev).min(last_clean_tick);
	} else {
		dirtied.insert(params.clone(), last_clean_tick);
	}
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
	for_each_unheld_range(held, DirtyState::UpToDate, None, |latest, oldest| {
		if in_cancel_range(allowed_tick, latest, oldest) {
			cancel(latest, oldest);
		}
	});
}
