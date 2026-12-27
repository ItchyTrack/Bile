use std::{any::TypeId, hash::Hash, marker::PhantomData};

use bevy::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use small_map::FxSmallMap;
use smallvec::SmallVec;

use crate::{
	ArenaId, DirtyState, ParamId, cancel_range::{for_each_unheld_range, in_cancel_range}, dyn_system_params::DynSystemParams, id::IdMap, setup::DirtiedTick,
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
	/// Returns `(param_id, Some((output, dirty_state)))` per entry where available synchronously.
	fn acquire<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		requests: &[(&Self::Params, DirtyState)],
	) -> SmallVec<[(ParamId, Option<(Self::Output, DirtyState)>); 1]>;

	/// Releases holds on `(param_id, allowed_tick)` for this slot, cancelling upstream in bulk when unheld.
	fn release<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		releases: &[(ParamId, DirtyState)],
	);

	/// Drains newly reported dirty notifications for this slot (first dirtied tick per dependency `ParamId`).
	fn drain_dirtied<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		out: &mut FxHashMap<ParamId, DirtiedTick>,
	);

	/// Drains completed responses for this slot into `out`.
	fn drain_completed<K: ?Sized + 'static>(
		dyn_params: &mut DynSystemParams<K>,
		slot: Entity,
		out: &mut CompletedBatch<ParamId, Self::Output>,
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

#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct DepCounts {
	waiting: u32,
	active: u32,
	delivered: u32,
}

impl DepCounts {
	#[inline]
	fn is_empty(self) -> bool {
		self.waiting == 0 && self.active == 0 && self.delivered == 0
	}
}

/// Reverse-indexed dependency tracker mapping upstream dependency key `P` to downstream node keys `Out`.
///
/// Maintains exact refcounts per `(P, Out)` in a single table so overlapping runs/delivered deps and multi-item
/// queries balance in `O(1)` amortized per edge without scanning all node entries.
pub struct SingleDepTracker<P: Eq + Hash + Clone, Out: Eq + Hash + Clone> {
	edges: FxHashMap<P, FxSmallMap<2, Out, DepCounts>>,
}

impl<P: Eq + Hash + Clone, Out: Eq + Hash + Clone> Default for SingleDepTracker<P, Out> {
	fn default() -> Self {
		Self {
			edges: FxHashMap::default(),
		}
	}
}

impl<P: Eq + Hash + Clone, Out: Eq + Hash + Clone> SingleDepTracker<P, Out> {
	pub fn track_waiting(&mut self, p: &P, out: &Out) {
		let map = self.edges.entry(p.clone()).or_default();
		if let Some(counts) = map.get_mut(out) {
			counts.waiting += 1;
		} else {
			map.insert(out.clone(), DepCounts { waiting: 1, active: 0, delivered: 0 });
		}
	}

	pub fn untrack_waiting_n(&mut self, p: &P, out: &Out, n: usize) {
		if n == 0 { return; }
		let Some(map) = self.edges.get_mut(p) else { return };
		if let Some(counts) = map.get_mut(out) {
			counts.waiting = counts.waiting.saturating_sub(n as u32);
			if counts.is_empty() {
				map.remove(out);
			}
		}
		if map.is_empty() {
			self.edges.remove(p);
		}
	}

	pub fn untrack_waiting(&mut self, p: &P, out: &Out) {
		self.untrack_waiting_n(p, out, 1);
	}

	pub fn track_held(&mut self, p: &P, out: &Out, delivered: bool) {
		let map = self.edges.entry(p.clone()).or_default();
		if let Some(counts) = map.get_mut(out) {
			if delivered {
				counts.delivered += 1;
			} else {
				counts.active += 1;
			}
		} else {
			map.insert(
				out.clone(),
				if delivered {
					DepCounts { waiting: 0, active: 0, delivered: 1 }
				} else {
					DepCounts { waiting: 0, active: 1, delivered: 0 }
				},
			);
		}
	}

	pub fn untrack_held(&mut self, p: &P, out: &Out, delivered: bool) {
		let Some(map) = self.edges.get_mut(p) else { return };
		if let Some(counts) = map.get_mut(out) {
			if delivered {
				counts.delivered = counts.delivered.saturating_sub(1);
			} else {
				counts.active = counts.active.saturating_sub(1);
			}
			if counts.is_empty() {
				map.remove(out);
			}
		}
		if map.is_empty() {
			self.edges.remove(p);
		}
	}

	pub fn promote_held(&mut self, p: &P, out: &Out) {
		let map = self.edges.entry(p.clone()).or_default();
		if let Some(counts) = map.get_mut(out) {
			counts.active = counts.active.saturating_sub(1);
			counts.delivered += 1;
		} else {
			map.insert(out.clone(), DepCounts { waiting: 0, active: 0, delivered: 1 });
		}
	}

	pub fn for_each_waiting_completed<V>(
		&self,
		completed: &CompletedBatch<P, V>,
		mut f: impl FnMut(&Out),
	) {
		if self.edges.is_empty() || completed.is_empty() { return; }
		if completed.len() <= self.edges.len() {
			for p in completed.keys() {
				if let Some(map) = self.edges.get(p) {
					for (out, counts) in map.iter() {
						if counts.waiting > 0 {
							f(out);
						}
					}
				}
			}
		} else {
			for (p, map) in &self.edges {
				if completed.contains_key(p) {
					for (out, counts) in map.iter() {
						if counts.waiting > 0 {
							f(out);
						}
					}
				}
			}
		}
	}

	pub fn for_each_held_dirtied(
		&self,
		dirtied: &FxHashMap<P, DirtiedTick>,
		mut f: impl FnMut(&Out, DirtiedTick, bool, bool),
	) {
		if self.edges.is_empty() || dirtied.is_empty() { return; }
		if dirtied.len() <= self.edges.len() {
			for (p, &tick) in dirtied {
				if let Some(map) = self.edges.get(p) {
					for (out, counts) in map.iter() {
						if counts.active > 0 || counts.delivered > 0 {
							f(out, tick, counts.active > 0, counts.delivered > 0);
						}
					}
				}
			}
		} else {
			for (p, map) in &self.edges {
				if let Some(&tick) = dirtied.get(p) {
					for (out, counts) in map.iter() {
						if counts.active > 0 || counts.delivered > 0 {
							f(out, tick, counts.active > 0, counts.delivered > 0);
						}
					}
				}
			}
		}
	}
}

/// Records the first dirtied tick per dirtied parameter in a slot's buffer.
pub fn record_dirtied<P: Eq + Hash + Clone>(
	dirtied: &mut FxHashMap<P, DirtiedTick>,
	params: &P,
	dirtied_tick: DirtiedTick,
) {
	if let Some(prev) = dirtied.get_mut(params) {
		*prev = (*prev).min(dirtied_tick);
	} else {
		dirtied.insert(params.clone(), dirtied_tick);
	}
}

fn release_hold_ticks(
	holds: &mut FxSmallMap<2, DirtyState, usize>,
	allowed_tick: DirtyState,
	mut cancel: impl FnMut(DirtyState, Option<DirtiedTick>),
) -> bool {
	let Some(count) = holds.get_mut(&allowed_tick) else { return false };
	*count -= 1;
	if *count > 0 { return false; }
	holds.remove(&allowed_tick);
	if holds.is_empty() {
		cancel(DirtyState::UpToDate, None);
		return true;
	}
	let held = holds.iter().map(|(&tick, _)| tick);
	for_each_unheld_range(held, DirtyState::UpToDate, None, |latest, oldest| {
		if in_cancel_range(allowed_tick, latest, oldest) {
			cancel(latest, oldest);
		}
	});
	false
}

/// Shared refcount helper for releasing `(param_id, allowed_tick)` holds on a slot.
pub fn release_hold<P: Eq + Hash>(
	active: &mut FxHashMap<P, FxSmallMap<2, DirtyState, usize>>,
	params: &P,
	allowed_tick: DirtyState,
	cancel: impl FnMut(DirtyState, Option<DirtiedTick>),
) {
	let Some(holds) = active.get_mut(params) else { return };
	if release_hold_ticks(holds, allowed_tick, cancel) {
		active.remove(params);
	}
}

/// Shared refcount helper for releasing `(id, allowed_tick)` holds stored in an [`IdMap`].
pub fn release_hold_id<Id: ArenaId>(
	active: &mut IdMap<Id, FxSmallMap<2, DirtyState, usize>>,
	id: Id,
	allowed_tick: DirtyState,
	cancel: impl FnMut(DirtyState, Option<DirtiedTick>),
) {
	let Some(holds) = active.get_mut(id) else { return };
	if release_hold_ticks(holds, allowed_tick, cancel) {
		active.remove(id);
	}
}
