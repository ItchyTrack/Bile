use std::{
	hash::Hash,
	marker::PhantomData,
	pin::Pin,
	sync::{Arc, Mutex},
	task::{Context, Poll, Waker},
};

use bevy::prelude::*;
use rustc_hash::FxHashMap;

use crate::{DirtyState, dyn_system_params::DynSystemParams};
use super::query_source::{CompletedBatch, QuerySource, SingleDepTracker};

// ============================ QueryBatch (for Before<B>) ============================

/// A composable query batch resolved *before* compute starts, via [`Before<B>`].
pub trait QueryBatch: Send + Sync + 'static {
	const SLOT_COUNT: usize;
	type Params: Clone + Send + Sync + 'static;
	type Output: Send + Sync + 'static;
	type State: Send + Sync + 'static;
	type HeldDeps: Send + Sync + 'static;
	type Completed: Default + Send + 'static;
	type Dirtied: Default + Send + 'static;
	type Tracker<Out: Eq + Hash + Clone + Send + Sync + 'static>: Default + Send + Sync + 'static;

	fn register_and_spawn_slots<K: ?Sized + 'static>(app: &mut App, slots: &mut Vec<Entity>);

	fn drain_dirtied<K: ?Sized + 'static>(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
		out: &mut Self::Dirtied,
	);

	fn drain_completed<K: ?Sized + 'static>(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
		out: &mut Self::Completed,
	);

	fn begin<K: ?Sized + 'static>(
		params: Self::Params,
		allowed_tick: DirtyState,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
	) -> (Self::State, Self::HeldDeps);

	fn advance<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		state: &mut Self::State,
		allowed_tick: DirtyState,
		completed: &Self::Completed,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	);

	fn is_ready(state: &Self::State) -> bool;

	fn take_output(state: Self::State) -> (Self::Output, DirtyState);

	fn track_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		state: &Self::State,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	);

	fn untrack_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		state: &Self::State,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	);

	fn track_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		delivered: bool,
		tracker: &mut Self::Tracker<Out>,
	);

	fn untrack_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		delivered: bool,
		tracker: &mut Self::Tracker<Out>,
	);

	fn promote_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	);

	fn collect_waiting_completed<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		completed: &Self::Completed,
		tracker: &Self::Tracker<Out>,
		on_ready: &mut impl FnMut(&Out),
	);

	fn collect_dirtied<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		dirtied: &Self::Dirtied,
		tracker: &Self::Tracker<Out>,
		on_entry: &mut impl FnMut(&Out, u64, bool, bool),
	);

	fn release<K: ?Sized + 'static>(
		deps: Self::HeldDeps,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
	);
}

pub struct SingleBatchState<S: QuerySource> {
	params: S::Params,
	result: Option<(S::Output, DirtyState)>,
}

impl<S: QuerySource> QueryBatch for S {
	const SLOT_COUNT: usize = 1;
	type Params = S::Params;
	type Output = S::Output;
	type State = SingleBatchState<S>;
	type HeldDeps = (S::Params, DirtyState);
	type Completed = CompletedBatch<S::Params, S::Output>;
	type Dirtied = FxHashMap<S::Params, u64>;
	type Tracker<Out: Eq + Hash + Clone + Send + Sync + 'static> = SingleDepTracker<S::Params, Out>;

	fn register_and_spawn_slots<K: ?Sized + 'static>(app: &mut App, slots: &mut Vec<Entity>) {
		slots.push(S::register_and_spawn_slot::<K>(app));
	}

	fn drain_dirtied<K: ?Sized + 'static>(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
		out: &mut Self::Dirtied,
	) {
		let slot = slots[*cursor];
		*cursor += 1;
		S::drain_dirtied(dyn_params, slot, out);
	}

	fn drain_completed<K: ?Sized + 'static>(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
		out: &mut Self::Completed,
	) {
		let slot = slots[*cursor];
		*cursor += 1;
		S::drain_completed(dyn_params, slot, out);
	}

	fn begin<K: ?Sized + 'static>(
		params: Self::Params,
		allowed_tick: DirtyState,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
	) -> (Self::State, Self::HeldDeps) {
		let slot = slots[*cursor];
		*cursor += 1;
		let immediate = S::acquire(dyn_params, slot, &params, allowed_tick)
			.filter(|(_, dirty_state)| dirty_state.satisfies(allowed_tick));
		let held = (params.clone(), allowed_tick);
		(SingleBatchState { params, result: immediate }, held)
	}

	fn advance<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		state: &mut Self::State,
		allowed_tick: DirtyState,
		completed: &Self::Completed,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		if state.result.is_some() { return; }
		if let Some((dirty_state, output)) = completed.find_satisfying(&state.params, allowed_tick) {
			state.result = Some((output.clone(), dirty_state));
			tracker.untrack_waiting(&state.params, out_params);
		}
	}

	fn is_ready(state: &Self::State) -> bool {
		state.result.is_some()
	}

	fn take_output(state: Self::State) -> (Self::Output, DirtyState) {
		state.result.expect("QueryBatch::take_output called before ready")
	}

	fn track_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		state: &Self::State,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		if state.result.is_none() {
			tracker.track_waiting(&state.params, out_params);
		}
	}

	fn untrack_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		state: &Self::State,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		if state.result.is_none() {
			tracker.untrack_waiting(&state.params, out_params);
		}
	}

	fn track_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		(params, _): &Self::HeldDeps,
		out_params: &Out,
		delivered: bool,
		tracker: &mut Self::Tracker<Out>,
	) {
		tracker.track_held(params, out_params, delivered);
	}

	fn untrack_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		(params, _): &Self::HeldDeps,
		out_params: &Out,
		delivered: bool,
		tracker: &mut Self::Tracker<Out>,
	) {
		tracker.untrack_held(params, out_params, delivered);
	}

	fn promote_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		(params, _): &Self::HeldDeps,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		tracker.promote_held(params, out_params);
	}

	fn collect_waiting_completed<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		completed: &Self::Completed,
		tracker: &Self::Tracker<Out>,
		on_ready: &mut impl FnMut(&Out),
	) {
		tracker.for_each_waiting_completed(completed, on_ready);
	}

	fn collect_dirtied<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		dirtied: &Self::Dirtied,
		tracker: &Self::Tracker<Out>,
		on_entry: &mut impl FnMut(&Out, u64, bool, bool),
	) {
		tracker.for_each_held_dirtied(dirtied, on_entry);
	}

	fn release<K: ?Sized + 'static>(
		(params, allowed_tick): Self::HeldDeps,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
	) {
		let slot = slots[*cursor];
		*cursor += 1;
		S::release(dyn_params, slot, &params, allowed_tick);
	}
}

impl<B: QueryBatch> QueryBatch for Option<B> {
	const SLOT_COUNT: usize = B::SLOT_COUNT;
	type Params = Option<B::Params>;
	type Output = Option<B::Output>;
	type State = Option<B::State>;
	type HeldDeps = Option<B::HeldDeps>;
	type Completed = B::Completed;
	type Dirtied = B::Dirtied;
	type Tracker<Out: Eq + Hash + Clone + Send + Sync + 'static> = B::Tracker<Out>;

	fn register_and_spawn_slots<K: ?Sized + 'static>(app: &mut App, slots: &mut Vec<Entity>) {
		B::register_and_spawn_slots::<K>(app, slots);
	}

	fn drain_dirtied<K: ?Sized + 'static>(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
		out: &mut Self::Dirtied,
	) {
		B::drain_dirtied(slots, cursor, dyn_params, out);
	}

	fn drain_completed<K: ?Sized + 'static>(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
		out: &mut Self::Completed,
	) {
		B::drain_completed(slots, cursor, dyn_params, out);
	}

	fn begin<K: ?Sized + 'static>(
		params: Self::Params,
		allowed_tick: DirtyState,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
	) -> (Self::State, Self::HeldDeps) {
		let start = *cursor;
		*cursor = start + B::SLOT_COUNT;
		match params {
			Some(p) => {
				let mut c = start;
				let (state, deps) = B::begin(p, allowed_tick, slots, &mut c, dyn_params);
				(Some(state), Some(deps))
			}
			None => (None, None),
		}
	}

	fn advance<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		state: &mut Self::State,
		allowed_tick: DirtyState,
		completed: &Self::Completed,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		if let Some(state) = state {
			B::advance(state, allowed_tick, completed, out_params, tracker);
		}
	}

	fn is_ready(state: &Self::State) -> bool {
		state.as_ref().is_none_or(B::is_ready)
	}

	fn take_output(state: Self::State) -> (Self::Output, DirtyState) {
		match state {
			Some(s) => {
				let (out, dirty) = B::take_output(s);
				(Some(out), dirty)
			}
			None => (None, DirtyState::UpToDate),
		}
	}

	fn track_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		state: &Self::State,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		if let Some(s) = state {
			B::track_waiting(s, out_params, tracker);
		}
	}

	fn untrack_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		state: &Self::State,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		if let Some(s) = state {
			B::untrack_waiting(s, out_params, tracker);
		}
	}

	fn track_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		delivered: bool,
		tracker: &mut Self::Tracker<Out>,
	) {
		if let Some(d) = deps {
			B::track_held(d, out_params, delivered, tracker);
		}
	}

	fn untrack_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		delivered: bool,
		tracker: &mut Self::Tracker<Out>,
	) {
		if let Some(d) = deps {
			B::untrack_held(d, out_params, delivered, tracker);
		}
	}

	fn promote_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		if let Some(d) = deps {
			B::promote_held(d, out_params, tracker);
		}
	}

	fn collect_waiting_completed<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		completed: &Self::Completed,
		tracker: &Self::Tracker<Out>,
		on_ready: &mut impl FnMut(&Out),
	) {
		B::collect_waiting_completed(completed, tracker, on_ready);
	}

	fn collect_dirtied<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		dirtied: &Self::Dirtied,
		tracker: &Self::Tracker<Out>,
		on_entry: &mut impl FnMut(&Out, u64, bool, bool),
	) {
		B::collect_dirtied(dirtied, tracker, on_entry);
	}

	fn release<K: ?Sized + 'static>(
		deps: Self::HeldDeps,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
	) {
		let start = *cursor;
		*cursor = start + B::SLOT_COUNT;
		if let Some(d) = deps {
			let mut c = start;
			B::release(d, slots, &mut c, dyn_params);
		}
	}
}

impl<B: QueryBatch> QueryBatch for Vec<B> {
	const SLOT_COUNT: usize = B::SLOT_COUNT;
	type Params = Vec<B::Params>;
	type Output = Vec<B::Output>;
	type State = Vec<B::State>;
	type HeldDeps = Vec<B::HeldDeps>;
	type Completed = B::Completed;
	type Dirtied = B::Dirtied;
	type Tracker<Out: Eq + Hash + Clone + Send + Sync + 'static> = B::Tracker<Out>;

	fn register_and_spawn_slots<K: ?Sized + 'static>(app: &mut App, slots: &mut Vec<Entity>) {
		B::register_and_spawn_slots::<K>(app, slots);
	}

	fn drain_dirtied<K: ?Sized + 'static>(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
		out: &mut Self::Dirtied,
	) {
		B::drain_dirtied(slots, cursor, dyn_params, out);
	}

	fn drain_completed<K: ?Sized + 'static>(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
		out: &mut Self::Completed,
	) {
		B::drain_completed(slots, cursor, dyn_params, out);
	}

	fn begin<K: ?Sized + 'static>(
		params: Self::Params,
		allowed_tick: DirtyState,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
	) -> (Self::State, Self::HeldDeps) {
		let start = *cursor;
		*cursor = start + B::SLOT_COUNT;
		let mut states = Vec::with_capacity(params.len());
		let mut deps = Vec::with_capacity(params.len());
		for p in params {
			let mut c = start;
			let (s, d) = B::begin(p, allowed_tick, slots, &mut c, dyn_params);
			states.push(s);
			deps.push(d);
		}
		(states, deps)
	}

	fn advance<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		state: &mut Self::State,
		allowed_tick: DirtyState,
		completed: &Self::Completed,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		for item in state.iter_mut() {
			B::advance(item, allowed_tick, completed, out_params, tracker);
		}
	}

	fn is_ready(state: &Self::State) -> bool {
		state.iter().all(B::is_ready)
	}

	fn take_output(state: Self::State) -> (Self::Output, DirtyState) {
		let mut min_dirty = DirtyState::UpToDate;
		let mut outputs = Vec::with_capacity(state.len());
		for item in state {
			let (out, dirty) = B::take_output(item);
			min_dirty = min_dirty.min(dirty);
			outputs.push(out);
		}
		(outputs, min_dirty)
	}

	fn track_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		state: &Self::State,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		for item in state {
			B::track_waiting(item, out_params, tracker);
		}
	}

	fn untrack_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		state: &Self::State,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		for item in state {
			B::untrack_waiting(item, out_params, tracker);
		}
	}

	fn track_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		delivered: bool,
		tracker: &mut Self::Tracker<Out>,
	) {
		for d in deps {
			B::track_held(d, out_params, delivered, tracker);
		}
	}

	fn untrack_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		delivered: bool,
		tracker: &mut Self::Tracker<Out>,
	) {
		for d in deps {
			B::untrack_held(d, out_params, delivered, tracker);
		}
	}

	fn promote_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		for d in deps {
			B::promote_held(d, out_params, tracker);
		}
	}

	fn collect_waiting_completed<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		completed: &Self::Completed,
		tracker: &Self::Tracker<Out>,
		on_ready: &mut impl FnMut(&Out),
	) {
		B::collect_waiting_completed(completed, tracker, on_ready);
	}

	fn collect_dirtied<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		dirtied: &Self::Dirtied,
		tracker: &Self::Tracker<Out>,
		on_entry: &mut impl FnMut(&Out, u64, bool, bool),
	) {
		B::collect_dirtied(dirtied, tracker, on_entry);
	}

	fn release<K: ?Sized + 'static>(
		deps: Self::HeldDeps,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
	) {
		let start = *cursor;
		*cursor = start + B::SLOT_COUNT;
		for d in deps {
			let mut c = start;
			B::release(d, slots, &mut c, dyn_params);
		}
	}
}

// ============================ During Handle & Future ============================

struct PendingDuringCall<S: QuerySource> {
	call_id: u64,
	params: S::Params,
	allowed_tick: DirtyState,
	waker: Waker,
}

struct WaitingDuringCall<S: QuerySource> {
	params: S::Params,
	allowed_tick: DirtyState,
	waker: Waker,
}

struct DuringSharedInner<S: QuerySource> {
	next_call_id: u64,
	outgoing: Vec<PendingDuringCall<S>>,
	cancelled: Vec<u64>,
	results: FxHashMap<u64, S::Output>,
	wakers: FxHashMap<u64, Waker>,
	run_id: u64,
	inbox: Arc<Mutex<Vec<u64>>>,
	inbox_queued: bool,
}

impl<S: QuerySource> DuringSharedInner<S> {
	fn new(run_id: u64, inbox: Arc<Mutex<Vec<u64>>>) -> Self {
		Self {
			next_call_id: 0,
			outgoing: Vec::new(),
			cancelled: Vec::new(),
			results: FxHashMap::default(),
			wakers: FxHashMap::default(),
			run_id,
			inbox,
			inbox_queued: false,
		}
	}

	fn notify_inbox(&mut self) {
		if !self.inbox_queued {
			self.inbox_queued = true;
			self.inbox.lock().unwrap().push(self.run_id);
		}
	}
}

/// Async query handle passed into compute for a [`During<S>`] query item.
pub struct DuringQuery<S: QuerySource> {
	shared: Arc<Mutex<DuringSharedInner<S>>>,
	default_allowed_tick: DirtyState,
}

impl<S: QuerySource> Clone for DuringQuery<S> {
	fn clone(&self) -> Self {
		Self {
			shared: self.shared.clone(),
			default_allowed_tick: self.default_allowed_tick,
		}
	}
}

impl<S: QuerySource> DuringQuery<S> {
	/// Queries `S` with the node request's `allowed_tick`.
	pub fn query(&self, params: S::Params) -> DuringFuture<S> {
		self.query_with(params, self.default_allowed_tick)
	}

	/// Queries `S` with an explicit `allowed_tick`.
	pub fn query_with(&self, params: S::Params, allowed_tick: DirtyState) -> DuringFuture<S> {
		DuringFuture {
			shared: self.shared.clone(),
			params: Some(params),
			allowed_tick,
			call_id: None,
			completed: false,
		}
	}
}

/// Future returned by [`DuringQuery::query`] / [`DuringQuery::query_with`].
pub struct DuringFuture<S: QuerySource> {
	shared: Arc<Mutex<DuringSharedInner<S>>>,
	params: Option<S::Params>,
	allowed_tick: DirtyState,
	call_id: Option<u64>,
	completed: bool,
}

impl<S: QuerySource> Unpin for DuringFuture<S> {}

impl<S: QuerySource> std::future::Future for DuringFuture<S> {
	type Output = S::Output;

	fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
		let this = &mut *self;
		let mut inner = this.shared.lock().unwrap();
		if let Some(call_id) = this.call_id {
			if let Some(output) = inner.results.remove(&call_id) {
				this.completed = true;
				return Poll::Ready(output);
			}
			inner.wakers.insert(call_id, cx.waker().clone());
			return Poll::Pending;
		}
		let call_id = inner.next_call_id;
		inner.next_call_id += 1;
		let params = this.params.take().expect("DuringFuture polled after completion");
		inner.outgoing.push(PendingDuringCall {
			call_id,
			params,
			allowed_tick: this.allowed_tick,
			waker: cx.waker().clone(),
		});
		inner.notify_inbox();
		this.call_id = Some(call_id);
		Poll::Pending
	}
}

impl<S: QuerySource> Drop for DuringFuture<S> {
	fn drop(&mut self) {
		if !self.completed && let Some(call_id) = self.call_id {
			let mut inner = self.shared.lock().unwrap();
			inner.results.remove(&call_id);
			inner.wakers.remove(&call_id);
			inner.cancelled.push(call_id);
			inner.notify_inbox();
		}
	}
}

pub struct DuringRunState<S: QuerySource> {
	shared: Arc<Mutex<DuringSharedInner<S>>>,
	waiting: FxHashMap<u64, WaitingDuringCall<S>>,
	waiting_by_params: FxHashMap<S::Params, Vec<u64>>,
	outgoing_buf: Vec<PendingDuringCall<S>>,
	cancelled_buf: Vec<u64>,
	ready_buf: Vec<(u64, S::Output, Waker)>,
	resolved_buf: Vec<(u64, S::Output, DirtyState)>,
	wake_buf: Vec<Waker>,
}

fn resolve_during_ids<S: QuerySource>(
	waiting: &FxHashMap<u64, WaitingDuringCall<S>>,
	ids: &[u64],
	completed: &CompletedBatch<S::Params, S::Output>,
	head: usize,
	resolved: &mut Vec<(u64, S::Output, DirtyState)>,
) {
	for &call_id in ids {
		let wait = &waiting[&call_id];
		if let Some((dirty_state, output)) = completed.find_satisfying_from(head, wait.allowed_tick) {
			resolved.push((call_id, output.clone(), dirty_state));
		}
	}
}

fn remove_waiting_by_param<P: Eq + Hash>(
	waiting_by_params: &mut FxHashMap<P, Vec<u64>>,
	params: &P,
	call_id: u64,
) {
	if let Some(ids) = waiting_by_params.get_mut(params) {
		if let Some(pos) = ids.iter().position(|&id| id == call_id) {
			ids.swap_remove(pos);
		}
		if ids.is_empty() {
			waiting_by_params.remove(params);
		}
	}
}

impl<S: QuerySource> DuringRunState<S> {
	fn new(run_id: u64, inbox: Arc<Mutex<Vec<u64>>>) -> Self {
		Self {
			shared: Arc::new(Mutex::new(DuringSharedInner::new(run_id, inbox))),
			waiting: FxHashMap::default(),
			waiting_by_params: FxHashMap::default(),
			outgoing_buf: Vec::new(),
			cancelled_buf: Vec::new(),
			ready_buf: Vec::new(),
			resolved_buf: Vec::new(),
			wake_buf: Vec::new(),
		}
	}
}

// ============================ NodeQuery & Wrappers ============================

/// Queries that run *before* compute starts, delivering resolved values directly into `compute`.
pub struct Before<B: QueryBatch>(PhantomData<fn() -> B>);

/// Queries that can be `.await`ed *during* compute via [`DuringQuery<S>`].
pub struct During<S: QuerySource>(PhantomData<fn() -> S>);

/// Composable query specification for async compute nodes.
///
/// Implemented for `()`, [`Before<B>`], [`During<S>`], and tuples thereof.
pub trait NodeQuery: Send + Sync + 'static {
	const SLOT_COUNT: usize;
	type BeforeParams: Clone + Send + Sync + 'static;
	type Input: Send + Sync + 'static;
	type NodeInput<Params: Send + Sync + 'static, Sender: Send + Sync + 'static>: Send + Sync + 'static;
	type BeforeState: Send + Sync + 'static;
	type DuringState: Send + Sync + 'static;
	type HeldDeps: Send + Sync + 'static;
	type Completed: Default + Send + 'static;
	type Dirtied: Default + Send + 'static;
	type Tracker<Out: Eq + Hash + Clone + Send + Sync + 'static>: Default + Send + Sync + 'static;

	fn make_node_input<Params: Send + Sync + 'static, Sender: Send + Sync + 'static>(
		params: Params,
		input: Self::Input,
		sender: Sender,
	) -> Self::NodeInput<Params, Sender>;

	fn register_and_spawn_slots<K: ?Sized + 'static>(app: &mut App, slots: &mut Vec<Entity>);

	fn drain_dirtied<K: ?Sized + 'static>(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
		out: &mut Self::Dirtied,
	);

	fn drain_completed<K: ?Sized + 'static>(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
		out: &mut Self::Completed,
	);

	fn begin_run<K: ?Sized + 'static>(
		before_params: Self::BeforeParams,
		allowed_tick: DirtyState,
		run_id: u64,
		during_inbox: &Arc<Mutex<Vec<u64>>>,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
	) -> (Self::BeforeState, Self::DuringState, Self::HeldDeps);

	fn advance_before<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		before: &mut Self::BeforeState,
		allowed_tick: DirtyState,
		completed: &Self::Completed,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	);

	fn is_before_ready(before: &Self::BeforeState) -> bool;

	fn take_input(
		before: Self::BeforeState,
		during: &Self::DuringState,
		allowed_tick: DirtyState,
	) -> (Self::Input, DirtyState);

	fn pump_during<K: ?Sized + 'static, Out: Eq + Hash + Clone + Send + Sync + 'static>(
		during: &mut Self::DuringState,
		deps: &mut Self::HeldDeps,
		completed: &Self::Completed,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
		run_dirty: &mut DirtyState,
	);

	fn track_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		before: &Self::BeforeState,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	);

	fn untrack_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		before: &Self::BeforeState,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	);

	fn untrack_during_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		during: &Self::DuringState,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	);

	fn track_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		delivered: bool,
		tracker: &mut Self::Tracker<Out>,
	);

	fn untrack_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		delivered: bool,
		tracker: &mut Self::Tracker<Out>,
	);

	fn promote_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	);

	fn collect_completed_waiters<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		completed: &Self::Completed,
		tracker: &Self::Tracker<Out>,
		on_before: &mut impl FnMut(&Out),
		on_during: &mut impl FnMut(&Out),
	);

	fn collect_dirtied<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		dirtied: &Self::Dirtied,
		tracker: &Self::Tracker<Out>,
		on_entry: &mut impl FnMut(&Out, u64, bool, bool),
	);

	fn release_deps<K: ?Sized + 'static>(
		deps: Self::HeldDeps,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
	);
}

impl NodeQuery for () {
	const SLOT_COUNT: usize = 0;
	type BeforeParams = ();
	type Input = ();
	type NodeInput<Params: Send + Sync + 'static, Sender: Send + Sync + 'static> = (Params, Sender);
	type BeforeState = ();
	type DuringState = ();
	type HeldDeps = ();
	type Completed = ();
	type Dirtied = ();
	type Tracker<Out: Eq + Hash + Clone + Send + Sync + 'static> = ();

	fn make_node_input<Params: Send + Sync + 'static, Sender: Send + Sync + 'static>(
		params: Params,
		(): (),
		sender: Sender,
	) -> (Params, Sender) {
		(params, sender)
	}

	fn register_and_spawn_slots<K: ?Sized + 'static>(_app: &mut App, _slots: &mut Vec<Entity>) {}
	fn drain_dirtied<K: ?Sized + 'static>(_: &[Entity], _: &mut usize, _: &mut DynSystemParams<K>, _: &mut ()) {}
	fn drain_completed<K: ?Sized + 'static>(_: &[Entity], _: &mut usize, _: &mut DynSystemParams<K>, _: &mut ()) {}
	fn begin_run<K: ?Sized + 'static>(
		(): (),
		_: DirtyState,
		_: u64,
		_: &Arc<Mutex<Vec<u64>>>,
		_: &[Entity],
		_: &mut usize,
		_: &mut DynSystemParams<K>,
	) -> ((), (), ()) {
		((), (), ())
	}
	fn advance_before<Out: Eq + Hash + Clone + Send + Sync + 'static>(_: &mut (), _: DirtyState, _: &(), _: &Out, _: &mut ()) {}
	fn is_before_ready(_: &()) -> bool { true }
	fn take_input((): (), _: &(), _: DirtyState) -> ((), DirtyState) { ((), DirtyState::UpToDate) }
	fn pump_during<K: ?Sized + 'static, Out: Eq + Hash + Clone + Send + Sync + 'static>(
		_: &mut (),
		_: &mut (),
		_: &(),
		_: &Out,
		_: &mut (),
		_: &[Entity],
		_: &mut usize,
		_: &mut DynSystemParams<K>,
		_: &mut DirtyState,
	) {}
	fn track_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(_: &(), _: &Out, _: &mut ()) {}
	fn untrack_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(_: &(), _: &Out, _: &mut ()) {}
	fn untrack_during_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(_: &(), _: &Out, _: &mut ()) {}
	fn track_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(_: &(), _: &Out, _: bool, _: &mut ()) {}
	fn untrack_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(_: &(), _: &Out, _: bool, _: &mut ()) {}
	fn promote_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(_: &(), _: &Out, _: &mut ()) {}
	fn collect_completed_waiters<Out: Eq + Hash + Clone + Send + Sync + 'static>(_: &(), _: &(), _: &mut impl FnMut(&Out), _: &mut impl FnMut(&Out)) {}
	fn collect_dirtied<Out: Eq + Hash + Clone + Send + Sync + 'static>(_: &(), _: &(), _: &mut impl FnMut(&Out, u64, bool, bool)) {}
	fn release_deps<K: ?Sized + 'static>((): (), _: &[Entity], _: &mut usize, _: &mut DynSystemParams<K>) {}
}

impl<B: QueryBatch> NodeQuery for Before<B> {
	const SLOT_COUNT: usize = B::SLOT_COUNT;
	type BeforeParams = B::Params;
	type Input = B::Output;
	type NodeInput<Params: Send + Sync + 'static, Sender: Send + Sync + 'static> = (Params, B::Output, Sender);
	type BeforeState = B::State;
	type DuringState = ();
	type HeldDeps = B::HeldDeps;
	type Completed = B::Completed;
	type Dirtied = B::Dirtied;
	type Tracker<Out: Eq + Hash + Clone + Send + Sync + 'static> = B::Tracker<Out>;

	fn make_node_input<Params: Send + Sync + 'static, Sender: Send + Sync + 'static>(
		params: Params,
		input: B::Output,
		sender: Sender,
	) -> (Params, B::Output, Sender) {
		(params, input, sender)
	}

	fn register_and_spawn_slots<K: ?Sized + 'static>(app: &mut App, slots: &mut Vec<Entity>) {
		B::register_and_spawn_slots::<K>(app, slots);
	}

	fn drain_dirtied<K: ?Sized + 'static>(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
		out: &mut Self::Dirtied,
	) {
		B::drain_dirtied(slots, cursor, dyn_params, out);
	}

	fn drain_completed<K: ?Sized + 'static>(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
		out: &mut Self::Completed,
	) {
		B::drain_completed(slots, cursor, dyn_params, out);
	}

	fn begin_run<K: ?Sized + 'static>(
		before_params: Self::BeforeParams,
		allowed_tick: DirtyState,
		_: u64,
		_: &Arc<Mutex<Vec<u64>>>,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
	) -> (Self::BeforeState, Self::DuringState, Self::HeldDeps) {
		let (state, deps) = B::begin(before_params, allowed_tick, slots, cursor, dyn_params);
		(state, (), deps)
	}

	fn advance_before<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		before: &mut Self::BeforeState,
		allowed_tick: DirtyState,
		completed: &Self::Completed,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		B::advance(before, allowed_tick, completed, out_params, tracker);
	}

	fn is_before_ready(before: &Self::BeforeState) -> bool {
		B::is_ready(before)
	}

	fn take_input(
		before: Self::BeforeState,
		_: &Self::DuringState,
		_: DirtyState,
	) -> (Self::Input, DirtyState) {
		B::take_output(before)
	}

	fn pump_during<K: ?Sized + 'static, Out: Eq + Hash + Clone + Send + Sync + 'static>(
		_: &mut Self::DuringState,
		_: &mut Self::HeldDeps,
		_: &Self::Completed,
		_: &Out,
		_: &mut Self::Tracker<Out>,
		slots: &[Entity],
		cursor: &mut usize,
		_: &mut DynSystemParams<K>,
		_: &mut DirtyState,
	) {
		let _ = slots;
		*cursor += B::SLOT_COUNT;
	}

	fn track_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		before: &Self::BeforeState,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		B::track_waiting(before, out_params, tracker);
	}

	fn untrack_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		before: &Self::BeforeState,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		B::untrack_waiting(before, out_params, tracker);
	}

	fn untrack_during_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		_: &Self::DuringState,
		_: &Out,
		_: &mut Self::Tracker<Out>,
	) {}

	fn track_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		delivered: bool,
		tracker: &mut Self::Tracker<Out>,
	) {
		B::track_held(deps, out_params, delivered, tracker);
	}

	fn untrack_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		delivered: bool,
		tracker: &mut Self::Tracker<Out>,
	) {
		B::untrack_held(deps, out_params, delivered, tracker);
	}

	fn promote_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		B::promote_held(deps, out_params, tracker);
	}

	fn collect_completed_waiters<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		completed: &Self::Completed,
		tracker: &Self::Tracker<Out>,
		on_before: &mut impl FnMut(&Out),
		_: &mut impl FnMut(&Out),
	) {
		B::collect_waiting_completed(completed, tracker, on_before);
	}

	fn collect_dirtied<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		dirtied: &Self::Dirtied,
		tracker: &Self::Tracker<Out>,
		on_entry: &mut impl FnMut(&Out, u64, bool, bool),
	) {
		B::collect_dirtied(dirtied, tracker, on_entry);
	}

	fn release_deps<K: ?Sized + 'static>(
		deps: Self::HeldDeps,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
	) {
		B::release(deps, slots, cursor, dyn_params);
	}
}

impl<S: QuerySource> NodeQuery for During<S> {
	const SLOT_COUNT: usize = 1;
	type BeforeParams = ();
	type Input = DuringQuery<S>;
	type NodeInput<Params: Send + Sync + 'static, Sender: Send + Sync + 'static> = (Params, DuringQuery<S>, Sender);
	type BeforeState = ();
	type DuringState = DuringRunState<S>;
	type HeldDeps = Vec<(S::Params, DirtyState)>;
	type Completed = CompletedBatch<S::Params, S::Output>;
	type Dirtied = FxHashMap<S::Params, u64>;
	type Tracker<Out: Eq + Hash + Clone + Send + Sync + 'static> = SingleDepTracker<S::Params, Out>;

	fn make_node_input<Params: Send + Sync + 'static, Sender: Send + Sync + 'static>(
		params: Params,
		input: DuringQuery<S>,
		sender: Sender,
	) -> (Params, DuringQuery<S>, Sender) {
		(params, input, sender)
	}

	fn register_and_spawn_slots<K: ?Sized + 'static>(app: &mut App, slots: &mut Vec<Entity>) {
		slots.push(S::register_and_spawn_slot::<K>(app));
	}

	fn drain_dirtied<K: ?Sized + 'static>(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
		out: &mut Self::Dirtied,
	) {
		let slot = slots[*cursor];
		*cursor += 1;
		S::drain_dirtied(dyn_params, slot, out);
	}

	fn drain_completed<K: ?Sized + 'static>(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
		out: &mut Self::Completed,
	) {
		let slot = slots[*cursor];
		*cursor += 1;
		S::drain_completed(dyn_params, slot, out);
	}

	fn begin_run<K: ?Sized + 'static>(
		(): (),
		_: DirtyState,
		run_id: u64,
		during_inbox: &Arc<Mutex<Vec<u64>>>,
		slots: &[Entity],
		cursor: &mut usize,
		_: &mut DynSystemParams<K>,
	) -> ((), Self::DuringState, Self::HeldDeps) {
		let _ = slots[*cursor];
		*cursor += 1;
		((), DuringRunState::new(run_id, during_inbox.clone()), Vec::new())
	}

	fn advance_before<Out: Eq + Hash + Clone + Send + Sync + 'static>(_: &mut (), _: DirtyState, _: &Self::Completed, _: &Out, _: &mut Self::Tracker<Out>) {}

	fn is_before_ready(_: &()) -> bool { true }

	fn take_input(
		(): (),
		during: &Self::DuringState,
		allowed_tick: DirtyState,
	) -> (Self::Input, DirtyState) {
		(DuringQuery { shared: during.shared.clone(), default_allowed_tick: allowed_tick }, DirtyState::UpToDate)
	}

	fn pump_during<K: ?Sized + 'static, Out: Eq + Hash + Clone + Send + Sync + 'static>(
		during: &mut Self::DuringState,
		deps: &mut Self::HeldDeps,
		completed: &Self::Completed,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
		run_dirty: &mut DirtyState,
	) {
		let slot = slots[*cursor];
		*cursor += 1;
		let DuringRunState {
			shared,
			waiting,
			waiting_by_params,
			outgoing_buf,
			cancelled_buf,
			ready_buf,
			resolved_buf,
			wake_buf,
		} = during;

		outgoing_buf.clear();
		cancelled_buf.clear();
		{
			let mut inner = shared.lock().unwrap();
			inner.inbox_queued = false;
			std::mem::swap(&mut inner.outgoing, outgoing_buf);
			std::mem::swap(&mut inner.cancelled, cancelled_buf);
		}

		for call_id in cancelled_buf.drain(..) {
			if let Some(wait) = waiting.remove(&call_id) {
				remove_waiting_by_param(waiting_by_params, &wait.params, call_id);
				tracker.untrack_waiting(&wait.params, out_params);
			}
		}

		ready_buf.clear();
		for call in outgoing_buf.drain(..) {
			deps.push((call.params.clone(), call.allowed_tick));
			tracker.track_held(&call.params, out_params, false);
			if let Some((output, dirty_state)) = S::acquire(dyn_params, slot, &call.params, call.allowed_tick)
				&& dirty_state.satisfies(call.allowed_tick)
			{
				*run_dirty = (*run_dirty).min(dirty_state);
				ready_buf.push((call.call_id, output, call.waker));
			} else {
				waiting_by_params.entry(call.params.clone()).or_default().push(call.call_id);
				tracker.track_waiting(&call.params, out_params);
				waiting.insert(call.call_id, WaitingDuringCall {
					params: call.params,
					allowed_tick: call.allowed_tick,
					waker: call.waker,
				});
			}
		}

		if !waiting_by_params.is_empty() && !completed.is_empty() {
			resolved_buf.clear();
			if waiting_by_params.len() <= completed.len() {
				for (params, ids) in waiting_by_params.iter() {
					if let Some(head) = completed.head(params) {
						resolve_during_ids(waiting, ids, completed, head, resolved_buf);
					}
				}
			} else {
				for (params, head) in completed.iter_heads() {
					if let Some(ids) = waiting_by_params.get(params) {
						resolve_during_ids(waiting, ids, completed, head, resolved_buf);
					}
				}
			}
			for (call_id, output, dirty_state) in resolved_buf.drain(..) {
				*run_dirty = (*run_dirty).min(dirty_state);
				if let Some(wait) = waiting.remove(&call_id) {
					remove_waiting_by_param(waiting_by_params, &wait.params, call_id);
					tracker.untrack_waiting(&wait.params, out_params);
					ready_buf.push((call_id, output, wait.waker));
				}
			}
		}

		if !ready_buf.is_empty() {
			wake_buf.clear();
			{
				let mut inner = shared.lock().unwrap();
				for (call_id, output, waker) in ready_buf.drain(..) {
					inner.results.insert(call_id, output);
					wake_buf.push(inner.wakers.remove(&call_id).unwrap_or(waker));
				}
			}
			for waker in wake_buf.drain(..) {
				waker.wake();
			}
		}
	}

	fn track_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(_: &(), _: &Out, _: &mut Self::Tracker<Out>) {}
	fn untrack_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(_: &(), _: &Out, _: &mut Self::Tracker<Out>) {}

	fn untrack_during_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		during: &Self::DuringState,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		for (params, ids) in &during.waiting_by_params {
			tracker.untrack_waiting_n(params, out_params, ids.len());
		}
	}

	fn track_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		delivered: bool,
		tracker: &mut Self::Tracker<Out>,
	) {
		for (params, _) in deps {
			tracker.track_held(params, out_params, delivered);
		}
	}

	fn untrack_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		delivered: bool,
		tracker: &mut Self::Tracker<Out>,
	) {
		for (params, _) in deps {
			tracker.untrack_held(params, out_params, delivered);
		}
	}

	fn promote_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		for (params, _) in deps {
			tracker.promote_held(params, out_params);
		}
	}

	fn collect_completed_waiters<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		completed: &Self::Completed,
		tracker: &Self::Tracker<Out>,
		_: &mut impl FnMut(&Out),
		on_during: &mut impl FnMut(&Out),
	) {
		tracker.for_each_waiting_completed(completed, on_during);
	}

	fn collect_dirtied<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		dirtied: &Self::Dirtied,
		tracker: &Self::Tracker<Out>,
		on_entry: &mut impl FnMut(&Out, u64, bool, bool),
	) {
		tracker.for_each_held_dirtied(dirtied, on_entry);
	}

	fn release_deps<K: ?Sized + 'static>(
		deps: Self::HeldDeps,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<K>,
	) {
		let slot = slots[*cursor];
		*cursor += 1;
		for (params, allowed_tick) in deps {
			S::release(dyn_params, slot, &params, allowed_tick);
		}
	}
}

macro_rules! impl_node_query_tuple {
	($($idx:tt : $Q:ident),+) => {
		impl<$($Q: NodeQuery),+> NodeQuery for ($($Q,)+) {
			const SLOT_COUNT: usize = 0 $(+ $Q::SLOT_COUNT)+;
			type BeforeParams = ($($Q::BeforeParams,)+);
			type Input = ($($Q::Input,)+);
			type NodeInput<Params: Send + Sync + 'static, Sender: Send + Sync + 'static> = (Params, ($($Q::Input,)+), Sender);
			type BeforeState = ($($Q::BeforeState,)+);
			type DuringState = ($($Q::DuringState,)+);
			type HeldDeps = ($($Q::HeldDeps,)+);
			type Completed = ($($Q::Completed,)+);
			type Dirtied = ($($Q::Dirtied,)+);
			type Tracker<Out: Eq + Hash + Clone + Send + Sync + 'static> = ($($Q::Tracker<Out>,)+);

			fn make_node_input<Params: Send + Sync + 'static, Sender: Send + Sync + 'static>(
				params: Params,
				input: Self::Input,
				sender: Sender,
			) -> (Params, Self::Input, Sender) {
				(params, input, sender)
			}

			fn register_and_spawn_slots<K: ?Sized + 'static>(app: &mut App, slots: &mut Vec<Entity>) {
				$($Q::register_and_spawn_slots::<K>(app, slots);)+
			}

			fn drain_dirtied<K: ?Sized + 'static>(
				slots: &[Entity],
				cursor: &mut usize,
				dyn_params: &mut DynSystemParams<K>,
				out: &mut Self::Dirtied,
			) {
				$($Q::drain_dirtied(slots, cursor, dyn_params, &mut out.$idx);)+
			}

			fn drain_completed<K: ?Sized + 'static>(
				slots: &[Entity],
				cursor: &mut usize,
				dyn_params: &mut DynSystemParams<K>,
				out: &mut Self::Completed,
			) {
				$($Q::drain_completed(slots, cursor, dyn_params, &mut out.$idx);)+
			}

			fn begin_run<K: ?Sized + 'static>(
				before_params: Self::BeforeParams,
				allowed_tick: DirtyState,
				run_id: u64,
				during_inbox: &Arc<Mutex<Vec<u64>>>,
				slots: &[Entity],
				cursor: &mut usize,
				dyn_params: &mut DynSystemParams<K>,
			) -> (Self::BeforeState, Self::DuringState, Self::HeldDeps) {
				let res = ($($Q::begin_run(before_params.$idx, allowed_tick, run_id, during_inbox, slots, cursor, dyn_params),)+);
				(($(res.$idx.0,)+), ($(res.$idx.1,)+), ($(res.$idx.2,)+))
			}

			fn advance_before<Out: Eq + Hash + Clone + Send + Sync + 'static>(
				before: &mut Self::BeforeState,
				allowed_tick: DirtyState,
				completed: &Self::Completed,
				out_params: &Out,
				tracker: &mut Self::Tracker<Out>,
			) {
				$($Q::advance_before(&mut before.$idx, allowed_tick, &completed.$idx, out_params, &mut tracker.$idx);)+
			}

			fn is_before_ready(before: &Self::BeforeState) -> bool {
				true $(&& $Q::is_before_ready(&before.$idx))+
			}

			fn take_input(
				before: Self::BeforeState,
				during: &Self::DuringState,
				allowed_tick: DirtyState,
			) -> (Self::Input, DirtyState) {
				let mut min_dirty = DirtyState::UpToDate;
				let input = ($({
					let (item, dirty) = $Q::take_input(before.$idx, &during.$idx, allowed_tick);
					min_dirty = min_dirty.min(dirty);
					item
				},)+);
				(input, min_dirty)
			}

			fn pump_during<K: ?Sized + 'static, Out: Eq + Hash + Clone + Send + Sync + 'static>(
				during: &mut Self::DuringState,
				deps: &mut Self::HeldDeps,
				completed: &Self::Completed,
				out_params: &Out,
				tracker: &mut Self::Tracker<Out>,
				slots: &[Entity],
				cursor: &mut usize,
				dyn_params: &mut DynSystemParams<K>,
				run_dirty: &mut DirtyState,
			) {
				$($Q::pump_during(&mut during.$idx, &mut deps.$idx, &completed.$idx, out_params, &mut tracker.$idx, slots, cursor, dyn_params, run_dirty);)+
			}

			fn track_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
				before: &Self::BeforeState,
				out_params: &Out,
				tracker: &mut Self::Tracker<Out>,
			) {
				$($Q::track_waiting(&before.$idx, out_params, &mut tracker.$idx);)+
			}

			fn untrack_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
				before: &Self::BeforeState,
				out_params: &Out,
				tracker: &mut Self::Tracker<Out>,
			) {
				$($Q::untrack_waiting(&before.$idx, out_params, &mut tracker.$idx);)+
			}

			fn untrack_during_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
				during: &Self::DuringState,
				out_params: &Out,
				tracker: &mut Self::Tracker<Out>,
			) {
				$($Q::untrack_during_waiting(&during.$idx, out_params, &mut tracker.$idx);)+
			}

			fn track_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
				deps: &Self::HeldDeps,
				out_params: &Out,
				delivered: bool,
				tracker: &mut Self::Tracker<Out>,
			) {
				$($Q::track_held(&deps.$idx, out_params, delivered, &mut tracker.$idx);)+
			}

			fn untrack_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
				deps: &Self::HeldDeps,
				out_params: &Out,
				delivered: bool,
				tracker: &mut Self::Tracker<Out>,
			) {
				$($Q::untrack_held(&deps.$idx, out_params, delivered, &mut tracker.$idx);)+
			}

			fn promote_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
				deps: &Self::HeldDeps,
				out_params: &Out,
				tracker: &mut Self::Tracker<Out>,
			) {
				$($Q::promote_held(&deps.$idx, out_params, &mut tracker.$idx);)+
			}

			fn collect_completed_waiters<Out: Eq + Hash + Clone + Send + Sync + 'static>(
				completed: &Self::Completed,
				tracker: &Self::Tracker<Out>,
				on_before: &mut impl FnMut(&Out),
				on_during: &mut impl FnMut(&Out),
			) {
				$($Q::collect_completed_waiters(&completed.$idx, &tracker.$idx, on_before, on_during);)+
			}

			fn collect_dirtied<Out: Eq + Hash + Clone + Send + Sync + 'static>(
				dirtied: &Self::Dirtied,
				tracker: &Self::Tracker<Out>,
				on_entry: &mut impl FnMut(&Out, u64, bool, bool),
			) {
				$($Q::collect_dirtied(&dirtied.$idx, &tracker.$idx, on_entry);)+
			}

			fn release_deps<K: ?Sized + 'static>(
				deps: Self::HeldDeps,
				slots: &[Entity],
				cursor: &mut usize,
				dyn_params: &mut DynSystemParams<K>,
			) {
				$($Q::release_deps(deps.$idx, slots, cursor, dyn_params);)+
			}
		}
	};
}

impl_node_query_tuple!(0: Q0);
impl_node_query_tuple!(0: Q0, 1: Q1);
impl_node_query_tuple!(0: Q0, 1: Q1, 2: Q2);
impl_node_query_tuple!(0: Q0, 1: Q1, 2: Q2, 3: Q3);
impl_node_query_tuple!(0: Q0, 1: Q1, 2: Q2, 3: Q3, 4: Q4);
impl_node_query_tuple!(0: Q0, 1: Q1, 2: Q2, 3: Q3, 4: Q4, 5: Q5);
impl_node_query_tuple!(0: Q0, 1: Q1, 2: Q2, 3: Q3, 4: Q4, 5: Q5, 6: Q6);
impl_node_query_tuple!(0: Q0, 1: Q1, 2: Q2, 3: Q3, 4: Q4, 5: Q5, 6: Q6, 7: Q7);

// ============================ QueryMapper & AppendQuery ============================

/// Maps output `Params` into a [`NodeQuery::BeforeParams`].
pub trait QueryMapper<Params, Q: NodeQuery>: Send + Sync + 'static {
	fn map(&self, params: &Params) -> Q::BeforeParams;
}

impl<Params> QueryMapper<Params, ()> for () {
	fn map(&self, _params: &Params) {}
}

impl<Params, B: QueryBatch, F> QueryMapper<Params, Before<B>> for F
where
	F: Fn(&Params) -> B::Params + Send + Sync + 'static,
{
	fn map(&self, params: &Params) -> B::Params {
		self(params)
	}
}

impl<Params, S: QuerySource> QueryMapper<Params, During<S>> for () {
	fn map(&self, _params: &Params) {}
}

macro_rules! impl_query_mapper_tuple {
	($($idx:tt : $Q:ident : $M:ident),+) => {
		impl<Params, $($Q: NodeQuery, $M: QueryMapper<Params, $Q>),+> QueryMapper<Params, ($($Q,)+)> for ($($M,)+) {
			fn map(&self, params: &Params) -> ($($Q::BeforeParams,)+) {
				($(self.$idx.map(params),)+)
			}
		}
	};
}

impl_query_mapper_tuple!(0: Q0: M0);
impl_query_mapper_tuple!(0: Q0: M0, 1: Q1: M1);
impl_query_mapper_tuple!(0: Q0: M0, 1: Q1: M1, 2: Q2: M2);
impl_query_mapper_tuple!(0: Q0: M0, 1: Q1: M1, 2: Q2: M2, 3: Q3: M3);
impl_query_mapper_tuple!(0: Q0: M0, 1: Q1: M1, 2: Q2: M2, 3: Q3: M3, 4: Q4: M4);
impl_query_mapper_tuple!(0: Q0: M0, 1: Q1: M1, 2: Q2: M2, 3: Q3: M3, 4: Q4: M4, 5: Q5: M5);
impl_query_mapper_tuple!(0: Q0: M0, 1: Q1: M1, 2: Q2: M2, 3: Q3: M3, 4: Q4: M4, 5: Q5: M5, 6: Q6: M6);
impl_query_mapper_tuple!(0: Q0: M0, 1: Q1: M1, 2: Q2: M2, 3: Q3: M3, 4: Q4: M4, 5: Q5: M5, 6: Q6: M6, 7: Q7: M7);

/// Appends a [`Before`] or [`During`] entry onto an existing [`NodeQuery`] + mapper.
pub trait AppendQuery<CurMap, Next: NodeQuery, NextMap> {
	type Query: NodeQuery;
	type Map: Send + Sync + 'static;

	fn append(cur: CurMap, next: NextMap) -> Self::Map;
}

impl<Next: NodeQuery, NextMap: Send + Sync + 'static> AppendQuery<(), Next, NextMap> for () {
	type Query = Next;
	type Map = NextMap;

	fn append((): (), next: NextMap) -> Self::Map {
		next
	}
}

impl<B: QueryBatch, CurMap: Send + Sync + 'static, Next: NodeQuery, NextMap: Send + Sync + 'static>
	AppendQuery<CurMap, Next, NextMap> for Before<B>
{
	type Query = (Before<B>, Next);
	type Map = (CurMap, NextMap);

	fn append(cur: CurMap, next: NextMap) -> Self::Map {
		(cur, next)
	}
}

impl<S: QuerySource, CurMap: Send + Sync + 'static, Next: NodeQuery, NextMap: Send + Sync + 'static>
	AppendQuery<CurMap, Next, NextMap> for During<S>
{
	type Query = (During<S>, Next);
	type Map = (CurMap, NextMap);

	fn append(cur: CurMap, next: NextMap) -> Self::Map {
		(cur, next)
	}
}

macro_rules! impl_append_query_tuple {
	($($idx:tt : $Q:ident : $M:ident),+) => {
		impl<$($Q: NodeQuery, $M: Send + Sync + 'static,)+ Next: NodeQuery, NextMap: Send + Sync + 'static>
			AppendQuery<($($M,)+), Next, NextMap> for ($($Q,)+)
		{
			type Query = ($($Q,)+ Next);
			type Map = ($($M,)+ NextMap);

			fn append(cur: ($($M,)+), next: NextMap) -> Self::Map {
				($(cur.$idx,)+ next)
			}
		}
	};
}

impl_append_query_tuple!(0: Q0: M0);
impl_append_query_tuple!(0: Q0: M0, 1: Q1: M1);
impl_append_query_tuple!(0: Q0: M0, 1: Q1: M1, 2: Q2: M2);
impl_append_query_tuple!(0: Q0: M0, 1: Q1: M1, 2: Q2: M2, 3: Q3: M3);
impl_append_query_tuple!(0: Q0: M0, 1: Q1: M1, 2: Q2: M2, 3: Q3: M3, 4: Q4: M4);
impl_append_query_tuple!(0: Q0: M0, 1: Q1: M1, 2: Q2: M2, 3: Q3: M3, 4: Q4: M4, 5: Q5: M5);
impl_append_query_tuple!(0: Q0: M0, 1: Q1: M1, 2: Q2: M2, 3: Q3: M3, 4: Q4: M4, 5: Q5: M5, 6: Q6: M6);
