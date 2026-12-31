use std::{
	hash::Hash,
	marker::PhantomData,
	ops::{Deref, DerefMut},
	pin::Pin,
	sync::{Arc, Mutex},
	task::{Context, Poll, Waker},
};

use bevy::{
	ecs::{
		schedule::InternedSystemSet,
		system::{SystemParam, SystemParamItem},
	},
	prelude::*,
};
use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use variadics_please::all_tuples_enumerated;

use super::query_source::{CompletedBatch, QuerySource, SingleDepTracker};
use crate::{DirtyState, ParamId, id::IdMap, setup::DirtiedTick};

// ============================ QueryBatch (for Before<B>) ============================

/// A composable query batch resolved *before* compute starts, via [`Before<B>`].
pub trait QueryBatch: Send + Sync + 'static {
	const SLOT_COUNT: usize;
	type Access: SystemParam + 'static;
	/// Access used only while propagating invalidations.
	type DirtyAccess: SystemParam + 'static;
	type Params: Clone + Send + Sync + 'static;
	type Output: Send + Sync + 'static;
	type State: Send + Sync + 'static;
	type HeldDeps: Send + Sync + 'static;
	type Completed: Default + Send + 'static;
	type Dirtied: Default + Send + 'static;
	type Tracker<Out: Eq + Hash + Clone + Send + Sync + 'static>: Default + Send + Sync + 'static;

	fn register_and_spawn_slots(app: &mut App, slots: &mut Vec<Entity>);

	fn upstream_cancels(out: &mut Vec<InternedSystemSet>) { let _ = out; }

	fn drain_dirtied(slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::DirtyAccess>, out: &mut Self::Dirtied);

	fn drain_completed(slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::Access>, out: &mut Self::Completed);

	fn begin(
		requests: &[(&Self::Params, DirtyState)], slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::Access>,
		out: &mut Vec<(Self::State, Self::HeldDeps)>,
	);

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
		on_entry: &mut impl FnMut(&Out, DirtiedTick, bool, bool),
	);

	fn release(deps: Vec<Self::HeldDeps>, slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::Access>);
}

pub struct SingleBatchState<S: QuerySource> {
	param_id: ParamId,
	result: Option<(S::Output, DirtyState)>,
}

impl<S: QuerySource> QueryBatch for S {
	const SLOT_COUNT: usize = 1;
	type Access = S::Access;
	type DirtyAccess = S::DirtyAccess;
	type Params = S::Params;
	type Output = S::Output;
	type State = SingleBatchState<S>;
	type HeldDeps = (ParamId, DirtyState);
	type Completed = CompletedBatch<ParamId, S::Output>;
	type Dirtied = FxHashMap<ParamId, DirtiedTick>;
	type Tracker<Out: Eq + Hash + Clone + Send + Sync + 'static> = SingleDepTracker<ParamId, Out>;

	fn register_and_spawn_slots(app: &mut App, slots: &mut Vec<Entity>) { slots.push(S::register_and_spawn_slot(app)); }

	fn upstream_cancels(out: &mut Vec<InternedSystemSet>) { S::upstream_cancels(out); }

	fn drain_dirtied(slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::DirtyAccess>, out: &mut Self::Dirtied) {
		let slot = slots[*cursor];
		*cursor += 1;
		S::drain_dirtied(access, slot, out);
	}

	fn drain_completed(slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::Access>, out: &mut Self::Completed) {
		let slot = slots[*cursor];
		*cursor += 1;
		S::drain_completed(access, slot, out);
	}

	fn begin(
		requests: &[(&Self::Params, DirtyState)], slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::Access>,
		out: &mut Vec<(Self::State, Self::HeldDeps)>,
	) {
		let slot = slots[*cursor];
		*cursor += 1;
		if requests.is_empty() { return; }
		let immediates = S::acquire(access, slot, requests);
		out.reserve(requests.len());
		for (&(_, allowed_tick), (param_id, immediate)) in requests.iter().zip(immediates) {
			let result = immediate.filter(|(_, dirty_state)| dirty_state.satisfies(allowed_tick));
			out.push((SingleBatchState { param_id, result }, (param_id, allowed_tick)));
		}
	}

	fn advance<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		state: &mut Self::State,
		allowed_tick: DirtyState,
		completed: &Self::Completed,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		if state.result.is_some() { return; }
		if let Some((dirty_state, output)) = completed.find_satisfying(&state.param_id, allowed_tick) {
			state.result = Some((output.clone(), dirty_state));
			tracker.untrack_waiting(&state.param_id, out_params);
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
			tracker.track_waiting(&state.param_id, out_params);
		}
	}

	fn untrack_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		state: &Self::State,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		if state.result.is_none() {
			tracker.untrack_waiting(&state.param_id, out_params);
		}
	}

	fn track_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		(param_id, _): &Self::HeldDeps,
		out_params: &Out,
		delivered: bool,
		tracker: &mut Self::Tracker<Out>,
	) {
		tracker.track_held(param_id, out_params, delivered);
	}

	fn untrack_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		(param_id, _): &Self::HeldDeps,
		out_params: &Out,
		delivered: bool,
		tracker: &mut Self::Tracker<Out>,
	) {
		tracker.untrack_held(param_id, out_params, delivered);
	}

	fn promote_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		(param_id, _): &Self::HeldDeps,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		tracker.promote_held(param_id, out_params);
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
		on_entry: &mut impl FnMut(&Out, DirtiedTick, bool, bool),
	) {
		tracker.for_each_held_dirtied(dirtied, on_entry);
	}

	fn release(deps: Vec<Self::HeldDeps>, slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::Access>) {
		let slot = slots[*cursor];
		*cursor += 1;
		if deps.is_empty() { return; }
		S::release(access, slot, &deps);
	}
}

impl<B: QueryBatch> QueryBatch for Option<B> {
	const SLOT_COUNT: usize = B::SLOT_COUNT;
	type Access = B::Access;
	type DirtyAccess = B::DirtyAccess;
	type Params = Option<B::Params>;
	type Output = Option<B::Output>;
	type State = Option<B::State>;
	type HeldDeps = Option<B::HeldDeps>;
	type Completed = B::Completed;
	type Dirtied = B::Dirtied;
	type Tracker<Out: Eq + Hash + Clone + Send + Sync + 'static> = B::Tracker<Out>;

	fn register_and_spawn_slots(app: &mut App, slots: &mut Vec<Entity>) { B::register_and_spawn_slots(app, slots); }

	fn upstream_cancels(out: &mut Vec<InternedSystemSet>) { B::upstream_cancels(out); }

	fn drain_dirtied(slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::DirtyAccess>, out: &mut Self::Dirtied) {
		B::drain_dirtied(slots, cursor, access, out);
	}

	fn drain_completed(slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::Access>, out: &mut Self::Completed) {
		B::drain_completed(slots, cursor, access, out);
	}

	fn begin(
		requests: &[(&Self::Params, DirtyState)], slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::Access>,
		out: &mut Vec<(Self::State, Self::HeldDeps)>,
	) {
		let start = *cursor;
		*cursor = start + B::SLOT_COUNT;
		if requests.is_empty() { return; }
		let mut inner: SmallVec<[(&B::Params, DirtyState); 8]> = SmallVec::new();
		let mut flags: SmallVec<[bool; 8]> = SmallVec::with_capacity(requests.len());
		for &(params, allowed_tick) in requests {
			if let Some(p) = params {
				flags.push(true);
				inner.push((p, allowed_tick));
			} else {
				flags.push(false);
			}
		}
		let mut inner_out = Vec::with_capacity(inner.len());
		if !inner.is_empty() {
			let mut c = start;
			B::begin(&inner, slots, &mut c, access, &mut inner_out);
		}
		let mut results = inner_out.into_iter();
		out.reserve(flags.len());
		for has in flags {
			if has {
				let (state, deps) = results.next().expect("Matched Option::Some count");
				out.push((Some(state), Some(deps)));
			} else {
				out.push((None, None));
			}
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
		on_entry: &mut impl FnMut(&Out, DirtiedTick, bool, bool),
	) {
		B::collect_dirtied(dirtied, tracker, on_entry);
	}

	fn release(deps: Vec<Self::HeldDeps>, slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::Access>) {
		let start = *cursor;
		*cursor = start + B::SLOT_COUNT;
		let flat: Vec<_> = deps.into_iter().flatten().collect();
		if !flat.is_empty() {
			let mut c = start;
			B::release(flat, slots, &mut c, access);
		}
	}
}

impl<B: QueryBatch> QueryBatch for Vec<B> {
	const SLOT_COUNT: usize = B::SLOT_COUNT;
	type Access = B::Access;
	type DirtyAccess = B::DirtyAccess;
	type Params = Vec<B::Params>;
	type Output = Vec<B::Output>;
	type State = Vec<B::State>;
	type HeldDeps = Vec<B::HeldDeps>;
	type Completed = B::Completed;
	type Dirtied = B::Dirtied;
	type Tracker<Out: Eq + Hash + Clone + Send + Sync + 'static> = B::Tracker<Out>;

	fn register_and_spawn_slots(app: &mut App, slots: &mut Vec<Entity>) { B::register_and_spawn_slots(app, slots); }

	fn upstream_cancels(out: &mut Vec<InternedSystemSet>) { B::upstream_cancels(out); }

	fn drain_dirtied(slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::DirtyAccess>, out: &mut Self::Dirtied) {
		B::drain_dirtied(slots, cursor, access, out);
	}

	fn drain_completed(slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::Access>, out: &mut Self::Completed) {
		B::drain_completed(slots, cursor, access, out);
	}

	fn begin(
		requests: &[(&Self::Params, DirtyState)], slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::Access>,
		out: &mut Vec<(Self::State, Self::HeldDeps)>,
	) {
		let start = *cursor;
		*cursor = start + B::SLOT_COUNT;
		if requests.is_empty() { return; }
		let mut flat: Vec<(&B::Params, DirtyState)> = Vec::new();
		let mut counts: SmallVec<[usize; 8]> = SmallVec::with_capacity(requests.len());
		for &(params, allowed_tick) in requests {
			counts.push(params.len());
			flat.extend(params.iter().map(|p| (p, allowed_tick)));
		}
		let mut flat_out = Vec::with_capacity(flat.len());
		if !flat.is_empty() {
			let mut c = start;
			B::begin(&flat, slots, &mut c, access, &mut flat_out);
		}
		let mut flat_res = flat_out.into_iter();
		out.reserve(counts.len());
		for len in counts {
			let mut states = Vec::with_capacity(len);
			let mut deps = Vec::with_capacity(len);
			for _ in 0..len {
				let (s, d) = flat_res.next().expect("Matched Vec item count");
				states.push(s);
				deps.push(d);
			}
			out.push((states, deps));
		}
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
		on_entry: &mut impl FnMut(&Out, DirtiedTick, bool, bool),
	) {
		B::collect_dirtied(dirtied, tracker, on_entry);
	}

	fn release(deps: Vec<Self::HeldDeps>, slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::Access>) {
		let start = *cursor;
		*cursor = start + B::SLOT_COUNT;
		let flat: Vec<_> = deps.into_iter().flatten().collect();
		if !flat.is_empty() {
			let mut c = start;
			B::release(flat, slots, &mut c, access);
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

struct WaitingDuringCall {
	param_id: ParamId,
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
	waiting: FxHashMap<u64, WaitingDuringCall>,
	waiting_by_id: IdMap<ParamId, SmallVec<[u64; 2]>>,
	outgoing_buf: Vec<PendingDuringCall<S>>,
	cancelled_buf: Vec<u64>,
	ready_buf: Vec<(u64, S::Output, Waker)>,
	resolved_buf: Vec<(u64, S::Output, DirtyState)>,
	wake_buf: Vec<Waker>,
}

fn resolve_during_ids<Out: Clone>(
	waiting: &FxHashMap<u64, WaitingDuringCall>,
	ids: &[u64],
	completed: &CompletedBatch<ParamId, Out>,
	head: usize,
	resolved: &mut Vec<(u64, Out, DirtyState)>,
) {
	for &call_id in ids {
		let wait = &waiting[&call_id];
		if let Some((dirty_state, output)) = completed.find_satisfying_from(head, wait.allowed_tick) {
			resolved.push((call_id, output.clone(), dirty_state));
		}
	}
}

fn remove_waiting_by_id(
	waiting_by_id: &mut IdMap<ParamId, SmallVec<[u64; 2]>>,
	param_id: ParamId,
	call_id: u64,
) {
	if let Some(ids) = waiting_by_id.get_mut(param_id) {
		if let Some(pos) = ids.iter().position(|&id| id == call_id) {
			ids.swap_remove(pos);
		}
		if ids.is_empty() {
			waiting_by_id.remove(param_id);
		}
	}
}

impl<S: QuerySource> DuringRunState<S> {
	fn new(run_id: u64, inbox: Arc<Mutex<Vec<u64>>>) -> Self {
		Self {
			shared: Arc::new(Mutex::new(DuringSharedInner::new(run_id, inbox))),
			waiting: FxHashMap::default(),
			waiting_by_id: IdMap::default(),
			outgoing_buf: Vec::new(),
			cancelled_buf: Vec::new(),
			ready_buf: Vec::new(),
			resolved_buf: Vec::new(),
			wake_buf: Vec::new(),
		}
	}
}

// ============================ NodeQuery & Wrappers ============================

/// Queries that run *before* compute starts, delivering resolved values directly into compute.
///
/// Also implements [`NodeParam`] so functions can accept `heights: Before<B>` directly.
pub struct Before<B: QueryBatch>(pub B::Output);

impl<B: QueryBatch> Before<B> {
	pub fn into_inner(self) -> B::Output {
		self.0
	}
}

impl<B: QueryBatch<Output: Clone>> Clone for Before<B> {
	fn clone(&self) -> Self {
		Self(self.0.clone())
	}
}

impl<B: QueryBatch<Output: std::fmt::Debug>> std::fmt::Debug for Before<B> {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_tuple("Before").field(&self.0).finish()
	}
}

impl<B: QueryBatch> Deref for Before<B> {
	type Target = B::Output;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl<B: QueryBatch> DerefMut for Before<B> {
	fn deref_mut(&mut self) -> &mut Self::Target {
		&mut self.0
	}
}

impl<B: QueryBatch> AsRef<B::Output> for Before<B> {
	fn as_ref(&self) -> &B::Output {
		&self.0
	}
}

/// Queries that can be `.await`ed *during* compute via [`DuringQuery<S>`].
pub struct During<S: QuerySource>(PhantomData<fn() -> S>);

/// Composable query specification for async compute nodes.
///
/// Open trait implemented for `()`, [`Before<B>`], [`During<S>`], and tuples thereof.
pub trait NodeQuery: Send + Sync + 'static {
	const SLOT_COUNT: usize;
	type Access: SystemParam + 'static;
	/// Access used only while propagating invalidations.
	type DirtyAccess: SystemParam + 'static;
	type Params: Clone + Send + Sync + 'static;
	type Output: Send + Sync + 'static;
	type State: Send + Sync + 'static;
	type HeldDeps: Send + Sync + 'static;
	type Completed: Default + Send + 'static;
	type Dirtied: Default + Send + 'static;
	type Tracker<Out: Eq + Hash + Clone + Send + Sync + 'static>: Default + Send + Sync + 'static;

	fn register_and_spawn_slots(app: &mut App, slots: &mut Vec<Entity>);

	fn upstream_cancels(out: &mut Vec<InternedSystemSet>) { let _ = out; }

	fn drain_dirtied(slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::DirtyAccess>, out: &mut Self::Dirtied);

	fn drain_completed(slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::Access>, out: &mut Self::Completed);

	fn begin_runs(
		requests: &[(&Self::Params, DirtyState, u64)], wake_inbox: &Arc<Mutex<Vec<u64>>>, slots: &[Entity], cursor: &mut usize,
		access: &mut SystemParamItem<'_, '_, Self::Access>, out: &mut Vec<(Self::State, Self::HeldDeps)>,
	);

	fn advance<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		state: &mut Self::State,
		allowed_tick: DirtyState,
		completed: &Self::Completed,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	);

	fn is_ready(state: &Self::State) -> bool;

	fn take_output(
		state: &mut Self::State,
		allowed_tick: DirtyState,
	) -> (Self::Output, DirtyState);

	fn pump<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		state: &mut Self::State, deps: &mut Self::HeldDeps, completed: &Self::Completed, out_params: &Out, tracker: &mut Self::Tracker<Out>,
		slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::Access>, run_dirty: &mut DirtyState,
	);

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
		on_entry: &mut impl FnMut(&Out, DirtiedTick, bool, bool),
	);

	fn release_deps(deps: Vec<Self::HeldDeps>, slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::Access>);
}

impl<B: QueryBatch> NodeQuery for Before<B> {
	const SLOT_COUNT: usize = B::SLOT_COUNT;
	type Access = B::Access;
	type DirtyAccess = B::DirtyAccess;
	type Params = B::Params;
	type Output = B::Output;
	type State = Option<B::State>;
	type HeldDeps = B::HeldDeps;
	type Completed = B::Completed;
	type Dirtied = B::Dirtied;
	type Tracker<Out: Eq + Hash + Clone + Send + Sync + 'static> = B::Tracker<Out>;

	fn register_and_spawn_slots(app: &mut App, slots: &mut Vec<Entity>) { B::register_and_spawn_slots(app, slots); }

	fn upstream_cancels(out: &mut Vec<InternedSystemSet>) { B::upstream_cancels(out); }

	fn drain_dirtied(slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::DirtyAccess>, out: &mut Self::Dirtied) {
		B::drain_dirtied(slots, cursor, access, out);
	}

	fn drain_completed(slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::Access>, out: &mut Self::Completed) {
		B::drain_completed(slots, cursor, access, out);
	}

	fn begin_runs(
		requests: &[(&Self::Params, DirtyState, u64)], _: &Arc<Mutex<Vec<u64>>>, slots: &[Entity], cursor: &mut usize,
		access: &mut SystemParamItem<'_, '_, Self::Access>, out: &mut Vec<(Self::State, Self::HeldDeps)>,
	) {
		if requests.is_empty() {
			*cursor += B::SLOT_COUNT;
			return;
		}
		let batch: SmallVec<[(&B::Params, DirtyState); 8]> = requests.iter()
			.map(|&(params, allowed_tick, _)| (params, allowed_tick))
			.collect();
		let mut begun = Vec::with_capacity(batch.len());
		B::begin(&batch, slots, cursor, access, &mut begun);
		out.reserve(begun.len());
		for (state, deps) in begun {
			out.push((Some(state), deps));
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

	fn take_output(
		state: &mut Self::State,
		_: DirtyState,
	) -> (Self::Output, DirtyState) {
		B::take_output(state.take().expect("Before::take_output called after output taken"))
	}

	fn pump<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		_: &mut Self::State, _: &mut Self::HeldDeps, _: &Self::Completed, _: &Out, _: &mut Self::Tracker<Out>, slots: &[Entity], cursor: &mut usize,
		_: &mut SystemParamItem<'_, '_, Self::Access>, _: &mut DirtyState,
	) {
		let _ = slots;
		*cursor += B::SLOT_COUNT;
	}

	fn track_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		state: &Self::State,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		if let Some(state) = state {
			B::track_waiting(state, out_params, tracker);
		}
	}

	fn untrack_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		state: &Self::State,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		if let Some(state) = state {
			B::untrack_waiting(state, out_params, tracker);
		}
	}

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
		on_entry: &mut impl FnMut(&Out, DirtiedTick, bool, bool),
	) {
		B::collect_dirtied(dirtied, tracker, on_entry);
	}

	fn release_deps(deps: Vec<Self::HeldDeps>, slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::Access>) {
		B::release(deps, slots, cursor, access);
	}
}

impl<S: QuerySource> NodeQuery for During<S> {
	const SLOT_COUNT: usize = 1;
	type Access = S::Access;
	type DirtyAccess = S::DirtyAccess;
	type Params = ();
	type Output = DuringQuery<S>;
	type State = DuringRunState<S>;
	type HeldDeps = Vec<(ParamId, DirtyState)>;
	type Completed = CompletedBatch<ParamId, S::Output>;
	type Dirtied = FxHashMap<ParamId, DirtiedTick>;
	type Tracker<Out: Eq + Hash + Clone + Send + Sync + 'static> = SingleDepTracker<ParamId, Out>;

	fn register_and_spawn_slots(app: &mut App, slots: &mut Vec<Entity>) { slots.push(S::register_and_spawn_slot(app)); }

	fn upstream_cancels(out: &mut Vec<InternedSystemSet>) { S::upstream_cancels(out); }

	fn drain_dirtied(slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::DirtyAccess>, out: &mut Self::Dirtied) {
		let slot = slots[*cursor];
		*cursor += 1;
		S::drain_dirtied(access, slot, out);
	}

	fn drain_completed(slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::Access>, out: &mut Self::Completed) {
		let slot = slots[*cursor];
		*cursor += 1;
		S::drain_completed(access, slot, out);
	}

	fn begin_runs(
		requests: &[(&Self::Params, DirtyState, u64)], wake_inbox: &Arc<Mutex<Vec<u64>>>, slots: &[Entity], cursor: &mut usize,
		_: &mut SystemParamItem<'_, '_, Self::Access>, out: &mut Vec<(Self::State, Self::HeldDeps)>,
	) {
		let _ = slots[*cursor];
		*cursor += 1;
		out.reserve(requests.len());
		for &(_, _, run_id) in requests {
			out.push((DuringRunState::new(run_id, wake_inbox.clone()), Vec::new()));
		}
	}

	fn advance<Out: Eq + Hash + Clone + Send + Sync + 'static>(_: &mut Self::State, _: DirtyState, _: &Self::Completed, _: &Out, _: &mut Self::Tracker<Out>) {}

	fn is_ready(_: &Self::State) -> bool { true }

	fn take_output(
		state: &mut Self::State,
		allowed_tick: DirtyState,
	) -> (Self::Output, DirtyState) {
		(DuringQuery { shared: state.shared.clone(), default_allowed_tick: allowed_tick }, DirtyState::UpToDate)
	}

	fn pump<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		state: &mut Self::State, deps: &mut Self::HeldDeps, completed: &Self::Completed, out_params: &Out, tracker: &mut Self::Tracker<Out>,
		slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::Access>, run_dirty: &mut DirtyState,
	) {
		let slot = slots[*cursor];
		*cursor += 1;
		let DuringRunState {
			shared,
			waiting,
			waiting_by_id,
			outgoing_buf,
			cancelled_buf,
			ready_buf,
			resolved_buf,
			wake_buf,
		} = state;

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
				remove_waiting_by_id(waiting_by_id, wait.param_id, call_id);
				tracker.untrack_waiting(&wait.param_id, out_params);
			}
		}

		ready_buf.clear();
		if !outgoing_buf.is_empty() {
			let reqs: SmallVec<[(&S::Params, DirtyState); 8]> = outgoing_buf.iter()
				.map(|call| (&call.params, call.allowed_tick))
				.collect();
			let immediates = S::acquire(access, slot, &reqs);
			drop(reqs);
			for (call, (param_id, immediate)) in outgoing_buf.drain(..).zip(immediates) {
				deps.push((param_id, call.allowed_tick));
				tracker.track_held(&param_id, out_params, false);
				if let Some((output, dirty_state)) = immediate
					&& dirty_state.satisfies(call.allowed_tick)
				{
					*run_dirty = (*run_dirty).min(dirty_state);
					ready_buf.push((call.call_id, output, call.waker));
				} else {
					waiting_by_id.get_or_default(param_id).push(call.call_id);
					tracker.track_waiting(&param_id, out_params);
					waiting.insert(call.call_id, WaitingDuringCall {
						param_id,
						allowed_tick: call.allowed_tick,
						waker: call.waker,
					});
				}
			}
		}

		if !waiting_by_id.is_empty() && !completed.is_empty() {
			resolved_buf.clear();
			if waiting_by_id.len() <= completed.len() {
				for (param_id, ids) in waiting_by_id.iter() {
					if let Some(head) = completed.head(&param_id) {
						resolve_during_ids(waiting, ids, completed, head, resolved_buf);
					}
				}
			} else {
				for (&param_id, head) in completed.iter_heads() {
					if let Some(ids) = waiting_by_id.get(param_id) {
						resolve_during_ids(waiting, ids, completed, head, resolved_buf);
					}
				}
			}
			for (call_id, output, dirty_state) in resolved_buf.drain(..) {
				*run_dirty = (*run_dirty).min(dirty_state);
				if let Some(wait) = waiting.remove(&call_id) {
					remove_waiting_by_id(waiting_by_id, wait.param_id, call_id);
					tracker.untrack_waiting(&wait.param_id, out_params);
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

	fn track_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(_: &Self::State, _: &Out, _: &mut Self::Tracker<Out>) {}

	fn untrack_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		state: &Self::State,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		for (param_id, ids) in state.waiting_by_id.iter() {
			tracker.untrack_waiting_n(&param_id, out_params, ids.len());
		}
	}

	fn track_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		delivered: bool,
		tracker: &mut Self::Tracker<Out>,
	) {
		for (param_id, _) in deps {
			tracker.track_held(param_id, out_params, delivered);
		}
	}

	fn untrack_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		delivered: bool,
		tracker: &mut Self::Tracker<Out>,
	) {
		for (param_id, _) in deps {
			tracker.untrack_held(param_id, out_params, delivered);
		}
	}

	fn promote_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
		deps: &Self::HeldDeps,
		out_params: &Out,
		tracker: &mut Self::Tracker<Out>,
	) {
		for (param_id, _) in deps {
			tracker.promote_held(param_id, out_params);
		}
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
		on_entry: &mut impl FnMut(&Out, DirtiedTick, bool, bool),
	) {
		tracker.for_each_held_dirtied(dirtied, on_entry);
	}

	fn release_deps(deps: Vec<Self::HeldDeps>, slots: &[Entity], cursor: &mut usize, access: &mut SystemParamItem<'_, '_, Self::Access>) {
		let slot = slots[*cursor];
		*cursor += 1;
		let total: usize = deps.iter().map(|d| d.len()).sum();
		if total == 0 { return; }
		let mut releases: SmallVec<[(ParamId, DirtyState); 8]> = SmallVec::with_capacity(total);
		for vec in &deps {
			releases.extend_from_slice(vec);
		}
		S::release(access, slot, &releases);
	}
}

// ParamSet permits repeated sources in one query. Nest pairs so the tuple
// supports all twelve slots even though Bevy has eight ParamSet accessors.
macro_rules! slot_params {
	($access:ident;) => { () };
	($access:ident; $first:ident $(, $rest:ident)*) => { ParamSet<'static, 'static, ($first::$access, slot_params!($access; $($rest),*))> };
}

macro_rules! slot_access {
	($set:expr, 0) => {
		$set.p0()
	};
	($set:expr, 1) => {
		slot_access!($set.p1(), 0)
	};
	($set:expr, 2) => {
		slot_access!($set.p1(), 1)
	};
	($set:expr, 3) => {
		slot_access!($set.p1(), 2)
	};
	($set:expr, 4) => {
		slot_access!($set.p1(), 3)
	};
	($set:expr, 5) => {
		slot_access!($set.p1(), 4)
	};
	($set:expr, 6) => {
		slot_access!($set.p1(), 5)
	};
	($set:expr, 7) => {
		slot_access!($set.p1(), 6)
	};
	($set:expr, 8) => {
		slot_access!($set.p1(), 7)
	};
	($set:expr, 9) => {
		slot_access!($set.p1(), 8)
	};
	($set:expr, 10) => {
		slot_access!($set.p1(), 9)
	};
	($set:expr, 11) => {
		slot_access!($set.p1(), 10)
	};
}

macro_rules! impl_node_query_tuple {
	($(($index:tt, $query:ident)),*) => {
		#[allow(unused_variables, unused_mut, non_snake_case, clippy::unused_unit)]
		impl<$($query: NodeQuery,)*> NodeQuery for ($($query,)*) {
			const SLOT_COUNT: usize = 0 $(+ $query::SLOT_COUNT)*;
			type Access = slot_params!(Access; $($query),*);
			type DirtyAccess = slot_params!(DirtyAccess; $($query),*);
			type Params = ($($query::Params,)*);
			type Output = ($($query::Output,)*);
			type State = ($($query::State,)*);
			type HeldDeps = ($($query::HeldDeps,)*);
			type Completed = ($($query::Completed,)*);
			type Dirtied = ($($query::Dirtied,)*);
			type Tracker<Out: Eq + Hash + Clone + Send + Sync + 'static> = ($($query::Tracker<Out>,)*);

			fn register_and_spawn_slots(app: &mut App, slots: &mut Vec<Entity>) {
				$($query::register_and_spawn_slots(app, slots);)*
			}

			fn upstream_cancels(out: &mut Vec<InternedSystemSet>) {
				$($query::upstream_cancels(out);)*
			}

			fn drain_dirtied(
				slots: &[Entity],
				cursor: &mut usize,
				access: &mut SystemParamItem<'_, '_, Self::DirtyAccess>,
				out: &mut Self::Dirtied,
			) {
				$($query::drain_dirtied(slots, cursor, &mut slot_access!(access, $index), &mut out.$index);)*
			}

			fn drain_completed(
				slots: &[Entity],
				cursor: &mut usize,
				access: &mut SystemParamItem<'_, '_, Self::Access>,
				out: &mut Self::Completed,
			) {
				$($query::drain_completed(slots, cursor, &mut slot_access!(access, $index), &mut out.$index);)*
			}

			fn begin_runs(
				requests: &[(&Self::Params, DirtyState, u64)],
				wake_inbox: &Arc<Mutex<Vec<u64>>>,
				slots: &[Entity],
				cursor: &mut usize,
				access: &mut SystemParamItem<'_, '_, Self::Access>,
				out: &mut Vec<(Self::State, Self::HeldDeps)>,
			) {
				if requests.is_empty() {
					*cursor += Self::SLOT_COUNT;
					return;
				}
				let count = requests.len();
				let ($(mut $query,)*) = ($(Vec::<(&$query::Params, DirtyState, u64)>::with_capacity(count),)*);
				for &(params, allowed_tick, run_id) in requests {
					$($query.push((&params.$index, allowed_tick, run_id));)*
				}
				let ($(mut $query,)*) = ($({
					let mut tmp = Vec::with_capacity(count);
					$query::begin_runs(&$query, wake_inbox, slots, cursor, &mut slot_access!(access, $index), &mut tmp);
					tmp.into_iter()
				},)*);
				out.reserve(count);
				for _ in 0..count {
					let items = ($($query.next().expect("Matched run count"),)*);
					out.push((($(items.$index.0,)*), ($(items.$index.1,)*)));
				}
			}

			fn advance<Out: Eq + Hash + Clone + Send + Sync + 'static>(
				state: &mut Self::State,
				allowed_tick: DirtyState,
				completed: &Self::Completed,
				out_params: &Out,
				tracker: &mut Self::Tracker<Out>,
			) {
				$($query::advance(&mut state.$index, allowed_tick, &completed.$index, out_params, &mut tracker.$index);)*
			}

			fn is_ready(state: &Self::State) -> bool {
				true $(&& $query::is_ready(&state.$index))*
			}

			fn take_output(
				state: &mut Self::State,
				allowed_tick: DirtyState,
			) -> (Self::Output, DirtyState) {
				let mut min_dirty = DirtyState::UpToDate;
				let output = ($({
					let (item, dirty) = $query::take_output(&mut state.$index, allowed_tick);
					min_dirty = min_dirty.min(dirty);
					item
				},)*);
				(output, min_dirty)
			}

			fn pump<Out: Eq + Hash + Clone + Send + Sync + 'static>(
				state: &mut Self::State,
				deps: &mut Self::HeldDeps,
				completed: &Self::Completed,
				out_params: &Out,
				tracker: &mut Self::Tracker<Out>,
				slots: &[Entity],
				cursor: &mut usize,
				access: &mut SystemParamItem<'_, '_, Self::Access>,
				run_dirty: &mut DirtyState,
			) {
				$($query::pump(&mut state.$index, &mut deps.$index, &completed.$index, out_params, &mut tracker.$index, slots, cursor, &mut slot_access!(access, $index), run_dirty);)*
			}

			fn track_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
				state: &Self::State,
				out_params: &Out,
				tracker: &mut Self::Tracker<Out>,
			) {
				$($query::track_waiting(&state.$index, out_params, &mut tracker.$index);)*
			}

			fn untrack_waiting<Out: Eq + Hash + Clone + Send + Sync + 'static>(
				state: &Self::State,
				out_params: &Out,
				tracker: &mut Self::Tracker<Out>,
			) {
				$($query::untrack_waiting(&state.$index, out_params, &mut tracker.$index);)*
			}

			fn track_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
				deps: &Self::HeldDeps,
				out_params: &Out,
				delivered: bool,
				tracker: &mut Self::Tracker<Out>,
			) {
				$($query::track_held(&deps.$index, out_params, delivered, &mut tracker.$index);)*
			}

			fn untrack_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
				deps: &Self::HeldDeps,
				out_params: &Out,
				delivered: bool,
				tracker: &mut Self::Tracker<Out>,
			) {
				$($query::untrack_held(&deps.$index, out_params, delivered, &mut tracker.$index);)*
			}

			fn promote_held<Out: Eq + Hash + Clone + Send + Sync + 'static>(
				deps: &Self::HeldDeps,
				out_params: &Out,
				tracker: &mut Self::Tracker<Out>,
			) {
				$($query::promote_held(&deps.$index, out_params, &mut tracker.$index);)*
			}

			fn collect_waiting_completed<Out: Eq + Hash + Clone + Send + Sync + 'static>(
				completed: &Self::Completed,
				tracker: &Self::Tracker<Out>,
				on_ready: &mut impl FnMut(&Out),
			) {
				$($query::collect_waiting_completed(&completed.$index, &tracker.$index, on_ready);)*
			}

			fn collect_dirtied<Out: Eq + Hash + Clone + Send + Sync + 'static>(
				dirtied: &Self::Dirtied,
				tracker: &Self::Tracker<Out>,
				on_entry: &mut impl FnMut(&Out, DirtiedTick, bool, bool),
			) {
				$($query::collect_dirtied(&dirtied.$index, &tracker.$index, on_entry);)*
			}

			fn release_deps(
				deps: Vec<Self::HeldDeps>,
				slots: &[Entity],
				cursor: &mut usize,
				access: &mut SystemParamItem<'_, '_, Self::Access>,
			) {
				if deps.is_empty() {
					*cursor += Self::SLOT_COUNT;
					return;
				}
				let ($(mut $query,)*) = ($(Vec::<$query::HeldDeps>::with_capacity(deps.len()),)*);
				for d in deps {
					$($query.push(d.$index);)*
				}
				$($query::release_deps($query, slots, cursor, &mut slot_access!(access, $index));)*
			}
		}
	};
}

all_tuples_enumerated!(impl_node_query_tuple, 0, 12, Q);

// ============================ QueryMapper ============================

/// Maps output `Params` into a [`NodeQuery::Params`].
pub trait QueryMapper<Params, Q: NodeQuery>: Send + Sync + 'static {
	fn map(&self, params: &Params) -> Q::Params;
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
	($(($index:tt, $query:ident, $M:ident)),*) => {
		#[allow(unused_variables, clippy::unused_unit)]
		impl<Params, $($query: NodeQuery, $M: QueryMapper<Params, $query>),*> QueryMapper<Params, ($($query,)*)> for ($($M,)*) {
			fn map(&self, params: &Params) -> ($($query::Params,)*) {
				($(self.$index.map(params),)*)
			}
		}
	};
}

all_tuples_enumerated!(impl_query_mapper_tuple, 0, 12, Q, M);
