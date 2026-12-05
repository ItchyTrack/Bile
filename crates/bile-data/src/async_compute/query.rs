use std::{
	marker::PhantomData,
	pin::Pin,
	sync::{Arc, Mutex},
	task::{Context, Poll, Waker},
};

use bevy::prelude::*;
use rustc_hash::FxHashMap;

use crate::{DirtyState, dyn_system_params::DynSystemParams};
use super::query_source::{AsyncQueryParams, QuerySource};

// ============================ QueryBatch (for Before<B>) ============================

/// A composable query batch resolved *before* compute starts, via [`Before<B>`].
pub trait QueryBatch: Send + Sync + 'static {
	const SLOT_COUNT: usize;
	type Params: Clone + Send + Sync + 'static;
	type Output: Send + Sync + 'static;
	type State: Send + Sync + 'static;
	type HeldDeps: Send + Sync + 'static;
	type Completed: Send + 'static;
	type Dirtied: Send + 'static;

	fn register_and_spawn_slots(app: &mut App, slots: &mut Vec<Entity>);

	fn drain_dirtied(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
	) -> Self::Dirtied;

	fn drain_completed(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
	) -> Self::Completed;

	fn begin(
		params: Self::Params,
		allowed_tick: DirtyState,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
	) -> (Self::State, Self::HeldDeps);

	fn advance(state: &mut Self::State, allowed_tick: DirtyState, completed: &Self::Completed);

	fn is_ready(state: &Self::State) -> bool;

	fn take_output(state: Self::State) -> (Self::Output, DirtyState);

	fn check_dirtied(deps: &Self::HeldDeps, dirtied: &Self::Dirtied) -> Option<u64>;

	fn release(
		deps: Self::HeldDeps,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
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
	type Completed = Vec<(S::Params, DirtyState, S::Output)>;
	type Dirtied = Vec<(S::Params, u64)>;

	fn register_and_spawn_slots(app: &mut App, slots: &mut Vec<Entity>) {
		slots.push(S::register_and_spawn_slot(app));
	}

	fn drain_dirtied(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
	) -> Self::Dirtied {
		let slot = slots[*cursor];
		*cursor += 1;
		S::drain_dirtied(dyn_params, slot)
	}

	fn drain_completed(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
	) -> Self::Completed {
		let slot = slots[*cursor];
		*cursor += 1;
		S::drain_completed(dyn_params, slot)
	}

	fn begin(
		params: Self::Params,
		allowed_tick: DirtyState,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
	) -> (Self::State, Self::HeldDeps) {
		let slot = slots[*cursor];
		*cursor += 1;
		let immediate = S::acquire(dyn_params, slot, &params, allowed_tick)
			.filter(|(_, dirty_state)| dirty_state.satisfies(allowed_tick));
		let held = (params.clone(), allowed_tick);
		(SingleBatchState { params, result: immediate }, held)
	}

	fn advance(state: &mut Self::State, allowed_tick: DirtyState, completed: &Self::Completed) {
		if state.result.is_some() { return; }
		for (params, dirty_state, output) in completed {
			if params == &state.params && dirty_state.satisfies(allowed_tick) {
				state.result = Some((output.clone(), *dirty_state));
				break;
			}
		}
	}

	fn is_ready(state: &Self::State) -> bool {
		state.result.is_some()
	}

	fn take_output(state: Self::State) -> (Self::Output, DirtyState) {
		state.result.expect("QueryBatch::take_output called before ready")
	}

	fn check_dirtied((held_params, _): &Self::HeldDeps, dirtied: &Self::Dirtied) -> Option<u64> {
		dirtied.iter().filter(|(p, _)| p == held_params).map(|&(_, tick)| tick).min()
	}

	fn release(
		(params, allowed_tick): Self::HeldDeps,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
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

	fn register_and_spawn_slots(app: &mut App, slots: &mut Vec<Entity>) {
		B::register_and_spawn_slots(app, slots);
	}

	fn drain_dirtied(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
	) -> Self::Dirtied {
		B::drain_dirtied(slots, cursor, dyn_params)
	}

	fn drain_completed(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
	) -> Self::Completed {
		B::drain_completed(slots, cursor, dyn_params)
	}

	fn begin(
		params: Self::Params,
		allowed_tick: DirtyState,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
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

	fn advance(state: &mut Self::State, allowed_tick: DirtyState, completed: &Self::Completed) {
		if let Some(state) = state {
			B::advance(state, allowed_tick, completed);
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

	fn check_dirtied(deps: &Self::HeldDeps, dirtied: &Self::Dirtied) -> Option<u64> {
		deps.as_ref().and_then(|d| B::check_dirtied(d, dirtied))
	}

	fn release(
		deps: Self::HeldDeps,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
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

	fn register_and_spawn_slots(app: &mut App, slots: &mut Vec<Entity>) {
		B::register_and_spawn_slots(app, slots);
	}

	fn drain_dirtied(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
	) -> Self::Dirtied {
		B::drain_dirtied(slots, cursor, dyn_params)
	}

	fn drain_completed(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
	) -> Self::Completed {
		B::drain_completed(slots, cursor, dyn_params)
	}

	fn begin(
		params: Self::Params,
		allowed_tick: DirtyState,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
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

	fn advance(state: &mut Self::State, allowed_tick: DirtyState, completed: &Self::Completed) {
		for item in state.iter_mut() {
			B::advance(item, allowed_tick, completed);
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

	fn check_dirtied(deps: &Self::HeldDeps, dirtied: &Self::Dirtied) -> Option<u64> {
		deps.iter().filter_map(|d| B::check_dirtied(d, dirtied)).min()
	}

	fn release(
		deps: Self::HeldDeps,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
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
}

impl<S: QuerySource> Default for DuringSharedInner<S> {
	fn default() -> Self {
		Self {
			next_call_id: 0,
			outgoing: Vec::new(),
			cancelled: Vec::new(),
			results: FxHashMap::default(),
			wakers: FxHashMap::default(),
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
		}
	}
}

pub struct DuringRunState<S: QuerySource> {
	shared: Arc<Mutex<DuringSharedInner<S>>>,
	waiting: FxHashMap<u64, WaitingDuringCall<S>>,
}

impl<S: QuerySource> Default for DuringRunState<S> {
	fn default() -> Self {
		Self {
			shared: Arc::new(Mutex::new(DuringSharedInner::default())),
			waiting: FxHashMap::default(),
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
	type DuringState: Default + Send + Sync + 'static;
	type HeldDeps: Send + Sync + 'static;
	type Completed: Send + 'static;
	type Dirtied: Send + 'static;

	fn make_node_input<Params: Send + Sync + 'static, Sender: Send + Sync + 'static>(
		params: Params,
		input: Self::Input,
		sender: Sender,
	) -> Self::NodeInput<Params, Sender>;

	fn register_and_spawn_slots(app: &mut App, slots: &mut Vec<Entity>);

	fn drain_dirtied(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
	) -> Self::Dirtied;

	fn drain_completed(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
	) -> Self::Completed;

	fn begin_run(
		before_params: Self::BeforeParams,
		allowed_tick: DirtyState,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
	) -> (Self::BeforeState, Self::DuringState, Self::HeldDeps);

	fn advance_before(before: &mut Self::BeforeState, allowed_tick: DirtyState, completed: &Self::Completed);

	fn is_before_ready(before: &Self::BeforeState) -> bool;

	fn take_input(
		before: Self::BeforeState,
		during: &Self::DuringState,
		allowed_tick: DirtyState,
	) -> (Self::Input, DirtyState);

	fn pump_during(
		during: &mut Self::DuringState,
		deps: &mut Self::HeldDeps,
		completed: &Self::Completed,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
		run_dirty: &mut DirtyState,
	);

	fn check_dirtied(deps: &Self::HeldDeps, dirtied: &Self::Dirtied) -> Option<u64>;

	fn release_deps(
		deps: Self::HeldDeps,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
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

	fn make_node_input<Params: Send + Sync + 'static, Sender: Send + Sync + 'static>(
		params: Params,
		(): (),
		sender: Sender,
	) -> (Params, Sender) {
		(params, sender)
	}

	fn register_and_spawn_slots(_app: &mut App, _slots: &mut Vec<Entity>) {}
	fn drain_dirtied(_: &[Entity], _: &mut usize, _: &mut DynSystemParams<AsyncQueryParams>) {}
	fn drain_completed(_: &[Entity], _: &mut usize, _: &mut DynSystemParams<AsyncQueryParams>) {}
	fn begin_run(
		(): (),
		_: DirtyState,
		_: &[Entity],
		_: &mut usize,
		_: &mut DynSystemParams<AsyncQueryParams>,
	) -> ((), (), ()) {
		((), (), ())
	}
	fn advance_before(_: &mut (), _: DirtyState, _: &()) {}
	fn is_before_ready(_: &()) -> bool { true }
	fn take_input((): (), _: &(), _: DirtyState) -> ((), DirtyState) { ((), DirtyState::UpToDate) }
	fn pump_during(
		_: &mut (),
		_: &mut (),
		_: &(),
		_: &[Entity],
		_: &mut usize,
		_: &mut DynSystemParams<AsyncQueryParams>,
		_: &mut DirtyState,
	) {}
	fn check_dirtied(_: &(), _: &()) -> Option<u64> { None }
	fn release_deps((): (), _: &[Entity], _: &mut usize, _: &mut DynSystemParams<AsyncQueryParams>) {}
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

	fn make_node_input<Params: Send + Sync + 'static, Sender: Send + Sync + 'static>(
		params: Params,
		input: B::Output,
		sender: Sender,
	) -> (Params, B::Output, Sender) {
		(params, input, sender)
	}

	fn register_and_spawn_slots(app: &mut App, slots: &mut Vec<Entity>) {
		B::register_and_spawn_slots(app, slots);
	}

	fn drain_dirtied(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
	) -> Self::Dirtied {
		B::drain_dirtied(slots, cursor, dyn_params)
	}

	fn drain_completed(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
	) -> Self::Completed {
		B::drain_completed(slots, cursor, dyn_params)
	}

	fn begin_run(
		before_params: Self::BeforeParams,
		allowed_tick: DirtyState,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
	) -> (Self::BeforeState, Self::DuringState, Self::HeldDeps) {
		let (state, deps) = B::begin(before_params, allowed_tick, slots, cursor, dyn_params);
		(state, (), deps)
	}

	fn advance_before(before: &mut Self::BeforeState, allowed_tick: DirtyState, completed: &Self::Completed) {
		B::advance(before, allowed_tick, completed);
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

	fn pump_during(
		_: &mut Self::DuringState,
		_: &mut Self::HeldDeps,
		_: &Self::Completed,
		slots: &[Entity],
		cursor: &mut usize,
		_: &mut DynSystemParams<AsyncQueryParams>,
		_: &mut DirtyState,
	) {
		let _ = slots;
		*cursor += B::SLOT_COUNT;
	}

	fn check_dirtied(deps: &Self::HeldDeps, dirtied: &Self::Dirtied) -> Option<u64> {
		B::check_dirtied(deps, dirtied)
	}

	fn release_deps(
		deps: Self::HeldDeps,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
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
	type Completed = Vec<(S::Params, DirtyState, S::Output)>;
	type Dirtied = Vec<(S::Params, u64)>;

	fn make_node_input<Params: Send + Sync + 'static, Sender: Send + Sync + 'static>(
		params: Params,
		input: DuringQuery<S>,
		sender: Sender,
	) -> (Params, DuringQuery<S>, Sender) {
		(params, input, sender)
	}

	fn register_and_spawn_slots(app: &mut App, slots: &mut Vec<Entity>) {
		slots.push(S::register_and_spawn_slot(app));
	}

	fn drain_dirtied(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
	) -> Self::Dirtied {
		let slot = slots[*cursor];
		*cursor += 1;
		S::drain_dirtied(dyn_params, slot)
	}

	fn drain_completed(
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
	) -> Self::Completed {
		let slot = slots[*cursor];
		*cursor += 1;
		S::drain_completed(dyn_params, slot)
	}

	fn begin_run(
		(): (),
		_: DirtyState,
		slots: &[Entity],
		cursor: &mut usize,
		_: &mut DynSystemParams<AsyncQueryParams>,
	) -> ((), Self::DuringState, Self::HeldDeps) {
		let _ = slots[*cursor];
		*cursor += 1;
		((), DuringRunState::default(), Vec::new())
	}

	fn advance_before(_: &mut (), _: DirtyState, _: &Self::Completed) {}

	fn is_before_ready(_: &()) -> bool { true }

	fn take_input(
		(): (),
		during: &Self::DuringState,
		allowed_tick: DirtyState,
	) -> (Self::Input, DirtyState) {
		(DuringQuery { shared: during.shared.clone(), default_allowed_tick: allowed_tick }, DirtyState::UpToDate)
	}

	fn pump_during(
		during: &mut Self::DuringState,
		deps: &mut Self::HeldDeps,
		completed: &Self::Completed,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
		run_dirty: &mut DirtyState,
	) {
		let slot = slots[*cursor];
		*cursor += 1;
		let outgoing = {
			let mut inner = during.shared.lock().unwrap();
			for call_id in inner.cancelled.drain(..) {
				during.waiting.remove(&call_id);
			}
			std::mem::take(&mut inner.outgoing)
		};

		let mut ready_to_deliver: Vec<(u64, S::Output, Waker)> = Vec::new();
		for call in outgoing {
			deps.push((call.params.clone(), call.allowed_tick));
			if let Some((output, dirty_state)) = S::acquire(dyn_params, slot, &call.params, call.allowed_tick)
				&& dirty_state.satisfies(call.allowed_tick)
			{
				*run_dirty = (*run_dirty).min(dirty_state);
				ready_to_deliver.push((call.call_id, output, call.waker));
			} else {
				during.waiting.insert(call.call_id, WaitingDuringCall {
					params: call.params,
					allowed_tick: call.allowed_tick,
					waker: call.waker,
				});
			}
		}

		if !during.waiting.is_empty() && !completed.is_empty() {
			let mut resolved = Vec::new();
			for (&call_id, wait) in &during.waiting {
				if let Some((_, dirty_state, output)) = completed
					.iter()
					.find(|(params, dirty_state, _)| params == &wait.params && dirty_state.satisfies(wait.allowed_tick))
				{
					*run_dirty = (*run_dirty).min(*dirty_state);
					resolved.push((call_id, output.clone()));
				}
			}
			for (call_id, output) in resolved {
				if let Some(wait) = during.waiting.remove(&call_id) {
					ready_to_deliver.push((call_id, output, wait.waker));
				}
			}
		}

		if !ready_to_deliver.is_empty() {
			let to_wake: Vec<Waker> = {
				let mut inner = during.shared.lock().unwrap();
				ready_to_deliver
					.into_iter()
					.map(|(call_id, output, waker)| {
						inner.results.insert(call_id, output);
						inner.wakers.remove(&call_id).unwrap_or(waker)
					})
					.collect()
			};
			for waker in to_wake {
				waker.wake();
			}
		}
	}

	fn check_dirtied(deps: &Self::HeldDeps, dirtied: &Self::Dirtied) -> Option<u64> {
		dirtied
			.iter()
			.filter(|(p, _)| deps.iter().any(|(held, _)| held == p))
			.map(|&(_, tick)| tick)
			.min()
	}

	fn release_deps(
		deps: Self::HeldDeps,
		slots: &[Entity],
		cursor: &mut usize,
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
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

			fn make_node_input<Params: Send + Sync + 'static, Sender: Send + Sync + 'static>(
				params: Params,
				input: Self::Input,
				sender: Sender,
			) -> (Params, Self::Input, Sender) {
				(params, input, sender)
			}

			fn register_and_spawn_slots(app: &mut App, slots: &mut Vec<Entity>) {
				$($Q::register_and_spawn_slots(app, slots);)+
			}

			fn drain_dirtied(
				slots: &[Entity],
				cursor: &mut usize,
				dyn_params: &mut DynSystemParams<AsyncQueryParams>,
			) -> Self::Dirtied {
				($($Q::drain_dirtied(slots, cursor, dyn_params),)+)
			}

			fn drain_completed(
				slots: &[Entity],
				cursor: &mut usize,
				dyn_params: &mut DynSystemParams<AsyncQueryParams>,
			) -> Self::Completed {
				($($Q::drain_completed(slots, cursor, dyn_params),)+)
			}

			fn begin_run(
				before_params: Self::BeforeParams,
				allowed_tick: DirtyState,
				slots: &[Entity],
				cursor: &mut usize,
				dyn_params: &mut DynSystemParams<AsyncQueryParams>,
			) -> (Self::BeforeState, Self::DuringState, Self::HeldDeps) {
				let res = ($($Q::begin_run(before_params.$idx, allowed_tick, slots, cursor, dyn_params),)+);
				(($(res.$idx.0,)+), ($(res.$idx.1,)+), ($(res.$idx.2,)+))
			}

			fn advance_before(before: &mut Self::BeforeState, allowed_tick: DirtyState, completed: &Self::Completed) {
				$($Q::advance_before(&mut before.$idx, allowed_tick, &completed.$idx);)+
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

			fn pump_during(
				during: &mut Self::DuringState,
				deps: &mut Self::HeldDeps,
				completed: &Self::Completed,
				slots: &[Entity],
				cursor: &mut usize,
				dyn_params: &mut DynSystemParams<AsyncQueryParams>,
				run_dirty: &mut DirtyState,
			) {
				$($Q::pump_during(&mut during.$idx, &mut deps.$idx, &completed.$idx, slots, cursor, dyn_params, run_dirty);)+
			}

			fn check_dirtied(deps: &Self::HeldDeps, dirtied: &Self::Dirtied) -> Option<u64> {
				let mut min_tick: Option<u64> = None;
				$(
					if let Some(tick) = $Q::check_dirtied(&deps.$idx, &dirtied.$idx) {
						min_tick = Some(min_tick.map_or(tick, |prev| prev.min(tick)));
					}
				)+
				min_tick
			}

			fn release_deps(
				deps: Self::HeldDeps,
				slots: &[Entity],
				cursor: &mut usize,
				dyn_params: &mut DynSystemParams<AsyncQueryParams>,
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
