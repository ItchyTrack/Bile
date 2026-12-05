use std::{
	collections::BTreeSet,
	future::Future,
	marker::PhantomData,
	sync::{Arc, Mutex, atomic::{AtomicBool, AtomicUsize, Ordering}},
};

use bevy::{
	ecs::{component::Mutable, system::{SystemParam, SystemParamFunction}},
	prelude::*,
	tasks::{AsyncComputeTaskPool, Task, futures::check_ready},
};
use bevy_trait_query::RegisterExt;
use rustc_hash::FxHashMap;

use crate::{
	BileDataSchedule, BileDataSystemSet, DataType, DirtyState, Request,
	btree_drain,
	cancel_range::in_cancel_range,
	dyn_system_params::DynSystemParams,
	streaming::api as streaming_api,
};
use super::super::{
	builder::{AsyncComputeBuilder, ComputeTarget, CostFn, register_node_once},
	main_thread::BatchParam,
	query::{NodeQuery, QueryMapper},
	query_source::AsyncQueryParams,
};

struct StreamSenderInner<DT: DataType> {
	parts: Mutex<Vec<DT::Data>>,
	has_parts: AtomicBool,
	cancelled: AtomicBool,
	sender_count: AtomicUsize,
}

/// Handle passed into `streaming` and `streaming::gather` async compute tasks to emit parts incrementally.
pub struct StreamSender<DT: DataType> {
	inner: Arc<StreamSenderInner<DT>>,
}

impl<DT: DataType> Clone for StreamSender<DT> {
	fn clone(&self) -> Self {
		self.inner.sender_count.fetch_add(1, Ordering::Relaxed);
		Self { inner: self.inner.clone() }
	}
}

impl<DT: DataType> Drop for StreamSender<DT> {
	fn drop(&mut self) {
		self.inner.sender_count.fetch_sub(1, Ordering::AcqRel);
	}
}

impl<DT: DataType> StreamSender<DT> {
	/// Returns `true` if the node run has been cancelled or superseded.
	pub fn is_cancelled(&self) -> bool {
		self.inner.cancelled.load(Ordering::Acquire)
	}

	/// Queues one streamed part to be delivered on the next `BileDataSchedule::PassData` run.
	pub fn push(&self, data: DT::Data) {
		let mut parts = self.inner.parts.lock().unwrap();
		parts.push(data);
		self.inner.has_parts.store(true, Ordering::Release);
	}
}

#[doc(hidden)]
pub struct StreamContext<DT: DataType> {
	inner: Arc<StreamSenderInner<DT>>,
}

impl<DT: DataType> Clone for StreamContext<DT> {
	fn clone(&self) -> Self {
		Self { inner: self.inner.clone() }
	}
}

impl<DT: DataType> StreamContext<DT> {
	pub(crate) fn new() -> Self {
		Self {
			inner: Arc::new(StreamSenderInner {
				parts: Mutex::new(Vec::new()),
				has_parts: AtomicBool::new(false),
				cancelled: AtomicBool::new(false),
				sender_count: AtomicUsize::new(0),
			}),
		}
	}

	pub(crate) fn make_sender(&self) -> StreamSender<DT> {
		self.inner.sender_count.fetch_add(1, Ordering::Relaxed);
		StreamSender { inner: self.inner.clone() }
	}

	pub(crate) fn cancel(&self) {
		self.inner.cancelled.store(true, Ordering::Release);
	}

	pub(crate) fn can_finish(&self, task_done: bool) -> bool {
		task_done && self.inner.sender_count.load(Ordering::Acquire) == 0
	}

	fn drain(&self) -> Vec<DT::Data> {
		if !self.inner.has_parts.load(Ordering::Acquire) {
			return Vec::new();
		}
		let mut parts = self.inner.parts.lock().unwrap();
		self.inner.has_parts.store(false, Ordering::Release);
		std::mem::take(&mut *parts)
	}
}

struct ActiveStream {
	stream_id: streaming_api::StreamId,
	allowed_tick: DirtyState,
	passed: bool,
}

#[derive(Default)]
pub struct StreamEntryState {
	streams: Vec<ActiveStream>,
	held: BTreeSet<DirtyState>,
}

impl StreamEntryState {
	fn on_request(&mut self, stream_id: streaming_api::StreamId, allowed_tick: DirtyState) {
		self.streams.push(ActiveStream { stream_id, allowed_tick, passed: false });
	}

	fn on_cancel(&mut self, latest: DirtyState, oldest: Option<u64>) {
		self.streams.retain(|s| !in_cancel_range(s.allowed_tick, latest, oldest));
		btree_drain::set_drain_range(&mut self.held, crate::cancel_range::cancel_range(latest, oldest));
	}

	fn target_tick(&self) -> Option<DirtyState> {
		self.streams.iter().map(|s| s.allowed_tick).max()
	}

	fn any_waiting_satisfied(&self, dirty_state: DirtyState) -> bool {
		self.streams.iter().any(|s| dirty_state.satisfies(s.allowed_tick))
	}

	fn is_active(&self) -> bool {
		!self.streams.is_empty() || !self.held.is_empty()
	}

	fn should_notify_dirty(&self) -> bool {
		!self.held.is_empty() || self.streams.iter().any(|s| s.passed)
	}
}

pub(crate) enum StreamPassOp<D> {
	Push(streaming_api::StreamId, DirtyState, D),
	Finish(streaming_api::StreamId),
}

fn stream_pump_parts<DT: DataType>(
	entry: &mut StreamEntryState,
	context: &StreamContext<DT>,
	run_dirty: DirtyState,
	mut emit: impl FnMut(StreamPassOp<DT::Data>),
) -> bool {
	let parts = context.drain();
	let mut touched = false;
	let mut i = 0;
	while i < entry.streams.len() {
		if run_dirty.satisfies(entry.streams[i].allowed_tick) {
			let stream_id = entry.streams[i].stream_id;
			if !parts.is_empty() {
				entry.streams[i].passed = true;
				touched = true;
				for part in &parts {
					emit(StreamPassOp::Push(stream_id, run_dirty, part.clone()));
				}
			}
			i += 1;
		} else if entry.streams[i].passed {
			let stream = entry.streams.swap_remove(i);
			emit(StreamPassOp::Finish(stream.stream_id));
			entry.held.insert(stream.allowed_tick);
			touched = true;
		} else {
			i += 1;
		}
	}
	touched
}

fn stream_on_finish<DT: DataType>(
	entry: &mut StreamEntryState,
	context: StreamContext<DT>,
	run_dirty: DirtyState,
	mut emit: impl FnMut(StreamPassOp<DT::Data>),
) -> bool {
	let mut finished_any = stream_pump_parts(entry, &context, run_dirty, &mut emit);
	let mut i = 0;
	while i < entry.streams.len() {
		if run_dirty.satisfies(entry.streams[i].allowed_tick) || entry.streams[i].passed {
			let stream = entry.streams.swap_remove(i);
			emit(StreamPassOp::Finish(stream.stream_id));
			entry.held.insert(stream.allowed_tick);
			finished_any = true;
		} else {
			i += 1;
		}
	}
	finished_any
}

fn stream_on_stale_abort(
	entry: &mut StreamEntryState,
	mut finish: impl FnMut(streaming_api::StreamId),
) {
	let mut i = 0;
	while i < entry.streams.len() {
		if entry.streams[i].passed {
			let stream = entry.streams.swap_remove(i);
			finish(stream.stream_id);
			entry.held.insert(stream.allowed_tick);
		} else {
			i += 1;
		}
	}
}

pub(crate) enum StreamEvent<DT: DataType> {
	Request(streaming_api::StreamId, Request<DT>),
	Cancel(DT::Params, DirtyState, Option<u64>),
}

enum StreamRunPhase<Q: NodeQuery, DT: DataType> {
	WaitingBefore {
		before: Q::BeforeState,
		during: Q::DuringState,
	},
	Running {
		during: Q::DuringState,
		context: StreamContext<DT>,
		task: Option<Task<()>>,
		task_done: bool,
		delivered_in_flight: bool,
	},
}

fn cancel_stream_phase<Q: NodeQuery, DT: DataType>(phase: &StreamRunPhase<Q, DT>) {
	if let StreamRunPhase::Running { context, .. } = phase {
		context.cancel();
	}
}

struct StreamActiveRun<Q: NodeQuery, DT: DataType> {
	target_tick: DirtyState,
	dirty_state: DirtyState,
	deps: Q::HeldDeps,
	phase: StreamRunPhase<Q, DT>,
}

struct StreamParamEntry<Q: NodeQuery, DT: DataType> {
	stream: StreamEntryState,
	active_run: Option<StreamActiveRun<Q, DT>>,
	delivered_deps: Option<Q::HeldDeps>,
	stale_abort: bool,
}

impl<Q: NodeQuery, DT: DataType> Default for StreamParamEntry<Q, DT> {
	fn default() -> Self {
		Self {
			stream: StreamEntryState::default(),
			active_run: None,
			delivered_deps: None,
			stale_abort: false,
		}
	}
}

struct StreamPendingSpawn<DT: DataType, Q: NodeQuery> {
	params: DT::Params,
	input: Q::Input,
	context: StreamContext<DT>,
}

/// Shared state composed by [`StreamAsyncNode`] and [`GatherAsyncNode`](super::GatherAsyncNode).
pub(crate) struct StreamCore<DT: DataType, Q: NodeQuery, Map, Func> {
	pub(crate) cost: CostFn<DT>,
	map: Map,
	func: Option<Func>,
	slots: Vec<Entity>,
	pub(crate) events: Vec<StreamEvent<DT>>,
	entries: FxHashMap<DT::Params, StreamParamEntry<Q, DT>>,
	pending_spawns: Vec<StreamPendingSpawn<DT, Q>>,
	to_release: Vec<Q::HeldDeps>,
}

impl<DT: DataType, Q: NodeQuery, Map, Func> StreamCore<DT, Q, Map, Func> {
	pub(crate) fn new(app: &mut App, map: Map, cost: CostFn<DT>, func: Func) -> Self {
		let mut slots = Vec::new();
		Q::register_and_spawn_slots(app, &mut slots);
		Self {
			cost,
			map,
			func: Some(func),
			slots,
			events: Vec::new(),
			entries: FxHashMap::default(),
			pending_spawns: Vec::new(),
			to_release: Vec::new(),
		}
	}
}

pub(crate) fn stream_propagate_dirty<C, DT, Q, Map, Func, Dirtier>(
	params: &mut ParamSet<(
		Query<&mut C>,
		DynSystemParams<AsyncQueryParams>,
		Dirtier,
	)>,
	core_ref: impl Fn(&C) -> &StreamCore<DT, Q, Map, Func>,
	mut core_mut: impl FnMut(&mut C) -> &mut StreamCore<DT, Q, Map, Func>,
	mut mark_dirty: impl FnMut(&mut bevy::ecs::system::SystemParamItem<'_, '_, Dirtier>, &DT::Params, u64),
) where
	C: Component<Mutability = Mutable>,
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Dirtier: SystemParam + 'static,
{
	if Q::SLOT_COUNT == 0 { return; }

	let slot_batches: Vec<Vec<Entity>> = params
		.p0()
		.iter()
		.map(|node| core_ref(node).slots.clone())
		.collect();
	if slot_batches.is_empty() { return; }

	let dirtied_per_node: Vec<Q::Dirtied> = {
		let mut dyn_params = params.p1();
		slot_batches
			.iter()
			.map(|slots| Q::drain_dirtied(slots, &mut 0, &mut dyn_params))
			.collect()
	};

	let mut to_mark_dirty = Vec::new();
	{
		let mut nodes = params.p0();
		for (mut node, dirtied) in nodes.iter_mut().zip(dirtied_per_node) {
			let core = core_mut(&mut *node);
			for (out_params, entry) in &mut core.entries {
				if let Some(run) = &mut entry.active_run
					&& let Some(tick) = Q::check_dirtied(&run.deps, &dirtied)
				{
					run.dirty_state = run.dirty_state.min(DirtyState::Dirty { tick });
				}
				if entry.stream.should_notify_dirty()
					&& let Some(deps) = &entry.delivered_deps
					&& let Some(tick) = Q::check_dirtied(deps, &dirtied)
				{
					to_mark_dirty.push((out_params.clone(), tick));
				}
			}
		}
	}

	if !to_mark_dirty.is_empty() {
		let mut dirtier = params.p2();
		for (out_params, tick) in to_mark_dirty {
			mark_dirty(&mut dirtier, &out_params, tick);
		}
	}
}

struct StreamRequestBatch<Q: NodeQuery, DT: DataType> {
	slots: Vec<Entity>,
	to_release: Vec<Q::HeldDeps>,
	running: Vec<(DT::Params, StreamActiveRun<Q, DT>)>,
	to_begin: Vec<(DT::Params, DirtyState, Q::BeforeParams)>,
}

struct StreamBegunRun<Q: NodeQuery, P> {
	out_params: P,
	target_tick: DirtyState,
	before: Q::BeforeState,
	during: Q::DuringState,
	deps: Q::HeldDeps,
}

pub(crate) fn stream_update_requests<C, DT, Q, Map, Func>(
	params: &mut ParamSet<(
		Query<&mut C>,
		DynSystemParams<AsyncQueryParams>,
	)>,
	core_ref: impl Fn(&C) -> &StreamCore<DT, Q, Map, Func>,
	mut core_mut: impl FnMut(&mut C) -> &mut StreamCore<DT, Q, Map, Func>,
) where
	C: Component<Mutability = Mutable>,
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
{
	let slot_batches: Vec<Vec<Entity>> = params
		.p0()
		.iter()
		.map(|node| core_ref(node).slots.clone())
		.collect();
	if slot_batches.is_empty() { return; }

	let initial_to_release: Vec<Vec<Q::HeldDeps>> = {
		let mut nodes = params.p0();
		nodes
			.iter_mut()
			.map(|mut node| std::mem::take(&mut core_mut(&mut *node).to_release))
			.collect()
	};

	let completed_per_node: Vec<Q::Completed> = {
		let mut dyn_params = params.p1();
		for (slots, releases) in slot_batches.iter().zip(initial_to_release) {
			for deps in releases {
				Q::release_deps(deps, slots, &mut 0, &mut dyn_params);
			}
		}
		slot_batches
			.iter()
			.map(|slots| Q::drain_completed(slots, &mut 0, &mut dyn_params))
			.collect()
	};

	// Step 1: apply events, advance `Before` states, queue ready tasks, and extract running/new runs.
	let mut batches: Vec<StreamRequestBatch<Q, DT>> = Vec::with_capacity(slot_batches.len());
	{
		let mut nodes = params.p0();
		for (mut node, completed) in nodes.iter_mut().zip(&completed_per_node) {
			let core = core_mut(&mut *node);
			for event in std::mem::take(&mut core.events) {
				match event {
					StreamEvent::Request(stream_id, request) => {
						core.entries
							.entry(request.params)
							.or_default()
							.stream
							.on_request(stream_id, request.allowed_tick);
					}
					StreamEvent::Cancel(out_params, latest, oldest) => {
						let Some(entry) = core.entries.get_mut(&out_params) else { continue };
						entry.stream.on_cancel(latest, oldest);
						if !entry.stream.is_active() {
							let entry = core.entries.remove(&out_params).expect("just found");
							if let Some(run) = entry.active_run {
								cancel_stream_phase(&run.phase);
								core.to_release.push(run.deps);
							}
							if let Some(deps) = entry.delivered_deps {
								core.to_release.push(deps);
							}
						} else if entry.stream.target_tick().is_none()
							&& let Some(run) = entry.active_run.take()
						{
							cancel_stream_phase(&run.phase);
							core.to_release.push(run.deps);
						}
					}
				}
			}

			let mut running = Vec::new();
			let mut to_begin = Vec::new();
			let entry_keys: Vec<_> = core.entries.keys().cloned().collect();
			for out_params in entry_keys {
				let Some(entry) = core.entries.get_mut(&out_params) else { continue };
				let mut is_running = false;
				if let Some(mut run) = entry.active_run.take() {
					if let StreamRunPhase::WaitingBefore { before, .. } = &mut run.phase {
						Q::advance_before(before, run.target_tick, completed);
					}
					if !entry.stream.any_waiting_satisfied(run.dirty_state) {
						cancel_stream_phase(&run.phase);
						core.to_release.push(run.deps);
						if entry.stream.should_notify_dirty() {
							entry.stale_abort = true;
						}
					} else {
						match run.phase {
							StreamRunPhase::WaitingBefore { before, during } if Q::is_before_ready(&before) => {
								let (input, before_dirty) = Q::take_input(before, &during, run.target_tick);
								run.dirty_state = run.dirty_state.min(before_dirty);
								if entry.stream.any_waiting_satisfied(run.dirty_state) {
									let context = StreamContext::new();
									core.pending_spawns.push(StreamPendingSpawn {
										params: out_params.clone(),
										input,
										context: context.clone(),
									});
									run.phase = StreamRunPhase::Running {
										during,
										context,
										task: None,
										task_done: false,
										delivered_in_flight: false,
									};
									running.push((out_params.clone(), run));
									is_running = true;
								} else {
									core.to_release.push(run.deps);
								}
							}
							StreamRunPhase::WaitingBefore { before, during } => {
								run.phase = StreamRunPhase::WaitingBefore { before, during };
								entry.active_run = Some(run);
							}
							StreamRunPhase::Running { .. } => {
								running.push((out_params.clone(), run));
								is_running = true;
							}
						}
					}
				}
				if entry.active_run.is_none()
					&& !is_running
					&& let Some(target) = entry.stream.target_tick()
				{
					let before_params = core.map.map(&out_params);
					to_begin.push((out_params, target, before_params));
				}
			}

			batches.push(StreamRequestBatch {
				slots: core.slots.clone(),
				to_release: std::mem::take(&mut core.to_release),
				running,
				to_begin,
			});
		}
	}

	// Step 2: release dropped deps, pump active `During` queries, and begin new runs via `dyn_params`.
	let mut begun_per_node: Vec<Vec<StreamBegunRun<Q, DT::Params>>> = Vec::with_capacity(batches.len());
	{
		let mut dyn_params = params.p1();
		for (batch, completed) in batches.iter_mut().zip(&completed_per_node) {
			for deps in std::mem::take(&mut batch.to_release) {
				Q::release_deps(deps, &batch.slots, &mut 0, &mut dyn_params);
			}
			for (_, run) in &mut batch.running {
				if let StreamRunPhase::Running { during, .. } = &mut run.phase {
					Q::pump_during(
						during,
						&mut run.deps,
						completed,
						&batch.slots,
						&mut 0,
						&mut dyn_params,
						&mut run.dirty_state,
					);
				}
			}
			let mut begun = Vec::with_capacity(batch.to_begin.len());
			for (out_params, target_tick, before_params) in std::mem::take(&mut batch.to_begin) {
				let (before, during, deps) = Q::begin_run(
					before_params,
					target_tick,
					&batch.slots,
					&mut 0,
					&mut dyn_params,
				);
				begun.push(StreamBegunRun { out_params, target_tick, before, during, deps });
			}
			begun_per_node.push(begun);
		}
	}

	// Step 3: restore pumped runs and queue any immediately-ready begun runs.
	let mut nodes = params.p0();
	for ((mut node, batch), begun_list) in nodes.iter_mut().zip(batches).zip(begun_per_node) {
		let core = core_mut(&mut *node);
		for (out_params, run) in batch.running {
			let Some(entry) = core.entries.get_mut(&out_params) else {
				cancel_stream_phase(&run.phase);
				core.to_release.push(run.deps);
				continue;
			};
			if entry.stream.any_waiting_satisfied(run.dirty_state) {
				entry.active_run = Some(run);
			} else {
				cancel_stream_phase(&run.phase);
				core.to_release.push(run.deps);
				if entry.stream.should_notify_dirty() {
					entry.stale_abort = true;
				}
			}
		}

		for begun in begun_list {
			let Some(entry) = core.entries.get_mut(&begun.out_params) else {
				core.to_release.push(begun.deps);
				continue;
			};
			if Q::is_before_ready(&begun.before) {
				let (input, before_dirty) = Q::take_input(begun.before, &begun.during, begun.target_tick);
				if entry.stream.any_waiting_satisfied(before_dirty) {
					let context = StreamContext::new();
					core.pending_spawns.push(StreamPendingSpawn {
						params: begun.out_params.clone(),
						input,
						context: context.clone(),
					});
					entry.active_run = Some(StreamActiveRun {
						target_tick: begun.target_tick,
						dirty_state: before_dirty,
						deps: begun.deps,
						phase: StreamRunPhase::Running {
							during: begun.during,
							context,
							task: None,
							task_done: false,
							delivered_in_flight: false,
						},
					});
				} else {
					core.to_release.push(begun.deps);
				}
			} else {
				entry.active_run = Some(StreamActiveRun {
					target_tick: begun.target_tick,
					dirty_state: DirtyState::UpToDate,
					deps: begun.deps,
					phase: StreamRunPhase::WaitingBefore { before: begun.before, during: begun.during },
				});
			}
		}
	}
}

pub(crate) fn stream_spawn_ready_tasks<C, DT, Q, Map, Func, Marker>(
	params: &mut ParamSet<(
		Query<(Entity, &mut C)>,
		BatchParam<'_, '_, Func::Param>,
	)>,
	mut core_mut: impl FnMut(&mut C) -> &mut StreamCore<DT, Q, Map, Func>,
) where
	C: Component<Mutability = Mutable>,
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Marker: 'static,
	Func: SystemParamFunction<Marker, In = In<Q::NodeInput<DT::Params, StreamSender<DT>>>>,
	Func::Out: Future<Output = ()> + Send + 'static,
	Func::Param: 'static,
{
	let mut drained = Vec::new();
	{
		let mut nodes = params.p0();
		for (entity, mut node) in &mut nodes {
			let core = core_mut(&mut *node);
			if core.pending_spawns.is_empty() { continue; }
			let func = core.func.take().expect("streaming node func missing");
			let pending = std::mem::take(&mut core.pending_spawns);
			drained.push((entity, func, pending));
		}
	}
	if drained.is_empty() { return; }

	let mut results = Vec::with_capacity(drained.len());
	{
		let mut batch = params.p1();
		for (entity, mut func, pending) in drained {
			let mut spawned = Vec::with_capacity(pending.len());
			for item in pending {
				let sender = item.context.make_sender();
				let sys_input = Q::make_node_input(item.params.clone(), item.input, sender);
				let task = batch.run(|sys_params| AsyncComputeTaskPool::get().spawn(func.run(sys_input, sys_params)));
				spawned.push((item.params, task));
			}
			results.push((entity, func, spawned));
		}
	}

	let mut nodes = params.p0();
	for (entity, func, spawned) in results {
		let Ok((_, mut node)) = nodes.get_mut(entity) else { continue };
		let core = core_mut(&mut *node);
		core.func = Some(func);
		for (out_params, task) in spawned {
			if let Some(entry) = core.entries.get_mut(&out_params)
				&& let Some(run) = &mut entry.active_run
				&& let StreamRunPhase::Running { task: slot, .. } = &mut run.phase
			{
				*slot = Some(task);
			}
		}
	}
}

pub(crate) fn stream_poll_outputs<C, DT, Q, Map, Func>(
	nodes: &mut Query<(Entity, &mut C)>,
	mut core_mut: impl FnMut(&mut C) -> &mut StreamCore<DT, Q, Map, Func>,
	mut emit: impl FnMut(Entity, &DT::Params, StreamPassOp<DT::Data>),
) where
	C: Component<Mutability = Mutable>,
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
{
	for (node_entity, mut node) in nodes.iter_mut() {
		let core = core_mut(&mut *node);
		for (out_params, entry) in &mut core.entries {
			if std::mem::take(&mut entry.stale_abort) {
				stream_on_stale_abort(&mut entry.stream, |stream_id| {
					emit(node_entity, out_params, StreamPassOp::Finish(stream_id));
				});
			}
			let Some(mut run) = entry.active_run.take() else { continue };
			match &mut run.phase {
				StreamRunPhase::WaitingBefore { .. } => {
					entry.active_run = Some(run);
				}
				StreamRunPhase::Running { context, task, task_done, .. } => {
					if !*task_done
						&& let Some(t) = task.as_mut()
						&& check_ready(t).is_some()
					{
						*task = None;
						*task_done = true;
					}
					if context.can_finish(*task_done) {
						let StreamRunPhase::Running { context, delivered_in_flight, .. } = run.phase else { unreachable!() };
						let delivered = stream_on_finish(&mut entry.stream, context, run.dirty_state, |op| {
							emit(node_entity, out_params, op);
						}) || delivered_in_flight;
						if delivered {
							if let Some(old_deps) = entry.delivered_deps.replace(run.deps) {
								core.to_release.push(old_deps);
							}
						} else {
							core.to_release.push(run.deps);
						}
					} else {
						if stream_pump_parts(&mut entry.stream, context, run.dirty_state, |op| {
							emit(node_entity, out_params, op);
						}) && let StreamRunPhase::Running { delivered_in_flight, .. } = &mut run.phase
						{
							*delivered_in_flight = true;
						}
						entry.active_run = Some(run);
					}
				}
			}
		}
	}
}

#[derive(Component)]
pub struct StreamAsyncNode<DT: DataType, Q: NodeQuery, Map, Func, Marker> {
	core: StreamCore<DT, Q, Map, Func>,
	_marker: PhantomData<fn() -> Marker>,
}

impl<DT, Q, Map, Func, Marker> streaming_api::FulfillerAPI<DT>
	for StreamAsyncNode<DT, Q, Map, Func, Marker>
where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	fn cost(&self, _fulfiller_params: &mut streaming_api::DynFulfillerParams<DT>, request: &Request<DT>) -> Option<f32> {
		self.core.cost.eval(request)
	}

	fn request(&mut self, _fulfiller_params: &mut streaming_api::DynFulfillerParams<DT>, stream_id: streaming_api::StreamId, request: Request<DT>) {
		self.core.events.push(StreamEvent::Request(stream_id, request));
	}

	fn cancel(&mut self, _fulfiller_params: &mut streaming_api::DynFulfillerParams<DT>, params: &DT::Params, latest: DirtyState, oldest: Option<u64>) {
		self.core.events.push(StreamEvent::Cancel(params.clone(), latest, oldest));
	}
}

fn propagate_dirty<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<&mut StreamAsyncNode<DT, Q, Map, Func, Marker>>,
		DynSystemParams<AsyncQueryParams>,
		streaming_api::DataDirtier<'static, 'static, DT>,
	)>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	stream_propagate_dirty(
		&mut params,
		|node| &node.core,
		|node| &mut node.core,
		|dirtier, p, tick| dirtier.mark_dirty(p, tick, None),
	);
}

fn update_requests<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<&mut StreamAsyncNode<DT, Q, Map, Func, Marker>>,
		DynSystemParams<AsyncQueryParams>,
	)>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	stream_update_requests(&mut params, |node| &node.core, |node| &mut node.core);
}

fn spawn_ready_tasks<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<(Entity, &mut StreamAsyncNode<DT, Q, Map, Func, Marker>)>,
		BatchParam<'_, '_, Func::Param>,
	)>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Marker: 'static,
	Func: SystemParamFunction<Marker, In = In<Q::NodeInput<DT::Params, StreamSender<DT>>>>,
	Func::Out: Future<Output = ()> + Send + 'static,
	Func::Param: 'static,
{
	stream_spawn_ready_tasks(&mut params, |node| &mut node.core);
}

fn pass_outputs<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<(Entity, &mut StreamAsyncNode<DT, Q, Map, Func, Marker>)>,
		streaming_api::DataPasser<'static, 'static, DT>,
	)>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	let mut ops = Vec::new();
	{
		let mut nodes = params.p0();
		stream_poll_outputs(&mut nodes, |node| &mut node.core, |_, _, op| ops.push(op));
	}
	if ops.is_empty() { return; }

	let mut passer = params.p1();
	for op in ops {
		match op {
			StreamPassOp::Push(stream_id, dirty, data) => passer.push(stream_id, dirty, data),
			StreamPassOp::Finish(stream_id) => passer.finish(stream_id),
		}
	}
}

/// [`ComputeTarget`] for `bile_data::streaming` async compute nodes.
pub struct StreamTarget<DT: DataType>(PhantomData<fn() -> DT>);

impl<DT: DataType> ComputeTarget for StreamTarget<DT> {
	type Data = DT;
	type Sender = StreamSender<DT>;

	fn install<Q, Map, Func, Fut, Marker>(
		app: &mut App,
		map: Map,
		cost: CostFn<DT>,
		func: Func,
	) where
		Q: NodeQuery,
		Map: QueryMapper<DT::Params, Q>,
		Marker: 'static,
		Fut: Future<Output = ()> + Send + 'static,
		Func: SystemParamFunction<Marker, In = In<Q::NodeInput<DT::Params, StreamSender<DT>>>, Out = Fut>,
		Func::Param: 'static,
	{
		let core = StreamCore::new(app, map, cost, func);
		let _ = Func::Param::init_state(app.world_mut());
		app.world_mut().spawn((
			Name::new(std::any::type_name::<DT>()),
			StreamAsyncNode::<DT, Q, Map, Func, Marker> {
				core,
				_marker: PhantomData,
			},
		));
		register_node_once::<StreamAsyncNode<DT, Q, Map, Func, Marker>>(app, |app| {
			app.register_component_as::<dyn streaming_api::FulfillerAPI<DT>, StreamAsyncNode<DT, Q, Map, Func, Marker>>();
			app.add_systems(BileDataSchedule, (
				propagate_dirty::<DT, Q, Map, Func, Marker>.in_set(BileDataSystemSet::PropagateDirty),
				(
					update_requests::<DT, Q, Map, Func, Marker>,
					spawn_ready_tasks::<DT, Q, Map, Func, Marker>,
				).chain().in_set(BileDataSystemSet::Request),
				pass_outputs::<DT, Q, Map, Func, Marker>.in_set(BileDataSystemSet::PassData),
			));
		});
	}
}

pub trait BileAddAsyncComputeStream {
	fn compute_stream<DT: DataType>(&mut self) -> AsyncComputeBuilder<'_, StreamTarget<DT>>;
}

impl BileAddAsyncComputeStream for App {
	fn compute_stream<DT: DataType>(&mut self) -> AsyncComputeBuilder<'_, StreamTarget<DT>> {
		AsyncComputeBuilder::new(self)
	}
}
