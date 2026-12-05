use std::{
	collections::BTreeSet,
	future::Future,
	marker::PhantomData,
	sync::{Arc, Mutex, atomic::{AtomicBool, AtomicUsize, Ordering}},
};

use bevy::{
	ecs::system::{SystemParam, SystemParamFunction},
	prelude::*,
	tasks::{AsyncComputeTaskPool, Task},
};
use bevy_trait_query::RegisterExt;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{
	BileDataSchedule, BileDataSystemSet, DataType, DirtyState, Request,
	btree_drain,
	cancel_range::in_cancel_range,
	dyn_system_params::DynSystemParams,
	simple::api as simple_api,
};
use super::super::{
	builder::{AsyncComputeBuilder, ComputeTarget, CostFn, register_node_once},
	main_thread::BatchParam,
	query::{NodeQuery, QueryMapper},
	query_source::NodeQueryParams,
};

enum SimpleOutputMsg<DT: DataType> {
	Passed {
		params: DT::Params,
		run_id: u64,
		data: DT::Data,
	},
	DroppedWithoutPass {
		params: DT::Params,
		run_id: u64,
	},
}

struct SimpleSenderInner<DT: DataType> {
	params: DT::Params,
	run_id: u64,
	inbox: Arc<Mutex<Vec<SimpleOutputMsg<DT>>>>,
	passed: AtomicBool,
	cancelled: AtomicBool,
	refs: AtomicUsize,
}

impl<DT: DataType> SimpleSenderInner<DT> {
	fn release_ref(&self) {
		if self.refs.fetch_sub(1, Ordering::AcqRel) == 1
			&& !self.passed.load(Ordering::Acquire)
			&& !self.cancelled.load(Ordering::Acquire)
		{
			self.inbox.lock().unwrap().push(SimpleOutputMsg::DroppedWithoutPass {
				params: self.params.clone(),
				run_id: self.run_id,
			});
		}
	}
}

/// Handle passed into a `simple` async compute task to deliver its output.
///
/// May be passed directly inside the async task or moved into a [`MainThread::run`](crate::async_compute::MainThread::run)
/// closure so the async task can finish immediately.
pub struct SimpleSender<DT: DataType> {
	inner: Arc<SimpleSenderInner<DT>>,
}

impl<DT: DataType> Clone for SimpleSender<DT> {
	fn clone(&self) -> Self {
		self.inner.refs.fetch_add(1, Ordering::Relaxed);
		Self { inner: self.inner.clone() }
	}
}

impl<DT: DataType> Drop for SimpleSender<DT> {
	fn drop(&mut self) {
		self.inner.release_ref();
	}
}

impl<DT: DataType> SimpleSender<DT> {
	/// Returns `true` if the node run has been cancelled or superseded.
	pub fn is_cancelled(&self) -> bool {
		self.inner.cancelled.load(Ordering::Acquire)
	}

	/// Delivers the computed output for this run.
	pub fn pass(self, data: DT::Data) {
		assert!(
			!self.inner.passed.swap(true, Ordering::AcqRel),
			"SimpleSender::pass called more than once for {}",
			std::any::type_name::<DT>(),
		);
		if !self.inner.cancelled.load(Ordering::Acquire) {
			self.inner.inbox.lock().unwrap().push(SimpleOutputMsg::Passed {
				params: self.inner.params.clone(),
				run_id: self.inner.run_id,
				data,
			});
		}
	}
}

struct SimpleTaskGuard<DT: DataType>(Arc<SimpleSenderInner<DT>>);

impl<DT: DataType> Drop for SimpleTaskGuard<DT> {
	fn drop(&mut self) {
		self.0.release_ref();
	}
}

#[doc(hidden)]
pub struct SimpleContext<DT: DataType> {
	inner: Arc<SimpleSenderInner<DT>>,
}

impl<DT: DataType> Clone for SimpleContext<DT> {
	fn clone(&self) -> Self {
		Self { inner: self.inner.clone() }
	}
}

impl<DT: DataType> SimpleContext<DT> {
	fn new(params: DT::Params, run_id: u64, inbox: Arc<Mutex<Vec<SimpleOutputMsg<DT>>>>) -> Self {
		Self {
			inner: Arc::new(SimpleSenderInner {
				params,
				run_id,
				inbox,
				passed: AtomicBool::new(false),
				cancelled: AtomicBool::new(false),
				refs: AtomicUsize::new(0),
			}),
		}
	}

	fn make_sender(&self) -> SimpleSender<DT> {
		self.inner.refs.fetch_add(1, Ordering::Relaxed);
		SimpleSender { inner: self.inner.clone() }
	}

	fn make_task_guard(&self) -> SimpleTaskGuard<DT> {
		self.inner.refs.fetch_add(1, Ordering::Relaxed);
		SimpleTaskGuard(self.inner.clone())
	}

	fn is_cancelled(&self) -> bool {
		self.inner.cancelled.load(Ordering::Acquire)
	}

	fn cancel(&self) {
		self.inner.cancelled.store(true, Ordering::Release);
	}
}

enum SimpleRunPhase<Q: NodeQuery, DT: DataType> {
	WaitingBefore {
		before: Q::BeforeState,
		during: Q::DuringState,
	},
	Running {
		during: Q::DuringState,
		context: SimpleContext<DT>,
		task: Option<Task<()>>,
	},
}

struct SimpleActiveRun<Q: NodeQuery, DT: DataType> {
	run_id: u64,
	target_tick: DirtyState,
	dirty_state: DirtyState,
	deps: Q::HeldDeps,
	phase: SimpleRunPhase<Q, DT>,
}

struct SimpleParamEntry<Q: NodeQuery, DT: DataType> {
	waiting: BTreeSet<DirtyState>,
	used: Option<DirtyState>,
	active_run: Option<SimpleActiveRun<Q, DT>>,
	delivered_deps: Option<Q::HeldDeps>,
}

impl<Q: NodeQuery, DT: DataType> Default for SimpleParamEntry<Q, DT> {
	fn default() -> Self {
		Self {
			waiting: BTreeSet::new(),
			used: None,
			active_run: None,
			delivered_deps: None,
		}
	}
}

impl<Q: NodeQuery, DT: DataType> SimpleParamEntry<Q, DT> {
	fn cancel(&mut self, latest: DirtyState, oldest: Option<u64>) {
		btree_drain::set_drain_range(&mut self.waiting, crate::cancel_range::cancel_range(latest, oldest));
		if self.used.is_some_and(|used| in_cancel_range(used, latest, oldest)) {
			self.used = None;
		}
	}

	fn target_tick(&self) -> Option<DirtyState> {
		self.waiting.last().copied()
	}

	fn any_waiting_satisfied(&self, dirty_state: DirtyState) -> bool {
		self.waiting.first().is_some_and(|w| dirty_state.satisfies(*w))
	}

	fn is_active(&self) -> bool {
		!self.waiting.is_empty() || self.used.is_some()
	}

	fn finish(&mut self, run_dirty: DirtyState) -> bool {
		let satisfied = btree_drain::set_drain_range(&mut self.waiting, ..=run_dirty);
		let Some(&wanted) = satisfied.last() else { return false };
		self.used = Some(self.used.map_or(wanted, |prev| prev.max(wanted)));
		true
	}
}

enum SimpleEvent<DT: DataType> {
	Request(Request<DT>),
	Cancel(DT::Params, DirtyState, Option<u64>),
}

struct SimplePendingSpawn<DT: DataType, Q: NodeQuery> {
	params: DT::Params,
	run_id: u64,
	input: Q::Input,
	context: SimpleContext<DT>,
}

#[derive(Component)]
pub struct SimpleAsyncNode<DT: DataType, Q: NodeQuery, Map, Func, Marker> {
	cost: CostFn<DT>,
	map: Map,
	func: Option<Func>,
	slots: Vec<Entity>,
	events: Vec<SimpleEvent<DT>>,
	entries: FxHashMap<DT::Params, SimpleParamEntry<Q, DT>>,
	dep_tracker: Q::Tracker<DT::Params>,
	to_evaluate: FxHashSet<DT::Params>,
	to_pump_during: FxHashSet<DT::Params>,
	runs_by_id: FxHashMap<u64, DT::Params>,
	next_run_id: u64,
	pending_spawns: Vec<SimplePendingSpawn<DT, Q>>,
	to_release: Vec<Q::HeldDeps>,
	during_inbox: Arc<Mutex<Vec<u64>>>,
	output_inbox: Arc<Mutex<Vec<SimpleOutputMsg<DT>>>>,
	_marker: PhantomData<fn() -> Marker>,
}

fn discard_simple_run<DT: DataType, Q: NodeQuery>(
	out_params: &DT::Params,
	run: SimpleActiveRun<Q, DT>,
	dep_tracker: &mut Q::Tracker<DT::Params>,
	runs_by_id: &mut FxHashMap<u64, DT::Params>,
	to_release: &mut Vec<Q::HeldDeps>,
) {
	match &run.phase {
		SimpleRunPhase::WaitingBefore { before, .. } => {
			Q::untrack_waiting(before, out_params, dep_tracker);
		}
		SimpleRunPhase::Running { during, context, .. } => {
			context.cancel();
			runs_by_id.remove(&run.run_id);
			Q::untrack_during_waiting(during, out_params, dep_tracker);
		}
	}
	Q::untrack_held(&run.deps, out_params, false, dep_tracker);
	to_release.push(run.deps);
}

fn discard_simple_delivered<DT: DataType, Q: NodeQuery>(
	out_params: &DT::Params,
	deps: Q::HeldDeps,
	dep_tracker: &mut Q::Tracker<DT::Params>,
	to_release: &mut Vec<Q::HeldDeps>,
) {
	Q::untrack_held(&deps, out_params, true, dep_tracker);
	to_release.push(deps);
}

impl<DT, Q, Map, Func, Marker> simple_api::SimpleFulfillerAPI<DT>
	for SimpleAsyncNode<DT, Q, Map, Func, Marker>
where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	fn cost(&self, request: &Request<DT>) -> Option<f32> {
		self.cost.eval(request)
	}

	fn request(&mut self, request: Request<DT>) {
		self.events.push(SimpleEvent::Request(request));
	}

	fn cancel(&mut self, params: &DT::Params, latest: DirtyState, oldest: Option<u64>) {
		self.events.push(SimpleEvent::Cancel(params.clone(), latest, oldest));
	}
}

fn propagate_dirty<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<&mut SimpleAsyncNode<DT, Q, Map, Func, Marker>>,
		DynSystemParams<NodeQueryParams<Q>>,
		simple_api::DataDirtier<'static, 'static, DT>,
	)>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	if Q::SLOT_COUNT == 0 { return; }

	let slot_batches: Vec<Vec<Entity>> = params.p0().iter().map(|node| node.slots.clone()).collect();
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
			let node = &mut *node;
			let mut affected: FxHashMap<DT::Params, (Option<u64>, Option<u64>)> = FxHashMap::default();
			Q::collect_dirtied(&dirtied, &node.dep_tracker, &mut |out_params, tick, active, delivered| {
				let item = affected.entry(out_params.clone()).or_default();
				if active {
					item.0 = Some(item.0.map_or(tick, |prev| prev.min(tick)));
				}
				if delivered {
					item.1 = Some(item.1.map_or(tick, |prev| prev.min(tick)));
				}
			});
			for (out_params, (active_tick, delivered_tick)) in affected {
				let Some(entry) = node.entries.get_mut(&out_params) else { continue };
				let dirty = if let Some(tick) = active_tick && let Some(run) = &mut entry.active_run {
					run.dirty_state = run.dirty_state.min(DirtyState::Dirty { tick });
					Some(run.dirty_state)
				} else {
					None
				};
				if let Some(dirty) = dirty && !entry.any_waiting_satisfied(dirty) {
					node.to_evaluate.insert(out_params.clone());
				}
				if let Some(tick) = delivered_tick && entry.used.is_some() {
					to_mark_dirty.push((out_params, tick));
				}
			}
		}
	}

	if !to_mark_dirty.is_empty() {
		let mut dirtier = params.p2();
		for (out_params, tick) in to_mark_dirty {
			dirtier.mark_dirty(&out_params, tick, None);
		}
	}
}

struct SimpleRequestBatch<Q: NodeQuery, DT: DataType> {
	slots: Vec<Entity>,
	tracker: Q::Tracker<DT::Params>,
	during_inbox: Arc<Mutex<Vec<u64>>>,
	to_release: Vec<Q::HeldDeps>,
	running: Vec<(DT::Params, SimpleActiveRun<Q, DT>)>,
	to_begin: Vec<(DT::Params, DirtyState, Q::BeforeParams, u64)>,
}

struct SimpleBegunRun<Q: NodeQuery, P> {
	out_params: P,
	run_id: u64,
	target_tick: DirtyState,
	before: Q::BeforeState,
	during: Q::DuringState,
	deps: Q::HeldDeps,
}

fn update_requests<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<&mut SimpleAsyncNode<DT, Q, Map, Func, Marker>>,
		DynSystemParams<NodeQueryParams<Q>>,
	)>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	let slot_batches: Vec<Vec<Entity>> = params.p0().iter().map(|node| node.slots.clone()).collect();
	if slot_batches.is_empty() { return; }

	let initial_to_release: Vec<Vec<Q::HeldDeps>> = {
		let mut nodes = params.p0();
		nodes.iter_mut().map(|mut node| std::mem::take(&mut node.to_release)).collect()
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

	// Step 1: apply events, advance woken `Before` entries, queue ready tasks, and gather active `During`/new runs.
	let mut batches: Vec<SimpleRequestBatch<Q, DT>> = Vec::with_capacity(slot_batches.len());
	{
		let mut nodes = params.p0();
		for (mut node, completed) in nodes.iter_mut().zip(&completed_per_node) {
			let node = &mut *node;
			let during_wake_ids = std::mem::take(&mut *node.during_inbox.lock().unwrap());
			for run_id in during_wake_ids {
				if let Some(out_params) = node.runs_by_id.get(&run_id) {
					node.to_pump_during.insert(out_params.clone());
				}
			}
			Q::collect_completed_waiters(
				completed,
				&node.dep_tracker,
				&mut |out_params| {
					node.to_evaluate.insert(out_params.clone());
				},
				&mut |out_params| {
					node.to_pump_during.insert(out_params.clone());
				},
			);

			for event in std::mem::take(&mut node.events) {
				match event {
					SimpleEvent::Request(request) => {
						node.entries.entry(request.params.clone()).or_default().waiting.insert(request.allowed_tick);
						node.to_evaluate.insert(request.params);
					}
					SimpleEvent::Cancel(out_params, latest, oldest) => {
						let Some(entry) = node.entries.get_mut(&out_params) else { continue };
						entry.cancel(latest, oldest);
						if !entry.is_active() {
							let entry = node.entries.remove(&out_params).expect("just found");
							if let Some(run) = entry.active_run {
								discard_simple_run(&out_params, run, &mut node.dep_tracker, &mut node.runs_by_id, &mut node.to_release);
							}
							if let Some(deps) = entry.delivered_deps {
								discard_simple_delivered::<DT, Q>(&out_params, deps, &mut node.dep_tracker, &mut node.to_release);
							}
							node.to_evaluate.remove(&out_params);
							node.to_pump_during.remove(&out_params);
						} else if entry.target_tick().is_none()
							&& let Some(run) = entry.active_run.take()
						{
							discard_simple_run(&out_params, run, &mut node.dep_tracker, &mut node.runs_by_id, &mut node.to_release);
							node.to_pump_during.remove(&out_params);
						} else if let Some(run) = &entry.active_run
							&& !entry.any_waiting_satisfied(run.dirty_state)
						{
							node.to_evaluate.insert(out_params);
						}
					}
				}
			}

			let mut to_begin = Vec::new();
			for out_params in std::mem::take(&mut node.to_evaluate) {
				let Some(entry) = node.entries.get_mut(&out_params) else { continue };
				if let Some(mut run) = entry.active_run.take() {
					if let SimpleRunPhase::WaitingBefore { before, .. } = &mut run.phase {
						Q::advance_before(before, run.target_tick, completed, &out_params, &mut node.dep_tracker);
					}
					if !entry.any_waiting_satisfied(run.dirty_state) {
						discard_simple_run(&out_params, run, &mut node.dep_tracker, &mut node.runs_by_id, &mut node.to_release);
					} else {
						match run.phase {
							SimpleRunPhase::WaitingBefore { before, during } if Q::is_before_ready(&before) => {
								let (input, before_dirty) = Q::take_input(before, &during, run.target_tick);
								run.dirty_state = run.dirty_state.min(before_dirty);
								if entry.any_waiting_satisfied(run.dirty_state) {
									let context = SimpleContext::new(out_params.clone(), run.run_id, node.output_inbox.clone());
									node.runs_by_id.insert(run.run_id, out_params.clone());
									node.pending_spawns.push(SimplePendingSpawn {
										params: out_params.clone(),
										run_id: run.run_id,
										input,
										context: context.clone(),
									});
									run.phase = SimpleRunPhase::Running {
										during,
										context,
										task: None,
									};
									entry.active_run = Some(run);
								} else {
									Q::untrack_held(&run.deps, &out_params, false, &mut node.dep_tracker);
									node.to_release.push(run.deps);
								}
							}
							SimpleRunPhase::WaitingBefore { before, during } => {
								run.phase = SimpleRunPhase::WaitingBefore { before, during };
								entry.active_run = Some(run);
							}
							SimpleRunPhase::Running { .. } => {
								entry.active_run = Some(run);
							}
						}
					}
				}
				if entry.active_run.is_none()
					&& let Some(target) = entry.target_tick()
				{
					let before_params = node.map.map(&out_params);
					let run_id = node.next_run_id;
					node.next_run_id += 1;
					to_begin.push((out_params, target, before_params, run_id));
				}
			}

			let to_pump_during = std::mem::take(&mut node.to_pump_during);
			let mut running = Vec::with_capacity(to_pump_during.len());
			for out_params in to_pump_during {
				let Some(entry) = node.entries.get_mut(&out_params) else { continue };
				if let Some(run) = entry.active_run.take() {
					if matches!(run.phase, SimpleRunPhase::Running { .. }) {
						running.push((out_params, run));
					} else {
						entry.active_run = Some(run);
					}
				}
			}

			batches.push(SimpleRequestBatch {
				slots: node.slots.clone(),
				tracker: std::mem::take(&mut node.dep_tracker),
				during_inbox: node.during_inbox.clone(),
				to_release: std::mem::take(&mut node.to_release),
				running,
				to_begin,
			});
		}
	}

	// Step 2: release dropped deps, pump woken `During` queries, and begin new runs via `dyn_params`.
	let mut begun_per_node: Vec<Vec<SimpleBegunRun<Q, DT::Params>>> = Vec::with_capacity(batches.len());
	{
		let mut dyn_params = params.p1();
		for (batch, completed) in batches.iter_mut().zip(&completed_per_node) {
			for deps in std::mem::take(&mut batch.to_release) {
				Q::release_deps(deps, &batch.slots, &mut 0, &mut dyn_params);
			}
			for (out_params, run) in &mut batch.running {
				if let SimpleRunPhase::Running { during, .. } = &mut run.phase {
					Q::pump_during(
						during,
						&mut run.deps,
						completed,
						out_params,
						&mut batch.tracker,
						&batch.slots,
						&mut 0,
						&mut dyn_params,
						&mut run.dirty_state,
					);
				}
			}
			let mut begun = Vec::with_capacity(batch.to_begin.len());
			for (out_params, target_tick, before_params, run_id) in std::mem::take(&mut batch.to_begin) {
				let (before, during, deps) = Q::begin_run(
					before_params,
					target_tick,
					run_id,
					&batch.during_inbox,
					&batch.slots,
					&mut 0,
					&mut dyn_params,
				);
				begun.push(SimpleBegunRun { out_params, run_id, target_tick, before, during, deps });
			}
			begun_per_node.push(begun);
		}
	}

	// Step 3: restore tracker, pumped runs, and queue any immediately-ready begun runs.
	let mut nodes = params.p0();
	for ((mut node, batch), begun_list) in nodes.iter_mut().zip(batches).zip(begun_per_node) {
		let node = &mut *node;
		node.dep_tracker = batch.tracker;
		for (out_params, run) in batch.running {
			let Some(entry) = node.entries.get_mut(&out_params) else {
				discard_simple_run(&out_params, run, &mut node.dep_tracker, &mut node.runs_by_id, &mut node.to_release);
				continue;
			};
			if entry.any_waiting_satisfied(run.dirty_state) {
				entry.active_run = Some(run);
			} else {
				discard_simple_run(&out_params, run, &mut node.dep_tracker, &mut node.runs_by_id, &mut node.to_release);
				if entry.target_tick().is_some() {
					node.to_evaluate.insert(out_params);
				}
			}
		}

		for begun in begun_list {
			let Some(entry) = node.entries.get_mut(&begun.out_params) else {
				node.to_release.push(begun.deps);
				continue;
			};
			if Q::is_before_ready(&begun.before) {
				let (input, before_dirty) = Q::take_input(begun.before, &begun.during, begun.target_tick);
				if entry.any_waiting_satisfied(before_dirty) {
					Q::track_held(&begun.deps, &begun.out_params, false, &mut node.dep_tracker);
					let context = SimpleContext::new(begun.out_params.clone(), begun.run_id, node.output_inbox.clone());
					node.runs_by_id.insert(begun.run_id, begun.out_params.clone());
					node.pending_spawns.push(SimplePendingSpawn {
						params: begun.out_params.clone(),
						run_id: begun.run_id,
						input,
						context: context.clone(),
					});
					entry.active_run = Some(SimpleActiveRun {
						run_id: begun.run_id,
						target_tick: begun.target_tick,
						dirty_state: before_dirty,
						deps: begun.deps,
						phase: SimpleRunPhase::Running {
							during: begun.during,
							context,
							task: None,
						},
					});
				} else {
					node.to_release.push(begun.deps);
					if entry.target_tick().is_some() {
						node.to_evaluate.insert(begun.out_params);
					}
				}
			} else {
				Q::track_held(&begun.deps, &begun.out_params, false, &mut node.dep_tracker);
				Q::track_waiting(&begun.before, &begun.out_params, &mut node.dep_tracker);
				entry.active_run = Some(SimpleActiveRun {
					run_id: begun.run_id,
					target_tick: begun.target_tick,
					dirty_state: DirtyState::UpToDate,
					deps: begun.deps,
					phase: SimpleRunPhase::WaitingBefore { before: begun.before, during: begun.during },
				});
			}
		}
	}
}

fn spawn_ready_tasks<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<(Entity, &mut SimpleAsyncNode<DT, Q, Map, Func, Marker>)>,
		BatchParam<'_, '_, Func::Param>,
	)>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Marker: 'static,
	Func: SystemParamFunction<Marker, In = In<Q::NodeInput<DT::Params, SimpleSender<DT>>>>,
	Func::Out: Future<Output = ()> + Send + 'static,
	Func::Param: 'static,
{
	let mut drained = Vec::new();
	{
		let mut nodes = params.p0();
		for (entity, mut node) in &mut nodes {
			if node.pending_spawns.is_empty() { continue; }
			let func = node.func.take().expect("SimpleAsyncNode func missing");
			let pending = std::mem::take(&mut node.pending_spawns);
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
				if item.context.is_cancelled() { continue; }
				let sender = item.context.make_sender();
				let guard = item.context.make_task_guard();
				let sys_input = Q::make_node_input(item.params.clone(), item.input, sender);
				let task = batch.run(|sys_params| {
					let fut = func.run(sys_input, sys_params);
					AsyncComputeTaskPool::get().spawn(async move {
						let _guard = guard;
						fut.await;
					})
				});
				spawned.push((item.params, item.run_id, task));
			}
			results.push((entity, func, spawned));
		}
	}

	let mut nodes = params.p0();
	for (entity, func, spawned) in results {
		let Ok((_, mut node)) = nodes.get_mut(entity) else { continue };
		node.func = Some(func);
		for (out_params, run_id, task) in spawned {
			if let Some(entry) = node.entries.get_mut(&out_params)
				&& let Some(run) = &mut entry.active_run
				&& run.run_id == run_id
				&& let SimpleRunPhase::Running { task: slot, .. } = &mut run.phase
			{
				*slot = Some(task);
			}
		}
	}
}

fn pass_outputs<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<(Entity, &mut SimpleAsyncNode<DT, Q, Map, Func, Marker>)>,
		simple_api::DataPasser<'static, 'static, DT>,
	)>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	let mut to_pass = Vec::new();
	{
		let mut nodes = params.p0();
		for (node_entity, mut node) in &mut nodes {
			let node = &mut *node;
			let messages = std::mem::take(&mut *node.output_inbox.lock().unwrap());
			for msg in messages {
				match msg {
					SimpleOutputMsg::Passed { params: out_params, run_id, data } => {
						let Some(entry) = node.entries.get_mut(&out_params) else { continue };
						let Some(run) = entry.active_run.take() else { continue };
						if run.run_id != run_id || !matches!(run.phase, SimpleRunPhase::Running { .. }) {
							entry.active_run = Some(run);
							continue;
						}
						node.runs_by_id.remove(&run_id);
						if let SimpleRunPhase::Running { during, .. } = &run.phase {
							Q::untrack_during_waiting(during, &out_params, &mut node.dep_tracker);
						}
						if entry.finish(run.dirty_state) {
							Q::promote_held(&run.deps, &out_params, &mut node.dep_tracker);
							if let Some(old_deps) = entry.delivered_deps.replace(run.deps) {
								discard_simple_delivered::<DT, Q>(&out_params, old_deps, &mut node.dep_tracker, &mut node.to_release);
							}
							to_pass.push((node_entity, out_params, run.dirty_state, data));
						} else {
							Q::untrack_held(&run.deps, &out_params, false, &mut node.dep_tracker);
							node.to_release.push(run.deps);
							if entry.target_tick().is_some() {
								node.to_evaluate.insert(out_params);
							}
						}
					}
					SimpleOutputMsg::DroppedWithoutPass { params: out_params, run_id } => {
						let Some(entry) = node.entries.get(&out_params) else { continue };
						let Some(run) = &entry.active_run else { continue };
						if run.run_id == run_id
							&& let SimpleRunPhase::Running { context, .. } = &run.phase
							&& !context.is_cancelled()
						{
							panic!(
								"Async compute task for {} finished and dropped all SimpleSenders without calling pass()",
								std::any::type_name::<DT>(),
							);
						}
					}
				}
			}
		}
	}
	if to_pass.is_empty() { return; }

	let mut passer = params.p1();
	for (node_entity, out_params, run_dirty, output) in to_pass {
		passer.pass_data(node_entity, &out_params, run_dirty, output);
	}
}

/// [`ComputeTarget`] for `bile_data::simple` async compute nodes.
pub struct SimpleTarget<DT: DataType>(PhantomData<fn() -> DT>);

impl<DT: DataType> ComputeTarget for SimpleTarget<DT> {
	type Data = DT;
	type Sender = SimpleSender<DT>;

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
		Func: SystemParamFunction<Marker, In = In<Q::NodeInput<DT::Params, SimpleSender<DT>>>, Out = Fut>,
		Func::Param: 'static,
	{
		let mut slots = Vec::new();
		Q::register_and_spawn_slots::<NodeQueryParams<Q>>(app, &mut slots);
		let _ = Func::Param::init_state(app.world_mut());
		app.world_mut().spawn((
			Name::new(std::any::type_name::<DT>()),
			SimpleAsyncNode::<DT, Q, Map, Func, Marker> {
				cost,
				map,
				func: Some(func),
				slots,
				events: Vec::new(),
				entries: FxHashMap::default(),
				dep_tracker: Default::default(),
				to_evaluate: FxHashSet::default(),
				to_pump_during: FxHashSet::default(),
				runs_by_id: FxHashMap::default(),
				next_run_id: 0,
				pending_spawns: Vec::new(),
				to_release: Vec::new(),
				during_inbox: Arc::new(Mutex::new(Vec::new())),
				output_inbox: Arc::new(Mutex::new(Vec::new())),
				_marker: PhantomData,
			},
		));
		register_node_once::<SimpleAsyncNode<DT, Q, Map, Func, Marker>>(app, |app| {
			app.register_component_as::<dyn simple_api::FulfillerAPI<DT>, SimpleAsyncNode<DT, Q, Map, Func, Marker>>();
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

pub trait BileAddAsyncComputeSimple {
	fn compute_simple<DT: DataType>(&mut self) -> AsyncComputeBuilder<'_, SimpleTarget<DT>>;
}

impl BileAddAsyncComputeSimple for App {
	fn compute_simple<DT: DataType>(&mut self) -> AsyncComputeBuilder<'_, SimpleTarget<DT>> {
		AsyncComputeBuilder::new(self)
	}
}
