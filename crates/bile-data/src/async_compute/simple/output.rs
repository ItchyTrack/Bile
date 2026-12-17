use std::{
	collections::BTreeSet,
	marker::PhantomData,
	sync::{Arc, Mutex, atomic::{AtomicBool, AtomicUsize, Ordering}},
};

use bevy::{
	ecs::system::SystemParam,
	prelude::*,
	tasks::{AsyncComputeTaskPool, Task},
};
use bevy_trait_query::RegisterExt;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::{
	BileDataSchedule, BileDataSystemSet, DataType, DirtyState, Request,
	cancel_range::in_cancel_range,
	dyn_system_params::DynSystemParams,
	simple::api as simple_api,
};
use super::super::{
	builder::{AsyncComputeBuilder, ComputeTarget, CostFn, register_node_once},
	main_thread::BatchParam,
	param::{NodeCtx, NodeFunction, NodeParam},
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

impl<DT: DataType, OutParams> NodeParam<OutParams, SimpleSender<DT>> for SimpleSender<DT> {
	type Query = ();
	type SysParam = ();
	type Item<'w, 's> = Self;

	fn fetch<'w, 's>(
		ctx: &NodeCtx<'_, 'w, 's, OutParams, SimpleSender<DT>>,
		(): (),
		(): (),
	) -> Self {
		ctx.sender.clone()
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
	Waiting {
		query: Q::State,
	},
	Running {
		query: Q::State,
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
		if oldest.is_none() && latest == DirtyState::UpToDate {
			self.waiting.clear();
		} else {
			self.waiting.retain(|w| !in_cancel_range(*w, latest, oldest));
		}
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
		let mut wanted = None;
		while self.waiting.first().is_some_and(|w| *w <= run_dirty) {
			wanted = self.waiting.pop_first();
		}
		let Some(wanted) = wanted else { return false };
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
	input: Q::Output,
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
	to_pump: FxHashSet<DT::Params>,
	runs_by_id: FxHashMap<u64, DT::Params>,
	next_run_id: u64,
	pending_spawns: Vec<SimplePendingSpawn<DT, Q>>,
	to_release: Vec<Q::HeldDeps>,
	wake_inbox: Arc<Mutex<Vec<u64>>>,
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
		SimpleRunPhase::Waiting { query } => {
			Q::untrack_waiting(query, out_params, dep_tracker);
		}
		SimpleRunPhase::Running { query, context, .. } => {
			context.cancel();
			runs_by_id.remove(&run.run_id);
			Q::untrack_waiting(query, out_params, dep_tracker);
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
	fn cost(&self, requests: &[Request<DT>]) -> SmallVec<[Option<f32>; 4]> {
		requests.iter().map(|request| self.cost.eval(request)).collect()
	}

	fn request(&mut self, requests: &mut [Option<Request<DT>>]) {
		for request in requests {
			let Some(request) = request.take() else { continue };
			self.events.push(SimpleEvent::Request(request));
		}
	}

	fn cancel(&mut self, cancels: &[simple_api::CancelArgs<'_, DT>]) {
		for cancel in cancels {
			self.events.push(SimpleEvent::Cancel(cancel.params.clone(), cancel.latest, cancel.oldest));
		}
	}
}

struct SimplePropagateScratch<DT: DataType, Q: NodeQuery> {
	slot_batches: Vec<Vec<Entity>>,
	dirtied_per_node: Vec<Q::Dirtied>,
	affected: FxHashMap<DT::Params, (Option<u64>, Option<u64>)>,
	to_mark_dirty: Vec<(DT::Params, u64)>,
}

impl<DT: DataType, Q: NodeQuery> Default for SimplePropagateScratch<DT, Q> {
	fn default() -> Self {
		Self {
			slot_batches: Vec::new(),
			dirtied_per_node: Vec::new(),
			affected: FxHashMap::default(),
			to_mark_dirty: Vec::new(),
		}
	}
}

fn propagate_dirty<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<&mut SimpleAsyncNode<DT, Q, Map, Func, Marker>>,
		DynSystemParams<NodeQueryParams<Q>>,
		simple_api::DataDirtier<'static, 'static, DT>,
	)>,
	mut scratch: Local<SimplePropagateScratch<DT, Q>>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	if Q::SLOT_COUNT == 0 { return; }

	let SimplePropagateScratch {
		slot_batches,
		dirtied_per_node,
		affected,
		to_mark_dirty,
	} = &mut *scratch;

	let mut node_count = 0;
	for node in params.p0().iter() {
		if node_count == slot_batches.len() {
			slot_batches.push(node.slots.clone());
		} else {
			slot_batches[node_count].clear();
			slot_batches[node_count].extend_from_slice(&node.slots);
		}
		node_count += 1;
	}
	slot_batches.truncate(node_count);
	if node_count == 0 { return; }

	dirtied_per_node.resize_with(node_count, Default::default);
	{
		let mut dyn_params = params.p1();
		for (slots, dirtied) in slot_batches.iter().zip(dirtied_per_node.iter_mut()) {
			Q::drain_dirtied(slots, &mut 0, &mut dyn_params, dirtied);
		}
	}

	to_mark_dirty.clear();
	{
		let mut nodes = params.p0();
		for (mut node, dirtied) in nodes.iter_mut().zip(dirtied_per_node.iter()) {
			let node = &mut *node;
			affected.clear();
			Q::collect_dirtied(dirtied, &node.dep_tracker, &mut |out_params, tick, active, delivered| {
				let item = affected.entry(out_params.clone()).or_default();
				if active {
					item.0 = Some(item.0.map_or(tick, |prev| prev.min(tick)));
				}
				if delivered {
					item.1 = Some(item.1.map_or(tick, |prev| prev.min(tick)));
				}
			});
			for (out_params, (active_tick, delivered_tick)) in affected.drain() {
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
		let dirtied: SmallVec<[simple_api::DirtyDataArgs<'_, DT>; 8]> = to_mark_dirty.iter()
			.map(|(out_params, tick)| simple_api::DirtyDataArgs { params: out_params, last_clean_tick: *tick, diff: None })
			.collect();
		dirtier.mark_dirty(&dirtied);
		drop(dirtied);
		to_mark_dirty.clear();
	}
}

struct SimpleRequestBatch<Q: NodeQuery, DT: DataType> {
	slots: Vec<Entity>,
	tracker: Q::Tracker<DT::Params>,
	wake_inbox: Option<Arc<Mutex<Vec<u64>>>>,
	to_release: Vec<Q::HeldDeps>,
	running: Vec<(DT::Params, SimpleActiveRun<Q, DT>)>,
	to_begin: Vec<(DT::Params, DirtyState, Q::Params, u64)>,
}

impl<Q: NodeQuery, DT: DataType> Default for SimpleRequestBatch<Q, DT> {
	fn default() -> Self {
		Self {
			slots: Vec::new(),
			tracker: Default::default(),
			wake_inbox: None,
			to_release: Vec::new(),
			running: Vec::new(),
			to_begin: Vec::new(),
		}
	}
}

struct SimpleBegunRun<Q: NodeQuery, P> {
	out_params: P,
	run_id: u64,
	target_tick: DirtyState,
	query: Q::State,
	deps: Q::HeldDeps,
}

struct SimpleUpdateScratch<DT: DataType, Q: NodeQuery> {
	slot_batches: Vec<Vec<Entity>>,
	initial_to_release: Vec<Vec<Q::HeldDeps>>,
	completed_per_node: Vec<Q::Completed>,
	wake_ids: Vec<u64>,
	events: Vec<SimpleEvent<DT>>,
	to_evaluate: FxHashSet<DT::Params>,
	to_pump: FxHashSet<DT::Params>,
	batches: Vec<SimpleRequestBatch<Q, DT>>,
	begun_per_node: Vec<Vec<SimpleBegunRun<Q, DT::Params>>>,
}

impl<DT: DataType, Q: NodeQuery> Default for SimpleUpdateScratch<DT, Q> {
	fn default() -> Self {
		Self {
			slot_batches: Vec::new(),
			initial_to_release: Vec::new(),
			completed_per_node: Vec::new(),
			wake_ids: Vec::new(),
			events: Vec::new(),
			to_evaluate: FxHashSet::default(),
			to_pump: FxHashSet::default(),
			batches: Vec::new(),
			begun_per_node: Vec::new(),
		}
	}
}

fn update_requests<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<&mut SimpleAsyncNode<DT, Q, Map, Func, Marker>>,
		DynSystemParams<NodeQueryParams<Q>>,
	)>,
	mut scratch: Local<SimpleUpdateScratch<DT, Q>>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	let SimpleUpdateScratch {
		slot_batches,
		initial_to_release,
		completed_per_node,
		wake_ids,
		events,
		to_evaluate,
		to_pump,
		batches,
		begun_per_node,
	} = &mut *scratch;

	let mut node_count = 0;
	for node in params.p0().iter() {
		if node_count == slot_batches.len() {
			slot_batches.push(node.slots.clone());
		} else {
			slot_batches[node_count].clear();
			slot_batches[node_count].extend_from_slice(&node.slots);
		}
		node_count += 1;
	}
	slot_batches.truncate(node_count);
	if node_count == 0 { return; }

	initial_to_release.resize_with(node_count, Vec::new);
	{
		let mut nodes = params.p0();
		for (mut node, releases) in nodes.iter_mut().zip(initial_to_release.iter_mut()) {
			releases.clear();
			std::mem::swap(&mut node.to_release, releases);
		}
	}

	completed_per_node.resize_with(node_count, Default::default);
	{
		let mut dyn_params = params.p1();
		for (slots, releases) in slot_batches.iter().zip(initial_to_release.iter_mut()) {
			if !releases.is_empty() {
				Q::release_deps(std::mem::take(releases), slots, &mut 0, &mut dyn_params);
			}
		}
		for (slots, completed) in slot_batches.iter().zip(completed_per_node.iter_mut()) {
			Q::drain_completed(slots, &mut 0, &mut dyn_params, completed);
		}
	}

	// Step 1: apply events, advance waiting runs, queue ready tasks, and gather running/new runs.
	batches.resize_with(node_count, Default::default);
	{
		let mut nodes = params.p0();
		for ((mut node, completed), batch) in nodes.iter_mut().zip(completed_per_node.iter()).zip(batches.iter_mut()) {
			let node = &mut *node;
			wake_ids.clear();
			{
				let mut inbox = node.wake_inbox.lock().unwrap();
				std::mem::swap(&mut *inbox, wake_ids);
			}
			for run_id in wake_ids.drain(..) {
				if let Some(out_params) = node.runs_by_id.get(&run_id)
					&& let Some(entry) = node.entries.get(out_params)
					&& let Some(run) = &entry.active_run
				{
					match &run.phase {
						SimpleRunPhase::Waiting { .. } => { node.to_evaluate.insert(out_params.clone()); }
						SimpleRunPhase::Running { .. } => { node.to_pump.insert(out_params.clone()); }
					}
				}
			}
			Q::collect_waiting_completed(
				completed,
				&node.dep_tracker,
				&mut |out_params| {
					if let Some(entry) = node.entries.get(out_params)
						&& let Some(run) = &entry.active_run
					{
						match &run.phase {
							SimpleRunPhase::Waiting { .. } => { node.to_evaluate.insert(out_params.clone()); }
							SimpleRunPhase::Running { .. } => { node.to_pump.insert(out_params.clone()); }
						}
					}
				},
			);

			events.clear();
			std::mem::swap(&mut node.events, events);
			for event in events.drain(..) {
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
							node.to_pump.remove(&out_params);
						} else if entry.target_tick().is_none()
							&& let Some(run) = entry.active_run.take()
						{
							discard_simple_run(&out_params, run, &mut node.dep_tracker, &mut node.runs_by_id, &mut node.to_release);
							node.to_pump.remove(&out_params);
						} else if let Some(run) = &entry.active_run
							&& !entry.any_waiting_satisfied(run.dirty_state)
						{
							node.to_evaluate.insert(out_params);
						}
					}
				}
			}

			batch.to_begin.clear();
			to_evaluate.clear();
			std::mem::swap(&mut node.to_evaluate, to_evaluate);
			for out_params in to_evaluate.drain() {
				let Some(entry) = node.entries.get_mut(&out_params) else { continue };
				if let Some(mut run) = entry.active_run.take() {
					if let SimpleRunPhase::Waiting { query } = &mut run.phase {
						Q::advance(query, run.target_tick, completed, &out_params, &mut node.dep_tracker);
					}
					if !entry.any_waiting_satisfied(run.dirty_state) {
						discard_simple_run(&out_params, run, &mut node.dep_tracker, &mut node.runs_by_id, &mut node.to_release);
					} else {
						match &mut run.phase {
							SimpleRunPhase::Waiting { query } if Q::is_ready(query) => {
								let (input, ready_dirty) = Q::take_output(query, run.target_tick);
								run.dirty_state = run.dirty_state.min(ready_dirty);
								if entry.any_waiting_satisfied(run.dirty_state) {
									let SimpleRunPhase::Waiting { query } = run.phase else { unreachable!() };
									let context = SimpleContext::new(out_params.clone(), run.run_id, node.output_inbox.clone());
									node.runs_by_id.insert(run.run_id, out_params.clone());
									node.pending_spawns.push(SimplePendingSpawn {
										params: out_params.clone(),
										run_id: run.run_id,
										input,
										context: context.clone(),
									});
									run.phase = SimpleRunPhase::Running {
										query,
										context,
										task: None,
									};
									entry.active_run = Some(run);
								} else {
									discard_simple_run(&out_params, run, &mut node.dep_tracker, &mut node.runs_by_id, &mut node.to_release);
								}
							}
							SimpleRunPhase::Waiting { .. } | SimpleRunPhase::Running { .. } => {
								entry.active_run = Some(run);
							}
						}
					}
				}
				if entry.active_run.is_none()
					&& let Some(target) = entry.target_tick()
				{
					let query_params = node.map.map(&out_params);
					let run_id = node.next_run_id;
					node.next_run_id += 1;
					batch.to_begin.push((out_params, target, query_params, run_id));
				}
			}

			batch.running.clear();
			to_pump.clear();
			std::mem::swap(&mut node.to_pump, to_pump);
			for out_params in to_pump.drain() {
				let Some(entry) = node.entries.get_mut(&out_params) else { continue };
				if let Some(run) = entry.active_run.take() {
					if matches!(run.phase, SimpleRunPhase::Running { .. }) {
						batch.running.push((out_params, run));
					} else {
						entry.active_run = Some(run);
					}
				}
			}

			batch.slots.clear();
			batch.slots.extend_from_slice(&node.slots);
			std::mem::swap(&mut node.dep_tracker, &mut batch.tracker);
			batch.wake_inbox = Some(node.wake_inbox.clone());
			batch.to_release.clear();
			std::mem::swap(&mut node.to_release, &mut batch.to_release);
		}
	}

	// Step 2: release dropped deps, pump woken running queries, and begin new runs via `dyn_params`.
	begun_per_node.resize_with(node_count, Vec::new);
	{
		let mut dyn_params = params.p1();
		for ((batch, completed), begun) in batches.iter_mut().zip(completed_per_node.iter()).zip(begun_per_node.iter_mut()) {
			if !batch.to_release.is_empty() {
				Q::release_deps(std::mem::take(&mut batch.to_release), &batch.slots, &mut 0, &mut dyn_params);
			}
			for (out_params, run) in &mut batch.running {
				if let SimpleRunPhase::Running { query, .. } = &mut run.phase {
					Q::pump(
						query,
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
			begun.clear();
			if !batch.to_begin.is_empty() {
				let wake_inbox = batch.wake_inbox.as_ref().expect("wake_inbox set in step 1");
				let mut meta = Vec::with_capacity(batch.to_begin.len());
				let mut begin_reqs = Vec::with_capacity(batch.to_begin.len());
				for (out_params, target_tick, query_params, run_id) in batch.to_begin.drain(..) {
					meta.push((out_params, run_id, target_tick));
					begin_reqs.push((query_params, target_tick, run_id));
				}
				let started = Q::begin_runs(begin_reqs, wake_inbox, &batch.slots, &mut 0, &mut dyn_params);
				for ((out_params, run_id, target_tick), (query, deps)) in meta.into_iter().zip(started) {
					begun.push(SimpleBegunRun { out_params, run_id, target_tick, query, deps });
				}
			}
		}
	}

	// Step 3: restore tracker, pumped runs, and queue any immediately-ready begun runs.
	let mut nodes = params.p0();
	for ((mut node, batch), begun_list) in nodes.iter_mut().zip(batches.iter_mut()).zip(begun_per_node.iter_mut()) {
		let node = &mut *node;
		std::mem::swap(&mut node.dep_tracker, &mut batch.tracker);
		batch.wake_inbox = None;
		for (out_params, run) in batch.running.drain(..) {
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

		for mut begun in begun_list.drain(..) {
			let Some(entry) = node.entries.get_mut(&begun.out_params) else {
				node.to_release.push(begun.deps);
				continue;
			};
			if Q::is_ready(&begun.query) {
				let (input, ready_dirty) = Q::take_output(&mut begun.query, begun.target_tick);
				if entry.any_waiting_satisfied(ready_dirty) {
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
						dirty_state: ready_dirty,
						deps: begun.deps,
						phase: SimpleRunPhase::Running {
							query: begun.query,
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
				Q::track_waiting(&begun.query, &begun.out_params, &mut node.dep_tracker);
				entry.active_run = Some(SimpleActiveRun {
					run_id: begun.run_id,
					target_tick: begun.target_tick,
					dirty_state: DirtyState::UpToDate,
					deps: begun.deps,
					phase: SimpleRunPhase::Waiting { query: begun.query },
				});
			}
		}
	}
}

struct SimpleSpawnScratch<DT: DataType, Q: NodeQuery, Func> {
	drained: Vec<(Entity, Func, Vec<SimplePendingSpawn<DT, Q>>)>,
	pending_pool: Vec<Vec<SimplePendingSpawn<DT, Q>>>,
	results: Vec<(Entity, Func, Vec<(DT::Params, u64, Task<()>)>)>,
	spawned_pool: Vec<Vec<(DT::Params, u64, Task<()>)>>,
}

impl<DT: DataType, Q: NodeQuery, Func> Default for SimpleSpawnScratch<DT, Q, Func> {
	fn default() -> Self {
		Self {
			drained: Vec::new(),
			pending_pool: Vec::new(),
			results: Vec::new(),
			spawned_pool: Vec::new(),
		}
	}
}

fn spawn_ready_tasks<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<(Entity, &mut SimpleAsyncNode<DT, Q, Map, Func, Marker>)>,
		BatchParam<'_, '_, Func::SysParam>,
	)>,
	mut scratch: Local<SimpleSpawnScratch<DT, Q, Func>>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Marker: 'static,
	Func: NodeFunction<DT::Params, SimpleSender<DT>, Marker, Query = Q>,
{
	let SimpleSpawnScratch {
		drained,
		pending_pool,
		results,
		spawned_pool,
	} = &mut *scratch;

	drained.clear();
	{
		let mut nodes = params.p0();
		for (entity, mut node) in &mut nodes {
			if node.pending_spawns.is_empty() { continue; }
			let func = node.func.take().expect("SimpleAsyncNode func missing");
			let mut pending = pending_pool.pop().unwrap_or_default();
			pending.clear();
			std::mem::swap(&mut node.pending_spawns, &mut pending);
			drained.push((entity, func, pending));
		}
	}
	if drained.is_empty() { return; }

	results.clear();
	{
		let mut batch = params.p1();
		for (entity, mut func, mut pending) in drained.drain(..) {
			let mut spawned = spawned_pool.pop().unwrap_or_default();
			spawned.clear();
			for item in pending.drain(..) {
				if item.context.is_cancelled() { continue; }
				let sender = item.context.make_sender();
				let guard = item.context.make_task_guard();
				let task = batch.run(|sys_params| {
					let fut = func.run(&item.params, item.input, &sender, sys_params);
					AsyncComputeTaskPool::get().spawn(async move {
						let _guard = guard;
						fut.await;
					})
				});
				spawned.push((item.params, item.run_id, task));
			}
			pending_pool.push(pending);
			results.push((entity, func, spawned));
		}
	}

	let mut nodes = params.p0();
	for (entity, func, mut spawned) in results.drain(..) {
		if let Ok((_, mut node)) = nodes.get_mut(entity) {
			node.func = Some(func);
			for (out_params, run_id, task) in spawned.drain(..) {
				if let Some(entry) = node.entries.get_mut(&out_params)
					&& let Some(run) = &mut entry.active_run
					&& run.run_id == run_id
					&& let SimpleRunPhase::Running { task: slot, .. } = &mut run.phase
				{
					*slot = Some(task);
				}
			}
		} else {
			spawned.clear();
		}
		spawned_pool.push(spawned);
	}
}

struct SimplePassScratch<DT: DataType> {
	messages: Vec<SimpleOutputMsg<DT>>,
	to_pass_meta: Vec<(Entity, DT::Params, DirtyState)>,
	to_pass_data: Vec<Option<DT::Data>>,
}

impl<DT: DataType> Default for SimplePassScratch<DT> {
	fn default() -> Self {
		Self {
			messages: Vec::new(),
			to_pass_meta: Vec::new(),
			to_pass_data: Vec::new(),
		}
	}
}

fn pass_outputs<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<(Entity, &mut SimpleAsyncNode<DT, Q, Map, Func, Marker>)>,
		simple_api::DataPasser<'static, 'static, DT>,
	)>,
	mut scratch: Local<SimplePassScratch<DT>>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	let SimplePassScratch { messages, to_pass_meta, to_pass_data } = &mut *scratch;
	to_pass_meta.clear();
	to_pass_data.clear();
	{
		let mut nodes = params.p0();
		for (node_entity, mut node) in &mut nodes {
			let node = &mut *node;
			messages.clear();
			{
				let mut inbox = node.output_inbox.lock().unwrap();
				std::mem::swap(&mut *inbox, messages);
			}
			for msg in messages.drain(..) {
				match msg {
					SimpleOutputMsg::Passed { params: out_params, run_id, data } => {
						let Some(entry) = node.entries.get_mut(&out_params) else { continue };
						let Some(run) = entry.active_run.take() else { continue };
						if run.run_id != run_id || !matches!(run.phase, SimpleRunPhase::Running { .. }) {
							entry.active_run = Some(run);
							continue;
						}
						node.runs_by_id.remove(&run_id);
						if let SimpleRunPhase::Running { query, .. } = &run.phase {
							Q::untrack_waiting(query, &out_params, &mut node.dep_tracker);
						}
						if entry.finish(run.dirty_state) {
							Q::promote_held(&run.deps, &out_params, &mut node.dep_tracker);
							if let Some(old_deps) = entry.delivered_deps.replace(run.deps) {
								discard_simple_delivered::<DT, Q>(&out_params, old_deps, &mut node.dep_tracker, &mut node.to_release);
							}
							to_pass_meta.push((node_entity, out_params, run.dirty_state));
							to_pass_data.push(Some(data));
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
	if to_pass_meta.is_empty() { return; }

	let mut batch: SmallVec<[Option<simple_api::StoragePassDataArgs<'_, DT>>; 8]> = to_pass_meta.iter()
		.zip(to_pass_data.iter_mut())
		.map(|((node_entity, out_params, run_dirty), output)| Some(simple_api::StoragePassDataArgs {
			fulfiller: *node_entity,
			params: out_params,
			dirty_state: *run_dirty,
			data: output.take().expect("Matched meta and data"),
		}))
		.collect();
	let mut passer = params.p1();
	passer.pass_data(&mut batch);
	drop(batch);
	to_pass_meta.clear();
	to_pass_data.clear();
}

/// [`ComputeTarget`] for `bile_data::simple` async compute nodes.
pub struct SimpleTarget<DT: DataType>(PhantomData<fn() -> DT>);

impl<DT: DataType> ComputeTarget for SimpleTarget<DT> {
	type Data = DT;
	type Sender = SimpleSender<DT>;

	fn install<Q, Map, Func, Marker>(
		app: &mut App,
		map: Map,
		cost: CostFn<DT>,
		func: Func,
	) where
		Q: NodeQuery,
		Map: QueryMapper<DT::Params, Q>,
		Marker: 'static,
		Func: NodeFunction<DT::Params, SimpleSender<DT>, Marker, Query = Q>,
	{
		let mut slots = Vec::new();
		Q::register_and_spawn_slots::<NodeQueryParams<Q>>(app, &mut slots);
		let _ = Func::SysParam::init_state(app.world_mut());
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
				to_pump: FxHashSet::default(),
				runs_by_id: FxHashMap::default(),
				next_run_id: 0,
				pending_spawns: Vec::new(),
				to_release: Vec::new(),
				wake_inbox: Arc::new(Mutex::new(Vec::new())),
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
