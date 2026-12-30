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
use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use super::super::{
	builder::{AsyncComputeBuilder, ComputeTarget, register_node_once},
	main_thread::BatchParam,
	param::{NodeCtx, NodeFunction, NodeParam},
	query::{NodeQuery, QueryMapper},
};
use crate::{
	BileNotifier,
	BileWork,
	DataType,
	DirtyNotifier,
	DirtyState,
	ParamId,
	PropagateDirtySchedule,
	RequestSchedule,
	async_compute::{Propagate, SlotActivity},
	cancel_range::CancelRange,
	id::{EntryId, IdAllocator, IdMap},
	setup::DirtiedTick,
	simple::fulfiller_api as simple_api,
};

enum SimpleOutputMsg<DT: DataType> {
	Passed {
		entry_id: EntryId,
		run_id: u64,
		data: DT::Data,
	},
	DroppedWithoutPass {
		entry_id: EntryId,
		run_id: u64,
	},
}

struct SimpleSenderInner<DT: DataType> {
	entry_id: EntryId,
	run_id: u64,
	inbox: Arc<Mutex<Vec<SimpleOutputMsg<DT>>>>,
	bile_work: BileWork,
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
				entry_id: self.entry_id,
				run_id: self.run_id,
			});
			self.bile_work.notify();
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
				entry_id: self.inner.entry_id,
				run_id: self.inner.run_id,
				data,
			});
			self.inner.bile_work.notify();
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
	fn new(entry_id: EntryId, run_id: u64, inbox: Arc<Mutex<Vec<SimpleOutputMsg<DT>>>>, bile_work: BileWork) -> Self {
		Self {
			inner: Arc::new(SimpleSenderInner {
				entry_id,
				run_id,
				inbox,
				bile_work,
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
	param_id: ParamId,
	out_params: DT::Params,
	waiting: BTreeSet<DirtyState>,
	used: Option<DirtyState>,
	active_run: Option<SimpleActiveRun<Q, DT>>,
	delivered_deps: Option<Q::HeldDeps>,
	in_evaluate: bool,
	in_pump: bool,
}

impl<Q: NodeQuery, DT: DataType> SimpleParamEntry<Q, DT> {
	fn new(param_id: ParamId, out_params: DT::Params) -> Self {
		Self {
			param_id,
			out_params,
			waiting: BTreeSet::new(),
			used: None,
			active_run: None,
			delivered_deps: None,
			in_evaluate: false,
			in_pump: false,
		}
	}

	fn cancel(&mut self, range: CancelRange) {
		if range.is_all() {
			self.waiting.clear();
		} else {
			self.waiting.retain(|&w| !range.contains(w));
		}
		if self.used.is_some_and(|used| range.contains(used)) {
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
	Request(ParamId, DT::Params, DirtyState),
	Cancel(ParamId, CancelRange),
}

struct SimplePendingSpawn<DT: DataType, Q: NodeQuery> {
	entry_id: EntryId,
	params: DT::Params,
	run_id: u64,
	input: Q::Output,
	context: SimpleContext<DT>,
}

#[derive(Component)]
pub struct SimpleAsyncNode<DT: DataType, Q: NodeQuery, Map, Func, Marker> {
	map: Map,
	func: Option<Func>,
	slots: Vec<Entity>,
	events: Vec<SimpleEvent<DT>>,
	entry_ids: IdAllocator<EntryId>,
	entries: IdMap<EntryId, SimpleParamEntry<Q, DT>>,
	by_param: IdMap<ParamId, EntryId>,
	dep_tracker: Q::Tracker<EntryId>,
	to_evaluate: Vec<EntryId>,
	to_pump: Vec<EntryId>,
	next_run_id: u64,
	pending_spawns: Vec<SimplePendingSpawn<DT, Q>>,
	to_release: Vec<Q::HeldDeps>,
	wake_inbox: Arc<Mutex<Vec<u64>>>,
	output_inbox: Arc<Mutex<Vec<SimpleOutputMsg<DT>>>>,
	bile_work: BileWork,
	_marker: PhantomData<fn() -> Marker>,
}

impl<DT: DataType, Q: NodeQuery, Map, Func, Marker> SimpleAsyncNode<DT, Q, Map, Func, Marker> {
	pub(super) fn needs_update(&self) -> bool {
		!self.events.is_empty()
			|| !self.to_release.is_empty()
			|| !self.to_evaluate.is_empty()
			|| !self.to_pump.is_empty()
			|| !self.wake_inbox.lock().unwrap().is_empty()
	}

	pub(super) fn has_output(&self) -> bool { !self.output_inbox.lock().unwrap().is_empty() }
	pub(super) fn has_pending_spawns(&self) -> bool { !self.pending_spawns.is_empty() }
}

#[inline]
fn queue_evaluate<Q: NodeQuery, DT: DataType>(
	entry_id: EntryId,
	entry: &mut SimpleParamEntry<Q, DT>,
	to_evaluate: &mut Vec<EntryId>,
) {
	if !entry.in_evaluate {
		entry.in_evaluate = true;
		to_evaluate.push(entry_id);
	}
}

#[inline]
fn queue_pump<Q: NodeQuery, DT: DataType>(
	entry_id: EntryId,
	entry: &mut SimpleParamEntry<Q, DT>,
	to_pump: &mut Vec<EntryId>,
) {
	if !entry.in_pump {
		entry.in_pump = true;
		to_pump.push(entry_id);
	}
}

fn discard_simple_run<DT: DataType, Q: NodeQuery>(
	entry_id: EntryId,
	run: SimpleActiveRun<Q, DT>,
	dep_tracker: &mut Q::Tracker<EntryId>,
	to_release: &mut Vec<Q::HeldDeps>,
) {
	match &run.phase {
		SimpleRunPhase::Waiting { query } => {
			Q::untrack_waiting(query, &entry_id, dep_tracker);
		}
		SimpleRunPhase::Running { query, context, .. } => {
			context.cancel();
			Q::untrack_waiting(query, &entry_id, dep_tracker);
		}
	}
	Q::untrack_held(&run.deps, &entry_id, false, dep_tracker);
	to_release.push(run.deps);
}

fn discard_simple_delivered<Q: NodeQuery>(
	entry_id: EntryId,
	deps: Q::HeldDeps,
	dep_tracker: &mut Q::Tracker<EntryId>,
	to_release: &mut Vec<Q::HeldDeps>,
) {
	Q::untrack_held(&deps, &entry_id, true, dep_tracker);
	to_release.push(deps);
}

fn cost<DT, Q, Map, Func, Marker>(
	costs: Res<simple_api::CostRequests<DT>>,
	mut nodes: Query<&mut simple_api::Costs<DT>, With<SimpleAsyncNode<DT, Q, Map, Func, Marker>>>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	for mut node in &mut nodes {
		node.resize(costs.len(), Some(1.0));
	}
}

fn cancel<DT, Q, Map, Func, Marker>(mut nodes: Query<(&mut SimpleAsyncNode<DT, Q, Map, Func, Marker>, &mut simple_api::Cancels<DT>)>)
where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	for (mut node, mut input) in &mut nodes {
		for cancel in input.drain(..) {
			node.events.push(SimpleEvent::Cancel(cancel.param_id, cancel.range));
		}
	}
}

fn handle<DT, Q, Map, Func, Marker>(mut nodes: Query<(&mut SimpleAsyncNode<DT, Q, Map, Func, Marker>, &mut simple_api::Requests<DT>)>)
where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	for (mut node, mut input) in &mut nodes {
		for request in input.drain(..) {
			node.events.push(SimpleEvent::Request(request.param_id, request.params, request.allowed_tick));
		}
	}
}

struct SimplePropagateScratch<Q: NodeQuery> {
	slot_batches: Vec<Vec<Entity>>,
	dirtied_per_node: Vec<Q::Dirtied>,
	affected: FxHashMap<EntryId, (Option<DirtiedTick>, Option<DirtiedTick>)>,
	to_mark_dirty: Vec<(Entity, ParamId)>,
}

impl<Q: NodeQuery> Default for SimplePropagateScratch<Q> {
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
	mut work: DirtyNotifier,
	mut params: ParamSet<(
		Query<(Entity, &mut SimpleAsyncNode<DT, Q, Map, Func, Marker>)>,
		Q::DirtyAccess,
		Query<'static, 'static, &'static mut simple_api::Dirties<DT>>,
	)>,
	mut scratch: Local<SimplePropagateScratch<Q>>,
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
	for (_, node) in params.p0().iter() {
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
		let mut access = params.p1();
		for (slots, dirtied) in slot_batches.iter().zip(dirtied_per_node.iter_mut()) {
			Q::drain_dirtied(slots, &mut 0, &mut access, dirtied);
		}
	}

	to_mark_dirty.clear();
	{
		let mut nodes = params.p0();
		for ((entity, mut node), dirtied) in nodes.iter_mut().zip(dirtied_per_node.iter()) {
			let node = &mut *node;
			affected.clear();
			Q::collect_dirtied(dirtied, &node.dep_tracker, &mut |&entry_id, tick, active, delivered| {
				let item = affected.entry(entry_id).or_default();
				if active {
					item.0 = Some(item.0.map_or(tick, |prev| prev.min(tick)));
				}
				if delivered {
					item.1 = Some(item.1.map_or(tick, |prev| prev.min(tick)));
				}
			});
			for (entry_id, (active_tick, delivered_tick)) in affected.drain() {
				let Some(entry) = node.entries.get_mut(entry_id) else { continue };
				let dirty = if let Some(tick) = active_tick && let Some(run) = &mut entry.active_run {
					run.dirty_state = run.dirty_state.min(DirtyState::Dirty(tick));
					Some(run.dirty_state)
				} else {
					None
				};
				if let Some(dirty) = dirty && !entry.any_waiting_satisfied(dirty) {
					queue_evaluate(entry_id, entry, &mut node.to_evaluate);
				}
				if delivered_tick.is_some() && entry.used.is_some() {
					to_mark_dirty.push((entity, entry.param_id));
				}
			}
		}
	}

	if !to_mark_dirty.is_empty() {
		work.notify();
		let mut dirtier = params.p2();
		for (entity, param_id) in to_mark_dirty.drain(..) {
			dirtier.get_mut(entity).unwrap().push(simple_api::DirtyDataArgs { param_id, diff: None });
		}
	}
}

struct SimpleRequestBatch<Q: NodeQuery, DT: DataType> {
	slots: Vec<Entity>,
	tracker: Q::Tracker<EntryId>,
	wake_inbox: Option<Arc<Mutex<Vec<u64>>>>,
	to_release: Vec<Q::HeldDeps>,
	running: Vec<(EntryId, SimpleActiveRun<Q, DT>)>,
	to_begin: Vec<(EntryId, DirtyState, Q::Params, u64)>,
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

struct SimpleBegunRun<Q: NodeQuery> {
	entry_id: EntryId,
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
	to_evaluate: Vec<EntryId>,
	to_pump: Vec<EntryId>,
	batches: Vec<SimpleRequestBatch<Q, DT>>,
	started_buf: Vec<(Q::State, Q::HeldDeps)>,
	begun_per_node: Vec<Vec<SimpleBegunRun<Q>>>,
}

impl<DT: DataType, Q: NodeQuery> Default for SimpleUpdateScratch<DT, Q> {
	fn default() -> Self {
		Self {
			slot_batches: Vec::new(),
			initial_to_release: Vec::new(),
			completed_per_node: Vec::new(),
			wake_ids: Vec::new(),
			events: Vec::new(),
			to_evaluate: Vec::new(),
			to_pump: Vec::new(),
			batches: Vec::new(),
			started_buf: Vec::new(),
			begun_per_node: Vec::new(),
		}
	}
}

fn update_requests<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(Query<&mut SimpleAsyncNode<DT, Q, Map, Func, Marker>>, Q::Access)>, mut scratch: Local<SimpleUpdateScratch<DT, Q>>,
	bile_work: Res<BileWork>,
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
		started_buf,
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
	let mut touched_slots = false;
	{
		let mut access = params.p1();
		for (slots, releases) in slot_batches.iter().zip(initial_to_release.iter_mut()) {
			if !releases.is_empty() {
				Q::release_deps(std::mem::take(releases), slots, &mut 0, &mut access);
				touched_slots = true;
			}
		}
		for (slots, completed) in slot_batches.iter().zip(completed_per_node.iter_mut()) {
			Q::drain_completed(slots, &mut 0, &mut access, completed);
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
			for raw in wake_ids.drain(..) {
				if let Some(entry_id) = EntryId::from_raw(raw)
					&& let Some(entry) = node.entries.get_mut(entry_id)
					&& let Some(run) = &entry.active_run
				{
					match &run.phase {
						SimpleRunPhase::Waiting { .. } => queue_evaluate(entry_id, entry, &mut node.to_evaluate),
						SimpleRunPhase::Running { .. } => queue_pump(entry_id, entry, &mut node.to_pump),
					}
				}
			}
			{
				let SimpleAsyncNode { entries, dep_tracker, to_evaluate: eval_q, to_pump: pump_q, .. } = node;
				Q::collect_waiting_completed(completed, dep_tracker, &mut |&entry_id| {
					if let Some(entry) = entries.get_mut(entry_id)
						&& let Some(run) = &entry.active_run
					{
						match &run.phase {
							SimpleRunPhase::Waiting { .. } => queue_evaluate(entry_id, entry, eval_q),
							SimpleRunPhase::Running { .. } => queue_pump(entry_id, entry, pump_q),
						}
					}
				});
			}

			events.clear();
			std::mem::swap(&mut node.events, events);
			for event in events.drain(..) {
				match event {
					SimpleEvent::Request(param_id, params, allowed_tick) => {
						let entry_id = *node.by_param.get_or_insert_with(param_id, || {
							let id = node.entry_ids.alloc();
							node.entries.insert(id, SimpleParamEntry::new(param_id, params));
							id
						});
						let entry = node.entries.get_mut(entry_id).expect("entry just found/inserted");
						entry.waiting.insert(allowed_tick);
						queue_evaluate(entry_id, entry, &mut node.to_evaluate);
					}
					SimpleEvent::Cancel(param_id, range) => {
						let Some(&entry_id) = node.by_param.get(param_id) else { continue };
						let Some(entry) = node.entries.get_mut(entry_id) else { continue };
						entry.cancel(range);
						if !entry.is_active() {
							node.by_param.remove(param_id);
							let entry = node.entries.remove(entry_id).expect("just found");
							node.entry_ids.free(entry_id);
							if let Some(run) = entry.active_run {
								discard_simple_run(entry_id, run, &mut node.dep_tracker, &mut node.to_release);
							}
							if let Some(deps) = entry.delivered_deps {
								discard_simple_delivered::<Q>(entry_id, deps, &mut node.dep_tracker, &mut node.to_release);
							}
						} else if entry.target_tick().is_none()
							&& let Some(run) = entry.active_run.take()
						{
							discard_simple_run(entry_id, run, &mut node.dep_tracker, &mut node.to_release);
						} else if let Some(run) = &entry.active_run
							&& !entry.any_waiting_satisfied(run.dirty_state)
						{
							queue_evaluate(entry_id, entry, &mut node.to_evaluate);
						}
					}
				}
			}

			batch.to_begin.clear();
			to_evaluate.clear();
			std::mem::swap(&mut node.to_evaluate, to_evaluate);
			for entry_id in to_evaluate.drain(..) {
				let Some(entry) = node.entries.get_mut(entry_id) else { continue };
				entry.in_evaluate = false;
				if let Some(mut run) = entry.active_run.take() {
					if let SimpleRunPhase::Waiting { query } = &mut run.phase {
						Q::advance(query, run.target_tick, completed, &entry_id, &mut node.dep_tracker);
					}
					if !entry.any_waiting_satisfied(run.dirty_state) {
						discard_simple_run(entry_id, run, &mut node.dep_tracker, &mut node.to_release);
					} else {
						match &mut run.phase {
							SimpleRunPhase::Waiting { query } if Q::is_ready(query) => {
								let (input, ready_dirty) = Q::take_output(query, run.target_tick);
								run.dirty_state = run.dirty_state.min(ready_dirty);
								if entry.any_waiting_satisfied(run.dirty_state) {
									let SimpleRunPhase::Waiting { query } = run.phase else { unreachable!() };
									let context = SimpleContext::new(entry_id, run.run_id, node.output_inbox.clone(), node.bile_work.clone());
									node.pending_spawns.push(SimplePendingSpawn {
										entry_id,
										params: entry.out_params.clone(),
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
									discard_simple_run(entry_id, run, &mut node.dep_tracker, &mut node.to_release);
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
					let query_params = node.map.map(&entry.out_params);
					let run_id = node.next_run_id;
					node.next_run_id += 1;
					batch.to_begin.push((entry_id, target, query_params, run_id));
				}
			}

			batch.running.clear();
			to_pump.clear();
			std::mem::swap(&mut node.to_pump, to_pump);
			for entry_id in to_pump.drain(..) {
				let Some(entry) = node.entries.get_mut(entry_id) else { continue };
				entry.in_pump = false;
				if let Some(run) = entry.active_run.take() {
					if matches!(run.phase, SimpleRunPhase::Running { .. }) {
						batch.running.push((entry_id, run));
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

	// Step 2: release dropped deps, pump woken running queries, and begin new runs via `access`.
	begun_per_node.resize_with(node_count, Vec::new);
	{
		let mut access = params.p1();
		for ((batch, completed), begun) in batches.iter_mut().zip(completed_per_node.iter()).zip(begun_per_node.iter_mut()) {
			if !batch.to_release.is_empty() {
				Q::release_deps(std::mem::take(&mut batch.to_release), &batch.slots, &mut 0, &mut access);
				touched_slots = true;
			}
			for (entry_id, run) in &mut batch.running {
				if let SimpleRunPhase::Running { query, .. } = &mut run.phase {
					Q::pump(query, &mut run.deps, completed, entry_id, &mut batch.tracker, &batch.slots, &mut 0, &mut access, &mut run.dirty_state);
					touched_slots = true;
				}
			}
			begun.clear();
			if !batch.to_begin.is_empty() {
				let wake_inbox = batch.wake_inbox.as_ref().expect("wake_inbox set in step 1");
				let begin_reqs: SmallVec<[(&Q::Params, DirtyState, u64); 8]> = batch.to_begin.iter()
					.map(|(entry_id, target_tick, query_params, _)| (query_params, *target_tick, entry_id.to_raw()))
					.collect();
				started_buf.clear();
				Q::begin_runs(&begin_reqs, wake_inbox, &bile_work, &batch.slots, &mut 0, &mut access, started_buf);
				touched_slots = true;
				drop(begin_reqs);
				for ((entry_id, target_tick, _, run_id), (query, deps)) in batch.to_begin.drain(..).zip(started_buf.drain(..)) {
					begun.push(SimpleBegunRun { entry_id, run_id, target_tick, query, deps });
				}
			}
		}
	}
	if touched_slots {
		bile_work.notify();
	}

	// Step 3: restore tracker, pumped runs, and queue any immediately-ready begun runs.
	let mut nodes = params.p0();
	for ((mut node, batch), begun_list) in nodes.iter_mut().zip(batches.iter_mut()).zip(begun_per_node.iter_mut()) {
		let node = &mut *node;
		std::mem::swap(&mut node.dep_tracker, &mut batch.tracker);
		batch.wake_inbox = None;
		for (entry_id, run) in batch.running.drain(..) {
			let Some(entry) = node.entries.get_mut(entry_id) else {
				discard_simple_run(entry_id, run, &mut node.dep_tracker, &mut node.to_release);
				continue;
			};
			if entry.any_waiting_satisfied(run.dirty_state) {
				entry.active_run = Some(run);
			} else {
				discard_simple_run(entry_id, run, &mut node.dep_tracker, &mut node.to_release);
				if entry.target_tick().is_some() {
					queue_evaluate(entry_id, entry, &mut node.to_evaluate);
				}
			}
		}

		for mut begun in begun_list.drain(..) {
			let Some(entry) = node.entries.get_mut(begun.entry_id) else {
				node.to_release.push(begun.deps);
				continue;
			};
			if Q::is_ready(&begun.query) {
				let (input, ready_dirty) = Q::take_output(&mut begun.query, begun.target_tick);
				if entry.any_waiting_satisfied(ready_dirty) {
					Q::track_held(&begun.deps, &begun.entry_id, false, &mut node.dep_tracker);
					let context = SimpleContext::new(begun.entry_id, begun.run_id, node.output_inbox.clone(), node.bile_work.clone());
					node.pending_spawns.push(SimplePendingSpawn {
						entry_id: begun.entry_id,
						params: entry.out_params.clone(),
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
						queue_evaluate(begun.entry_id, entry, &mut node.to_evaluate);
					}
				}
			} else {
				Q::track_held(&begun.deps, &begun.entry_id, false, &mut node.dep_tracker);
				Q::track_waiting(&begun.query, &begun.entry_id, &mut node.dep_tracker);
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
	results: Vec<(Entity, Func, Vec<(EntryId, u64, Task<()>)>)>,
	spawned_pool: Vec<Vec<(EntryId, u64, Task<()>)>>,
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
				spawned.push((item.entry_id, item.run_id, task));
			}
			pending_pool.push(pending);
			results.push((entity, func, spawned));
		}
	}

	let mut nodes = params.p0();
	for (entity, func, mut spawned) in results.drain(..) {
		if let Ok((_, mut node)) = nodes.get_mut(entity) {
			node.func = Some(func);
			for (entry_id, run_id, task) in spawned.drain(..) {
				if let Some(entry) = node.entries.get_mut(entry_id)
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

fn pass_outputs<DT, Q, Map, Func, Marker>(
	mut nodes: Query<(&mut SimpleAsyncNode<DT, Q, Map, Func, Marker>, &mut simple_api::Passes<DT>)>, mut messages: Local<Vec<SimpleOutputMsg<DT>>>,
	mut bile_work: BileNotifier,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	for (mut node, mut output) in &mut nodes {
		let node = &mut *node;
		messages.clear();
		{
			let mut inbox = node.output_inbox.lock().unwrap();
			std::mem::swap(&mut *inbox, &mut *messages);
		}

		for msg in messages.drain(..) {
			match msg {
				SimpleOutputMsg::Passed { entry_id, run_id, data } => {
					let Some(entry) = node.entries.get_mut(entry_id) else { continue };
					let Some(run) = entry.active_run.take() else { continue };
					if run.run_id != run_id || !matches!(run.phase, SimpleRunPhase::Running { .. }) {
						entry.active_run = Some(run);
						continue;
					}
					if let SimpleRunPhase::Running { query, .. } = &run.phase {
						Q::untrack_waiting(query, &entry_id, &mut node.dep_tracker);
					}
					if entry.finish(run.dirty_state) {
						Q::promote_held(&run.deps, &entry_id, &mut node.dep_tracker);
						if let Some(old_deps) = entry.delivered_deps.replace(run.deps) {
							discard_simple_delivered::<Q>(entry_id, old_deps, &mut node.dep_tracker, &mut node.to_release);
						}
						output.push(simple_api::PassDataArgs { param_id: entry.param_id, dirty_state: run.dirty_state, data });
						bile_work.notify();
					} else {
						Q::untrack_held(&run.deps, &entry_id, false, &mut node.dep_tracker);
						node.to_release.push(run.deps);
					}
					// A result may satisfy older requests while a fresher one is still waiting.
					if entry.target_tick().is_some() {
						queue_evaluate(entry_id, entry, &mut node.to_evaluate);
					}
				}
				SimpleOutputMsg::DroppedWithoutPass { entry_id, run_id } => {
					let Some(entry) = node.entries.get(entry_id) else { continue };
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

/// [`ComputeTarget`] for `bile_data::simple` async compute nodes.
pub struct SimpleTarget<DT: DataType>(PhantomData<fn() -> DT>);

impl<DT: DataType> ComputeTarget for SimpleTarget<DT> {
	type Data = DT;
	type Sender = SimpleSender<DT>;

	fn install<Q, Map, Func, Marker>(
		app: &mut App,
		map: Map,
		func: Func,
	) where
		Q: NodeQuery,
		Map: QueryMapper<DT::Params, Q>,
		Marker: 'static,
		Func: NodeFunction<DT::Params, SimpleSender<DT>, Marker, Query = Q>,
	{
		app.init_resource::<BileWork>();
		let bile_work = app.world().resource::<BileWork>().clone();
		let mut slots = Vec::new();
		Q::register_and_spawn_slots(app, &mut slots);
		let _ = Func::SysParam::init_state(app.world_mut());
		app.world_mut().spawn((
			Name::new(std::any::type_name::<DT>()),
			simple_api::Costs::<DT>::default(),
			simple_api::Requests::<DT>::default(),
			simple_api::Cancels::<DT>::default(),
			simple_api::Dirties::<DT>::default(),
			simple_api::Passes::<DT>::default(),
			simple_api::Failures::<DT>::default(),
			SimpleAsyncNode::<DT, Q, Map, Func, Marker> {
				map,
				func: Some(func),
				slots,
				events: Vec::new(),
				entry_ids: IdAllocator::default(),
				entries: IdMap::default(),
				by_param: IdMap::default(),
				dep_tracker: Default::default(),
				to_evaluate: Vec::new(),
				to_pump: Vec::new(),
				next_run_id: 0,
				pending_spawns: Vec::new(),
				to_release: Vec::new(),
				wake_inbox: Arc::new(Mutex::new(Vec::new())),
				output_inbox: Arc::new(Mutex::new(Vec::new())),
				bile_work,
				_marker: PhantomData,
			},
		));
		register_node_once::<SimpleAsyncNode<DT, Q, Map, Func, Marker>>(app, |app| {
			app.add_systems(
				crate::CancelSchedule,
				cancel::<DT, Q, Map, Func, Marker>.run_if(
					|nodes: Query<&simple_api::Cancels<DT>, With<SimpleAsyncNode<DT, Q, Map, Func, Marker>>>| {
						nodes.iter().any(|n| !n.is_empty())
					},
				),
			);
			app.add_systems(
				RequestSchedule,
				(
					cost::<DT, Q, Map, Func, Marker>
						.in_set(crate::simple::DataSet::<DT>::ReturnCosts)
						.run_if(simple_api::CostRequests::<DT>::pending),
					handle::<DT, Q, Map, Func, Marker>.run_if(
						|nodes: Query<&simple_api::Requests<DT>, With<SimpleAsyncNode<DT, Q, Map, Func, Marker>>>| {
							nodes.iter().any(|n| !n.is_empty())
						},
					),
					update_requests::<DT, Q, Map, Func, Marker>
						.after(handle::<DT, Q, Map, Func, Marker>)
						.run_if(|nodes: Query<&SimpleAsyncNode<DT, Q, Map, Func, Marker>>, slots: Query<&SlotActivity>| {
							nodes.iter().any(|node| node.needs_update() || SlotActivity::any_completed(&node.slots, &slots))
						}),
				),
			);
			app.add_systems(
				PropagateDirtySchedule,
				propagate_dirty::<DT, Q, Map, Func, Marker>.in_set(Propagate).run_if(
					|nodes: Query<&SimpleAsyncNode<DT, Q, Map, Func, Marker>>, slots: Query<&SlotActivity>| {
						nodes.iter().any(|node| SlotActivity::any_dirty(&node.slots, &slots))
					},
				),
			);
			app.add_systems(
				PostUpdate,
				spawn_ready_tasks::<DT, Q, Map, Func, Marker>.run_if(|nodes: Query<&SimpleAsyncNode<DT, Q, Map, Func, Marker>>| {
					nodes.iter().any(|node| node.has_pending_spawns())
				}),
			);
			app.add_systems(
				crate::PassDataSchedule,
				pass_outputs::<DT, Q, Map, Func, Marker>
					.run_if(|nodes: Query<&SimpleAsyncNode<DT, Q, Map, Func, Marker>>| nodes.iter().any(|node| node.has_output())),
			);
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
