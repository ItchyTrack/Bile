use std::{
	collections::BTreeSet,
	future::Future,
	marker::PhantomData,
	sync::{Arc, Mutex, atomic::{AtomicBool, AtomicUsize, Ordering}},
};

use bevy::{
	ecs::{component::Mutable, system::{SystemParam, SystemParamFunction}},
	prelude::*,
	tasks::{AsyncComputeTaskPool, Task},
};
use bevy_trait_query::RegisterExt;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{
	BileDataSchedule, BileDataSystemSet, DataType, DirtyState, Request,
	cancel_range::in_cancel_range,
	dyn_system_params::DynSystemParams,
	streaming::api as streaming_api,
};
use super::super::{
	builder::{AsyncComputeBuilder, ComputeTarget, CostFn, register_node_once},
	main_thread::BatchParam,
	query::{NodeQuery, QueryMapper},
	query_source::NodeQueryParams,
};

pub(crate) enum StreamOutputMsg<DT: DataType> {
	Part {
		params: DT::Params,
		run_id: u64,
		data: DT::Data,
	},
	Finished {
		params: DT::Params,
		run_id: u64,
	},
}

struct StreamSenderInner<DT: DataType> {
	params: DT::Params,
	run_id: u64,
	inbox: Arc<Mutex<Vec<StreamOutputMsg<DT>>>>,
	cancelled: AtomicBool,
	refs: AtomicUsize,
}

impl<DT: DataType> StreamSenderInner<DT> {
	fn release_ref(&self) {
		if self.refs.fetch_sub(1, Ordering::AcqRel) == 1 && !self.cancelled.load(Ordering::Acquire) {
			self.inbox.lock().unwrap().push(StreamOutputMsg::Finished {
				params: self.params.clone(),
				run_id: self.run_id,
			});
		}
	}
}

/// Handle passed into `streaming` and `streaming::gather` async compute tasks to emit parts incrementally.
pub struct StreamSender<DT: DataType> {
	inner: Arc<StreamSenderInner<DT>>,
}

impl<DT: DataType> Clone for StreamSender<DT> {
	fn clone(&self) -> Self {
		self.inner.refs.fetch_add(1, Ordering::Relaxed);
		Self { inner: self.inner.clone() }
	}
}

impl<DT: DataType> Drop for StreamSender<DT> {
	fn drop(&mut self) {
		self.inner.release_ref();
	}
}

impl<DT: DataType> StreamSender<DT> {
	/// Returns `true` if the node run has been cancelled or superseded.
	pub fn is_cancelled(&self) -> bool {
		self.inner.cancelled.load(Ordering::Acquire)
	}

	/// Queues one streamed part to be delivered on the next `BileDataSchedule::PassData` run.
	pub fn push(&self, data: DT::Data) {
		if !self.inner.cancelled.load(Ordering::Acquire) {
			self.inner.inbox.lock().unwrap().push(StreamOutputMsg::Part {
				params: self.inner.params.clone(),
				run_id: self.inner.run_id,
				data,
			});
		}
	}
}

struct StreamTaskGuard<DT: DataType>(Arc<StreamSenderInner<DT>>);

impl<DT: DataType> Drop for StreamTaskGuard<DT> {
	fn drop(&mut self) {
		self.0.release_ref();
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
	fn new(params: DT::Params, run_id: u64, inbox: Arc<Mutex<Vec<StreamOutputMsg<DT>>>>) -> Self {
		Self {
			inner: Arc::new(StreamSenderInner {
				params,
				run_id,
				inbox,
				cancelled: AtomicBool::new(false),
				refs: AtomicUsize::new(0),
			}),
		}
	}

	fn make_sender(&self) -> StreamSender<DT> {
		self.inner.refs.fetch_add(1, Ordering::Relaxed);
		StreamSender { inner: self.inner.clone() }
	}

	fn make_task_guard(&self) -> StreamTaskGuard<DT> {
		self.inner.refs.fetch_add(1, Ordering::Relaxed);
		StreamTaskGuard(self.inner.clone())
	}

	fn is_cancelled(&self) -> bool {
		self.inner.cancelled.load(Ordering::Acquire)
	}

	fn cancel(&self) {
		self.inner.cancelled.store(true, Ordering::Release);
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
		if oldest.is_none() && latest == DirtyState::UpToDate {
			self.held.clear();
		} else {
			self.held.retain(|h| !in_cancel_range(*h, latest, oldest));
		}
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

fn stream_push_part<D: Clone>(
	entry: &mut StreamEntryState,
	data: D,
	run_dirty: DirtyState,
	mut emit: impl FnMut(StreamPassOp<D>),
) -> bool {
	let mut touched = false;
	let mut i = 0;
	while i < entry.streams.len() {
		if run_dirty.satisfies(entry.streams[i].allowed_tick) {
			let stream_id = entry.streams[i].stream_id;
			entry.streams[i].passed = true;
			touched = true;
			emit(StreamPassOp::Push(stream_id, run_dirty, data.clone()));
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

fn stream_on_finish<D>(
	entry: &mut StreamEntryState,
	run_dirty: DirtyState,
	mut emit: impl FnMut(StreamPassOp<D>),
) -> bool {
	let mut finished_any = false;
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
		delivered_in_flight: bool,
	},
}

struct StreamActiveRun<Q: NodeQuery, DT: DataType> {
	run_id: u64,
	target_tick: DirtyState,
	dirty_state: DirtyState,
	deps: Q::HeldDeps,
	phase: StreamRunPhase<Q, DT>,
}

struct StreamParamEntry<Q: NodeQuery, DT: DataType> {
	stream: StreamEntryState,
	active_run: Option<StreamActiveRun<Q, DT>>,
	delivered_deps: Option<Q::HeldDeps>,
}

impl<Q: NodeQuery, DT: DataType> Default for StreamParamEntry<Q, DT> {
	fn default() -> Self {
		Self {
			stream: StreamEntryState::default(),
			active_run: None,
			delivered_deps: None,
		}
	}
}

pub(crate) struct StreamPendingSpawn<DT: DataType, Q: NodeQuery> {
	params: DT::Params,
	run_id: u64,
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
	dep_tracker: Q::Tracker<DT::Params>,
	to_evaluate: FxHashSet<DT::Params>,
	to_pump_during: FxHashSet<DT::Params>,
	runs_by_id: FxHashMap<u64, DT::Params>,
	next_run_id: u64,
	pending_spawns: Vec<StreamPendingSpawn<DT, Q>>,
	pending_finishes: Vec<(DT::Params, streaming_api::StreamId)>,
	to_release: Vec<Q::HeldDeps>,
	during_inbox: Arc<Mutex<Vec<u64>>>,
	output_inbox: Arc<Mutex<Vec<StreamOutputMsg<DT>>>>,
}

impl<DT: DataType, Q: NodeQuery, Map, Func> StreamCore<DT, Q, Map, Func> {
	pub(crate) fn new(app: &mut App, map: Map, cost: CostFn<DT>, func: Func) -> Self {
		let mut slots = Vec::new();
		Q::register_and_spawn_slots::<NodeQueryParams<Q>>(app, &mut slots);
		Self {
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
			pending_finishes: Vec::new(),
			to_release: Vec::new(),
			during_inbox: Arc::new(Mutex::new(Vec::new())),
			output_inbox: Arc::new(Mutex::new(Vec::new())),
		}
	}

}

fn discard_stream_run<DT: DataType, Q: NodeQuery>(
	out_params: &DT::Params,
	run: StreamActiveRun<Q, DT>,
	dep_tracker: &mut Q::Tracker<DT::Params>,
	runs_by_id: &mut FxHashMap<u64, DT::Params>,
	to_release: &mut Vec<Q::HeldDeps>,
) {
	match &run.phase {
		StreamRunPhase::WaitingBefore { before, .. } => {
			Q::untrack_waiting(before, out_params, dep_tracker);
		}
		StreamRunPhase::Running { during, context, .. } => {
			context.cancel();
			runs_by_id.remove(&run.run_id);
			Q::untrack_during_waiting(during, out_params, dep_tracker);
		}
	}
	Q::untrack_held(&run.deps, out_params, false, dep_tracker);
	to_release.push(run.deps);
}

fn discard_stream_delivered<DT: DataType, Q: NodeQuery>(
	out_params: &DT::Params,
	deps: Q::HeldDeps,
	dep_tracker: &mut Q::Tracker<DT::Params>,
	to_release: &mut Vec<Q::HeldDeps>,
) {
	Q::untrack_held(&deps, out_params, true, dep_tracker);
	to_release.push(deps);
}

pub(crate) struct StreamPropagateScratch<DT: DataType, Q: NodeQuery> {
	slot_batches: Vec<Vec<Entity>>,
	dirtied_per_node: Vec<Q::Dirtied>,
	affected: FxHashMap<DT::Params, (Option<u64>, Option<u64>)>,
	to_mark_dirty: Vec<(DT::Params, u64)>,
}

impl<DT: DataType, Q: NodeQuery> Default for StreamPropagateScratch<DT, Q> {
	fn default() -> Self {
		Self {
			slot_batches: Vec::new(),
			dirtied_per_node: Vec::new(),
			affected: FxHashMap::default(),
			to_mark_dirty: Vec::new(),
		}
	}
}

pub(crate) fn stream_propagate_dirty<C, DT, Q, Map, Func, Dirtier>(
	params: &mut ParamSet<(
		Query<&mut C>,
		DynSystemParams<NodeQueryParams<Q>>,
		Dirtier,
	)>,
	scratch: &mut StreamPropagateScratch<DT, Q>,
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

	let StreamPropagateScratch {
		slot_batches,
		dirtied_per_node,
		affected,
		to_mark_dirty,
	} = scratch;

	let mut node_count = 0;
	for node in params.p0().iter() {
		let core = core_ref(node);
		if node_count == slot_batches.len() {
			slot_batches.push(core.slots.clone());
		} else {
			slot_batches[node_count].clear();
			slot_batches[node_count].extend_from_slice(&core.slots);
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
			let core = core_mut(&mut *node);
			affected.clear();
			Q::collect_dirtied(dirtied, &core.dep_tracker, &mut |out_params, tick, active, delivered| {
				let item = affected.entry(out_params.clone()).or_default();
				if active {
					item.0 = Some(item.0.map_or(tick, |prev| prev.min(tick)));
				}
				if delivered {
					item.1 = Some(item.1.map_or(tick, |prev| prev.min(tick)));
				}
			});
			for (out_params, (active_tick, delivered_tick)) in affected.drain() {
				let Some(entry) = core.entries.get_mut(&out_params) else { continue };
				if let Some(tick) = active_tick && let Some(run) = &mut entry.active_run {
					run.dirty_state = run.dirty_state.min(DirtyState::Dirty { tick });
					if !entry.stream.any_waiting_satisfied(run.dirty_state) {
						core.to_evaluate.insert(out_params.clone());
					}
				}
				if let Some(tick) = delivered_tick && entry.stream.should_notify_dirty() {
					to_mark_dirty.push((out_params, tick));
				}
			}
		}
	}

	if !to_mark_dirty.is_empty() {
		let mut dirtier = params.p2();
		for (out_params, tick) in to_mark_dirty.drain(..) {
			mark_dirty(&mut dirtier, &out_params, tick);
		}
	}
}

pub(crate) struct StreamRequestBatch<Q: NodeQuery, DT: DataType> {
	slots: Vec<Entity>,
	tracker: Q::Tracker<DT::Params>,
	during_inbox: Option<Arc<Mutex<Vec<u64>>>>,
	to_release: Vec<Q::HeldDeps>,
	running: Vec<(DT::Params, StreamActiveRun<Q, DT>)>,
	to_begin: Vec<(DT::Params, DirtyState, Q::BeforeParams, u64)>,
}

impl<Q: NodeQuery, DT: DataType> Default for StreamRequestBatch<Q, DT> {
	fn default() -> Self {
		Self {
			slots: Vec::new(),
			tracker: Default::default(),
			during_inbox: None,
			to_release: Vec::new(),
			running: Vec::new(),
			to_begin: Vec::new(),
		}
	}
}

pub(crate) struct StreamBegunRun<Q: NodeQuery, P> {
	out_params: P,
	run_id: u64,
	target_tick: DirtyState,
	before: Q::BeforeState,
	during: Q::DuringState,
	deps: Q::HeldDeps,
}

pub(crate) struct StreamUpdateScratch<DT: DataType, Q: NodeQuery> {
	slot_batches: Vec<Vec<Entity>>,
	initial_to_release: Vec<Vec<Q::HeldDeps>>,
	completed_per_node: Vec<Q::Completed>,
	during_wake_ids: Vec<u64>,
	events: Vec<StreamEvent<DT>>,
	to_evaluate: FxHashSet<DT::Params>,
	to_pump_during: FxHashSet<DT::Params>,
	batches: Vec<StreamRequestBatch<Q, DT>>,
	begun_per_node: Vec<Vec<StreamBegunRun<Q, DT::Params>>>,
}

impl<DT: DataType, Q: NodeQuery> Default for StreamUpdateScratch<DT, Q> {
	fn default() -> Self {
		Self {
			slot_batches: Vec::new(),
			initial_to_release: Vec::new(),
			completed_per_node: Vec::new(),
			during_wake_ids: Vec::new(),
			events: Vec::new(),
			to_evaluate: FxHashSet::default(),
			to_pump_during: FxHashSet::default(),
			batches: Vec::new(),
			begun_per_node: Vec::new(),
		}
	}
}

pub(crate) fn stream_update_requests<C, DT, Q, Map, Func>(
	params: &mut ParamSet<(
		Query<&mut C>,
		DynSystemParams<NodeQueryParams<Q>>,
	)>,
	scratch: &mut StreamUpdateScratch<DT, Q>,
	core_ref: impl Fn(&C) -> &StreamCore<DT, Q, Map, Func>,
	mut core_mut: impl FnMut(&mut C) -> &mut StreamCore<DT, Q, Map, Func>,
) where
	C: Component<Mutability = Mutable>,
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
{
	let StreamUpdateScratch {
		slot_batches,
		initial_to_release,
		completed_per_node,
		during_wake_ids,
		events,
		to_evaluate,
		to_pump_during,
		batches,
		begun_per_node,
	} = scratch;

	let mut node_count = 0;
	for node in params.p0().iter() {
		let core = core_ref(node);
		if node_count == slot_batches.len() {
			slot_batches.push(core.slots.clone());
		} else {
			slot_batches[node_count].clear();
			slot_batches[node_count].extend_from_slice(&core.slots);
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
			std::mem::swap(&mut core_mut(&mut *node).to_release, releases);
		}
	}

	completed_per_node.resize_with(node_count, Default::default);
	{
		let mut dyn_params = params.p1();
		for (slots, releases) in slot_batches.iter().zip(initial_to_release.iter_mut()) {
			for deps in releases.drain(..) {
				Q::release_deps(deps, slots, &mut 0, &mut dyn_params);
			}
		}
		for (slots, completed) in slot_batches.iter().zip(completed_per_node.iter_mut()) {
			Q::drain_completed(slots, &mut 0, &mut dyn_params, completed);
		}
	}

	// Step 1: apply events, advance woken `Before` entries, queue ready tasks, and gather active `During`/new runs.
	batches.resize_with(node_count, Default::default);
	{
		let mut nodes = params.p0();
		for ((mut node, completed), batch) in nodes.iter_mut().zip(completed_per_node.iter()).zip(batches.iter_mut()) {
			let core = core_mut(&mut *node);
			during_wake_ids.clear();
			{
				let mut inbox = core.during_inbox.lock().unwrap();
				std::mem::swap(&mut *inbox, during_wake_ids);
			}
			for run_id in during_wake_ids.drain(..) {
				if let Some(out_params) = core.runs_by_id.get(&run_id) {
					core.to_pump_during.insert(out_params.clone());
				}
			}
			Q::collect_completed_waiters(
				completed,
				&core.dep_tracker,
				&mut |out_params| {
					core.to_evaluate.insert(out_params.clone());
				},
				&mut |out_params| {
					core.to_pump_during.insert(out_params.clone());
				},
			);

			events.clear();
			std::mem::swap(&mut core.events, events);
			for event in events.drain(..) {
				match event {
					StreamEvent::Request(stream_id, request) => {
						core.entries
							.entry(request.params.clone())
							.or_default()
							.stream
							.on_request(stream_id, request.allowed_tick);
						core.to_evaluate.insert(request.params);
					}
					StreamEvent::Cancel(out_params, latest, oldest) => {
						let Some(entry) = core.entries.get_mut(&out_params) else { continue };
						entry.stream.on_cancel(latest, oldest);
						if !entry.stream.is_active() {
							let entry = core.entries.remove(&out_params).expect("just found");
							if let Some(run) = entry.active_run {
								discard_stream_run(&out_params, run, &mut core.dep_tracker, &mut core.runs_by_id, &mut core.to_release);
							}
							if let Some(deps) = entry.delivered_deps {
								discard_stream_delivered::<DT, Q>(&out_params, deps, &mut core.dep_tracker, &mut core.to_release);
							}
							core.to_evaluate.remove(&out_params);
							core.to_pump_during.remove(&out_params);
						} else if entry.stream.target_tick().is_none()
							&& let Some(run) = entry.active_run.take()
						{
							discard_stream_run(&out_params, run, &mut core.dep_tracker, &mut core.runs_by_id, &mut core.to_release);
							core.to_pump_during.remove(&out_params);
						} else if let Some(run) = &entry.active_run
							&& !entry.stream.any_waiting_satisfied(run.dirty_state)
						{
							core.to_evaluate.insert(out_params);
						}
					}
				}
			}

			batch.to_begin.clear();
			to_evaluate.clear();
			std::mem::swap(&mut core.to_evaluate, to_evaluate);
			for out_params in to_evaluate.drain() {
				let Some(entry) = core.entries.get_mut(&out_params) else { continue };
				if let Some(mut run) = entry.active_run.take() {
					if let StreamRunPhase::WaitingBefore { before, .. } = &mut run.phase {
						Q::advance_before(before, run.target_tick, completed, &out_params, &mut core.dep_tracker);
					}
					if !entry.stream.any_waiting_satisfied(run.dirty_state) {
						if entry.stream.should_notify_dirty() {
							stream_on_stale_abort(&mut entry.stream, |stream_id| {
								core.pending_finishes.push((out_params.clone(), stream_id));
							});
						}
						discard_stream_run(&out_params, run, &mut core.dep_tracker, &mut core.runs_by_id, &mut core.to_release);
					} else {
						match run.phase {
							StreamRunPhase::WaitingBefore { before, during } if Q::is_before_ready(&before) => {
								let (input, before_dirty) = Q::take_input(before, &during, run.target_tick);
								run.dirty_state = run.dirty_state.min(before_dirty);
								if entry.stream.any_waiting_satisfied(run.dirty_state) {
									let context = StreamContext::new(out_params.clone(), run.run_id, core.output_inbox.clone());
									core.runs_by_id.insert(run.run_id, out_params.clone());
									core.pending_spawns.push(StreamPendingSpawn {
										params: out_params.clone(),
										run_id: run.run_id,
										input,
										context: context.clone(),
									});
									run.phase = StreamRunPhase::Running {
										during,
										context,
										task: None,
										delivered_in_flight: false,
									};
									entry.active_run = Some(run);
								} else {
									Q::untrack_held(&run.deps, &out_params, false, &mut core.dep_tracker);
									core.to_release.push(run.deps);
								}
							}
							StreamRunPhase::WaitingBefore { before, during } => {
								run.phase = StreamRunPhase::WaitingBefore { before, during };
								entry.active_run = Some(run);
							}
							StreamRunPhase::Running { .. } => {
								entry.active_run = Some(run);
							}
						}
					}
				}
				if entry.active_run.is_none()
					&& let Some(target) = entry.stream.target_tick()
				{
					let before_params = core.map.map(&out_params);
					let run_id = core.next_run_id;
					core.next_run_id += 1;
					batch.to_begin.push((out_params, target, before_params, run_id));
				}
			}

			batch.running.clear();
			to_pump_during.clear();
			std::mem::swap(&mut core.to_pump_during, to_pump_during);
			for out_params in to_pump_during.drain() {
				let Some(entry) = core.entries.get_mut(&out_params) else { continue };
				if let Some(run) = entry.active_run.take() {
					if matches!(run.phase, StreamRunPhase::Running { .. }) {
						batch.running.push((out_params, run));
					} else {
						entry.active_run = Some(run);
					}
				}
			}

			batch.slots.clear();
			batch.slots.extend_from_slice(&core.slots);
			std::mem::swap(&mut core.dep_tracker, &mut batch.tracker);
			batch.during_inbox = Some(core.during_inbox.clone());
			batch.to_release.clear();
			std::mem::swap(&mut core.to_release, &mut batch.to_release);
		}
	}

	// Step 2: release dropped deps, pump woken `During` queries, and begin new runs via `dyn_params`.
	begun_per_node.resize_with(node_count, Vec::new);
	{
		let mut dyn_params = params.p1();
		for ((batch, completed), begun) in batches.iter_mut().zip(completed_per_node.iter()).zip(begun_per_node.iter_mut()) {
			for deps in batch.to_release.drain(..) {
				Q::release_deps(deps, &batch.slots, &mut 0, &mut dyn_params);
			}
			for (out_params, run) in &mut batch.running {
				if let StreamRunPhase::Running { during, .. } = &mut run.phase {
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
			begun.clear();
			let during_inbox = batch.during_inbox.as_ref().expect("during_inbox set in step 1");
			for (out_params, target_tick, before_params, run_id) in batch.to_begin.drain(..) {
				let (before, during, deps) = Q::begin_run(
					before_params,
					target_tick,
					run_id,
					during_inbox,
					&batch.slots,
					&mut 0,
					&mut dyn_params,
				);
				begun.push(StreamBegunRun { out_params, run_id, target_tick, before, during, deps });
			}
		}
	}

	// Step 3: restore tracker, pumped runs, and queue any immediately-ready begun runs.
	let mut nodes = params.p0();
	for ((mut node, batch), begun_list) in nodes.iter_mut().zip(batches.iter_mut()).zip(begun_per_node.iter_mut()) {
		let core = core_mut(&mut *node);
		std::mem::swap(&mut core.dep_tracker, &mut batch.tracker);
		batch.during_inbox = None;
		for (out_params, run) in batch.running.drain(..) {
			let Some(entry) = core.entries.get_mut(&out_params) else {
				discard_stream_run(&out_params, run, &mut core.dep_tracker, &mut core.runs_by_id, &mut core.to_release);
				continue;
			};
			if entry.stream.any_waiting_satisfied(run.dirty_state) {
				entry.active_run = Some(run);
			} else {
				if entry.stream.should_notify_dirty() {
					stream_on_stale_abort(&mut entry.stream, |stream_id| {
						core.pending_finishes.push((out_params.clone(), stream_id));
					});
				}
				discard_stream_run(&out_params, run, &mut core.dep_tracker, &mut core.runs_by_id, &mut core.to_release);
				if entry.stream.target_tick().is_some() {
					core.to_evaluate.insert(out_params);
				}
			}
		}

		for begun in begun_list.drain(..) {
			let Some(entry) = core.entries.get_mut(&begun.out_params) else {
				core.to_release.push(begun.deps);
				continue;
			};
			if Q::is_before_ready(&begun.before) {
				let (input, before_dirty) = Q::take_input(begun.before, &begun.during, begun.target_tick);
				if entry.stream.any_waiting_satisfied(before_dirty) {
					Q::track_held(&begun.deps, &begun.out_params, false, &mut core.dep_tracker);
					let context = StreamContext::new(begun.out_params.clone(), begun.run_id, core.output_inbox.clone());
					core.runs_by_id.insert(begun.run_id, begun.out_params.clone());
					core.pending_spawns.push(StreamPendingSpawn {
						params: begun.out_params.clone(),
						run_id: begun.run_id,
						input,
						context: context.clone(),
					});
					entry.active_run = Some(StreamActiveRun {
						run_id: begun.run_id,
						target_tick: begun.target_tick,
						dirty_state: before_dirty,
						deps: begun.deps,
						phase: StreamRunPhase::Running {
							during: begun.during,
							context,
							task: None,
							delivered_in_flight: false,
						},
					});
				} else {
					core.to_release.push(begun.deps);
					if entry.stream.target_tick().is_some() {
						core.to_evaluate.insert(begun.out_params);
					}
				}
			} else {
				Q::track_held(&begun.deps, &begun.out_params, false, &mut core.dep_tracker);
				Q::track_waiting(&begun.before, &begun.out_params, &mut core.dep_tracker);
				entry.active_run = Some(StreamActiveRun {
					run_id: begun.run_id,
					target_tick: begun.target_tick,
					dirty_state: DirtyState::UpToDate,
					deps: begun.deps,
					phase: StreamRunPhase::WaitingBefore { before: begun.before, during: begun.during },
				});
			}
		}
	}
}

pub(crate) struct StreamSpawnScratch<DT: DataType, Q: NodeQuery, Func> {
	drained: Vec<(Entity, Func, Vec<StreamPendingSpawn<DT, Q>>)>,
	pending_pool: Vec<Vec<StreamPendingSpawn<DT, Q>>>,
	results: Vec<(Entity, Func, Vec<(DT::Params, u64, Task<()>)>)>,
	spawned_pool: Vec<Vec<(DT::Params, u64, Task<()>)>>,
}

impl<DT: DataType, Q: NodeQuery, Func> Default for StreamSpawnScratch<DT, Q, Func> {
	fn default() -> Self {
		Self {
			drained: Vec::new(),
			pending_pool: Vec::new(),
			results: Vec::new(),
			spawned_pool: Vec::new(),
		}
	}
}

pub(crate) fn stream_spawn_ready_tasks<C, DT, Q, Map, Func, Marker>(
	params: &mut ParamSet<(
		Query<(Entity, &mut C)>,
		BatchParam<'_, '_, Func::Param>,
	)>,
	scratch: &mut StreamSpawnScratch<DT, Q, Func>,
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
	let StreamSpawnScratch {
		drained,
		pending_pool,
		results,
		spawned_pool,
	} = scratch;

	drained.clear();
	{
		let mut nodes = params.p0();
		for (entity, mut node) in &mut nodes {
			let core = core_mut(&mut *node);
			if core.pending_spawns.is_empty() { continue; }
			let func = core.func.take().expect("streaming node func missing");
			let mut pending = pending_pool.pop().unwrap_or_default();
			pending.clear();
			std::mem::swap(&mut core.pending_spawns, &mut pending);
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
			pending_pool.push(pending);
			results.push((entity, func, spawned));
		}
	}

	let mut nodes = params.p0();
	for (entity, func, mut spawned) in results.drain(..) {
		if let Ok((_, mut node)) = nodes.get_mut(entity) {
			let core = core_mut(&mut *node);
			core.func = Some(func);
			for (out_params, run_id, task) in spawned.drain(..) {
				if let Some(entry) = core.entries.get_mut(&out_params)
					&& let Some(run) = &mut entry.active_run
					&& run.run_id == run_id
					&& let StreamRunPhase::Running { task: slot, .. } = &mut run.phase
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

pub(crate) struct StreamPollScratch<DT: DataType> {
	finishes: Vec<(DT::Params, streaming_api::StreamId)>,
	messages: Vec<StreamOutputMsg<DT>>,
}

impl<DT: DataType> Default for StreamPollScratch<DT> {
	fn default() -> Self {
		Self {
			finishes: Vec::new(),
			messages: Vec::new(),
		}
	}
}

pub(crate) fn stream_poll_outputs<C, DT, Q, Map, Func>(
	nodes: &mut Query<(Entity, &mut C)>,
	scratch: &mut StreamPollScratch<DT>,
	mut core_mut: impl FnMut(&mut C) -> &mut StreamCore<DT, Q, Map, Func>,
	mut emit: impl FnMut(Entity, &DT::Params, StreamPassOp<DT::Data>),
) where
	C: Component<Mutability = Mutable>,
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
{
	let StreamPollScratch { finishes, messages } = scratch;
	for (node_entity, mut node) in nodes.iter_mut() {
		let core = core_mut(&mut *node);
		finishes.clear();
		std::mem::swap(&mut core.pending_finishes, finishes);
		for (out_params, stream_id) in finishes.drain(..) {
			emit(node_entity, &out_params, StreamPassOp::Finish(stream_id));
		}
		messages.clear();
		{
			let mut inbox = core.output_inbox.lock().unwrap();
			std::mem::swap(&mut *inbox, messages);
		}
		for msg in messages.drain(..) {
			match msg {
				StreamOutputMsg::Part { params: out_params, run_id, data } => {
					let Some(entry) = core.entries.get_mut(&out_params) else { continue };
					let Some(run) = &mut entry.active_run else { continue };
					if run.run_id != run_id { continue; }
					let StreamRunPhase::Running { delivered_in_flight, .. } = &mut run.phase else { continue };
					if stream_push_part(&mut entry.stream, data, run.dirty_state, |op| {
						emit(node_entity, &out_params, op);
					}) {
						*delivered_in_flight = true;
					}
				}
				StreamOutputMsg::Finished { params: out_params, run_id } => {
					let Some(entry) = core.entries.get_mut(&out_params) else { continue };
					let Some(run) = entry.active_run.take() else { continue };
					if run.run_id != run_id || !matches!(run.phase, StreamRunPhase::Running { .. }) {
						entry.active_run = Some(run);
						continue;
					}
					core.runs_by_id.remove(&run_id);
					let StreamRunPhase::Running { during, delivered_in_flight, .. } = &run.phase else { unreachable!() };
					Q::untrack_during_waiting(during, &out_params, &mut core.dep_tracker);
					let delivered = stream_on_finish(&mut entry.stream, run.dirty_state, |op| {
						emit(node_entity, &out_params, op);
					}) || *delivered_in_flight;
					if delivered {
						Q::promote_held(&run.deps, &out_params, &mut core.dep_tracker);
						if let Some(old_deps) = entry.delivered_deps.replace(run.deps) {
							discard_stream_delivered::<DT, Q>(&out_params, old_deps, &mut core.dep_tracker, &mut core.to_release);
						}
					} else {
						Q::untrack_held(&run.deps, &out_params, false, &mut core.dep_tracker);
						core.to_release.push(run.deps);
					}
					if entry.active_run.is_none() && entry.stream.target_tick().is_some() {
						core.to_evaluate.insert(out_params);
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
		DynSystemParams<NodeQueryParams<Q>>,
		streaming_api::DataDirtier<'static, 'static, DT>,
	)>,
	mut scratch: Local<StreamPropagateScratch<DT, Q>>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	stream_propagate_dirty(
		&mut params,
		&mut scratch,
		|node| &node.core,
		|node| &mut node.core,
		|dirtier, p, tick| dirtier.mark_dirty(p, tick, None),
	);
}

fn update_requests<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<&mut StreamAsyncNode<DT, Q, Map, Func, Marker>>,
		DynSystemParams<NodeQueryParams<Q>>,
	)>,
	mut scratch: Local<StreamUpdateScratch<DT, Q>>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	stream_update_requests(&mut params, &mut scratch, |node| &node.core, |node| &mut node.core);
}

fn spawn_ready_tasks<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<(Entity, &mut StreamAsyncNode<DT, Q, Map, Func, Marker>)>,
		BatchParam<'_, '_, Func::Param>,
	)>,
	mut scratch: Local<StreamSpawnScratch<DT, Q, Func>>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Marker: 'static,
	Func: SystemParamFunction<Marker, In = In<Q::NodeInput<DT::Params, StreamSender<DT>>>>,
	Func::Out: Future<Output = ()> + Send + 'static,
	Func::Param: 'static,
{
	stream_spawn_ready_tasks(&mut params, &mut scratch, |node| &mut node.core);
}

struct StreamPassScratch<DT: DataType> {
	poll: StreamPollScratch<DT>,
	ops: Vec<StreamPassOp<DT::Data>>,
}

impl<DT: DataType> Default for StreamPassScratch<DT> {
	fn default() -> Self {
		Self {
			poll: StreamPollScratch::default(),
			ops: Vec::new(),
		}
	}
}

fn pass_outputs<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<(Entity, &mut StreamAsyncNode<DT, Q, Map, Func, Marker>)>,
		streaming_api::DataPasser<'static, 'static, DT>,
	)>,
	mut scratch: Local<StreamPassScratch<DT>>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	let StreamPassScratch { poll, ops } = &mut *scratch;
	ops.clear();
	{
		let mut nodes = params.p0();
		stream_poll_outputs(&mut nodes, poll, |node| &mut node.core, |_, _, op| ops.push(op));
	}
	if ops.is_empty() { return; }

	let mut passer = params.p1();
	for op in ops.drain(..) {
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
