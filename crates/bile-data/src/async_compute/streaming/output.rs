use std::{
	collections::BTreeSet,
	marker::PhantomData,
	sync::{Arc, Mutex, atomic::{AtomicBool, AtomicUsize, Ordering}},
};

use bevy::{
	ecs::{component::Mutable, system::SystemParam},
	prelude::*,
	tasks::{AsyncComputeTaskPool, Task},
};
use bevy_trait_query::RegisterExt;
use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::{
	BileDataSchedule, BileDataSystemSet, CostArgs, DataType, DirtyState, ParamId,
	cancel_range::in_cancel_range,
	dyn_system_params::DynSystemParams,
	id::{EntryId, IdAllocator, IdMap},
	streaming::api as streaming_api,
};
use super::super::{
	builder::{AsyncComputeBuilder, ComputeTarget, CostFn, register_node_once},
	main_thread::BatchParam,
	param::{NodeCtx, NodeFunction, NodeParam},
	query::{NodeQuery, QueryMapper},
	query_source::NodeQueryParams,
};

pub(crate) enum StreamOutputMsg<DT: DataType> {
	Part {
		entry_id: EntryId,
		run_id: u64,
		data: DT::Data,
	},
	Finished {
		entry_id: EntryId,
		run_id: u64,
	},
}

struct StreamSenderInner<DT: DataType> {
	entry_id: EntryId,
	run_id: u64,
	inbox: Arc<Mutex<Vec<StreamOutputMsg<DT>>>>,
	cancelled: AtomicBool,
	refs: AtomicUsize,
}

impl<DT: DataType> StreamSenderInner<DT> {
	fn release_ref(&self) {
		if self.refs.fetch_sub(1, Ordering::AcqRel) == 1 && !self.cancelled.load(Ordering::Acquire) {
			self.inbox.lock().unwrap().push(StreamOutputMsg::Finished {
				entry_id: self.entry_id,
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
				entry_id: self.inner.entry_id,
				run_id: self.inner.run_id,
				data,
			});
		}
	}
}

impl<DT: DataType, OutParams> NodeParam<OutParams, StreamSender<DT>> for StreamSender<DT> {
	type Query = ();
	type SysParam = ();
	type Item<'w, 's> = Self;

	fn fetch<'w, 's>(
		ctx: &NodeCtx<'_, 'w, 's, OutParams, StreamSender<DT>>,
		(): (),
		(): (),
	) -> Self {
		ctx.sender.clone()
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
	fn new(entry_id: EntryId, run_id: u64, inbox: Arc<Mutex<Vec<StreamOutputMsg<DT>>>>) -> Self {
		Self {
			inner: Arc::new(StreamSenderInner {
				entry_id,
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
	Request(streaming_api::StreamId, ParamId, DT::Params, DirtyState),
	Cancel(ParamId, DirtyState, Option<u64>),
}

enum StreamRunPhase<Q: NodeQuery, DT: DataType> {
	Waiting {
		query: Q::State,
	},
	Running {
		query: Q::State,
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
	param_id: ParamId,
	out_params: DT::Params,
	stream: StreamEntryState,
	active_run: Option<StreamActiveRun<Q, DT>>,
	delivered_deps: Option<Q::HeldDeps>,
	in_evaluate: bool,
	in_pump: bool,
}

impl<Q: NodeQuery, DT: DataType> StreamParamEntry<Q, DT> {
	fn new(param_id: ParamId, out_params: DT::Params) -> Self {
		Self {
			param_id,
			out_params,
			stream: StreamEntryState::default(),
			active_run: None,
			delivered_deps: None,
			in_evaluate: false,
			in_pump: false,
		}
	}
}

pub(crate) struct StreamPendingSpawn<DT: DataType, Q: NodeQuery> {
	entry_id: EntryId,
	params: DT::Params,
	run_id: u64,
	input: Q::Output,
	context: StreamContext<DT>,
}

/// Shared state composed by [`StreamAsyncNode`] and [`GatherAsyncNode`](super::GatherAsyncNode).
pub(crate) struct StreamCore<DT: DataType, Q: NodeQuery, Map, Func> {
	pub(crate) cost: CostFn<DT>,
	map: Map,
	func: Option<Func>,
	slots: Vec<Entity>,
	pub(crate) events: Vec<StreamEvent<DT>>,
	entry_ids: IdAllocator<EntryId>,
	entries: IdMap<EntryId, StreamParamEntry<Q, DT>>,
	by_param: IdMap<ParamId, EntryId>,
	dep_tracker: Q::Tracker<EntryId>,
	to_evaluate: Vec<EntryId>,
	to_pump: Vec<EntryId>,
	next_run_id: u64,
	pending_spawns: Vec<StreamPendingSpawn<DT, Q>>,
	pending_finishes: Vec<streaming_api::StreamId>,
	to_release: Vec<Q::HeldDeps>,
	wake_inbox: Arc<Mutex<Vec<u64>>>,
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
			entry_ids: IdAllocator::default(),
			entries: IdMap::default(),
			by_param: IdMap::default(),
			dep_tracker: Default::default(),
			to_evaluate: Vec::new(),
			to_pump: Vec::new(),
			next_run_id: 0,
			pending_spawns: Vec::new(),
			pending_finishes: Vec::new(),
			to_release: Vec::new(),
			wake_inbox: Arc::new(Mutex::new(Vec::new())),
			output_inbox: Arc::new(Mutex::new(Vec::new())),
		}
	}
}

#[inline]
fn queue_evaluate<Q: NodeQuery, DT: DataType>(
	entry_id: EntryId,
	entry: &mut StreamParamEntry<Q, DT>,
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
	entry: &mut StreamParamEntry<Q, DT>,
	to_pump: &mut Vec<EntryId>,
) {
	if !entry.in_pump {
		entry.in_pump = true;
		to_pump.push(entry_id);
	}
}

fn discard_stream_run<DT: DataType, Q: NodeQuery>(
	entry_id: EntryId,
	run: StreamActiveRun<Q, DT>,
	dep_tracker: &mut Q::Tracker<EntryId>,
	to_release: &mut Vec<Q::HeldDeps>,
) {
	match &run.phase {
		StreamRunPhase::Waiting { query } => {
			Q::untrack_waiting(query, &entry_id, dep_tracker);
		}
		StreamRunPhase::Running { query, context, .. } => {
			context.cancel();
			Q::untrack_waiting(query, &entry_id, dep_tracker);
		}
	}
	Q::untrack_held(&run.deps, &entry_id, false, dep_tracker);
	to_release.push(run.deps);
}

fn discard_stream_delivered<DT: DataType, Q: NodeQuery>(
	entry_id: EntryId,
	deps: Q::HeldDeps,
	dep_tracker: &mut Q::Tracker<EntryId>,
	to_release: &mut Vec<Q::HeldDeps>,
) {
	Q::untrack_held(&deps, &entry_id, true, dep_tracker);
	to_release.push(deps);
}

pub(crate) struct StreamPropagateScratch<Q: NodeQuery> {
	slot_batches: Vec<Vec<Entity>>,
	dirtied_per_node: Vec<Q::Dirtied>,
	affected: FxHashMap<EntryId, (Option<u64>, Option<u64>)>,
	to_mark_dirty: Vec<(ParamId, u64)>,
}

impl<Q: NodeQuery> Default for StreamPropagateScratch<Q> {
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
	scratch: &mut StreamPropagateScratch<Q>,
	core_ref: impl Fn(&C) -> &StreamCore<DT, Q, Map, Func>,
	mut core_mut: impl FnMut(&mut C) -> &mut StreamCore<DT, Q, Map, Func>,
	mut mark_dirty: impl FnMut(&mut bevy::ecs::system::SystemParamItem<'_, '_, Dirtier>, &[(ParamId, u64)]),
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
			Q::collect_dirtied(dirtied, &core.dep_tracker, &mut |&entry_id, tick, active, delivered| {
				let item = affected.entry(entry_id).or_default();
				if active {
					item.0 = Some(item.0.map_or(tick, |prev| prev.min(tick)));
				}
				if delivered {
					item.1 = Some(item.1.map_or(tick, |prev| prev.min(tick)));
				}
			});
			for (entry_id, (active_tick, delivered_tick)) in affected.drain() {
				let Some(entry) = core.entries.get_mut(entry_id) else { continue };
				if let Some(tick) = active_tick && let Some(run) = &mut entry.active_run {
					run.dirty_state = run.dirty_state.min(DirtyState::Dirty { tick });
					if !entry.stream.any_waiting_satisfied(run.dirty_state) {
						queue_evaluate(entry_id, entry, &mut core.to_evaluate);
					}
				}
				if let Some(tick) = delivered_tick && entry.stream.should_notify_dirty() {
					to_mark_dirty.push((entry.param_id, tick));
				}
			}
		}
	}

	if !to_mark_dirty.is_empty() {
		let mut dirtier = params.p2();
		mark_dirty(&mut dirtier, to_mark_dirty);
		to_mark_dirty.clear();
	}
}

pub(crate) struct StreamRequestBatch<Q: NodeQuery, DT: DataType> {
	slots: Vec<Entity>,
	tracker: Q::Tracker<EntryId>,
	wake_inbox: Option<Arc<Mutex<Vec<u64>>>>,
	to_release: Vec<Q::HeldDeps>,
	running: Vec<(EntryId, StreamActiveRun<Q, DT>)>,
	to_begin: Vec<(EntryId, DirtyState, Q::Params, u64)>,
}

impl<Q: NodeQuery, DT: DataType> Default for StreamRequestBatch<Q, DT> {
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

pub(crate) struct StreamBegunRun<Q: NodeQuery> {
	entry_id: EntryId,
	run_id: u64,
	target_tick: DirtyState,
	query: Q::State,
	deps: Q::HeldDeps,
}

pub(crate) struct StreamUpdateScratch<DT: DataType, Q: NodeQuery> {
	slot_batches: Vec<Vec<Entity>>,
	initial_to_release: Vec<Vec<Q::HeldDeps>>,
	completed_per_node: Vec<Q::Completed>,
	wake_ids: Vec<u64>,
	events: Vec<StreamEvent<DT>>,
	to_evaluate: Vec<EntryId>,
	to_pump: Vec<EntryId>,
	batches: Vec<StreamRequestBatch<Q, DT>>,
	started_buf: Vec<(Q::State, Q::HeldDeps)>,
	begun_per_node: Vec<Vec<StreamBegunRun<Q>>>,
}

impl<DT: DataType, Q: NodeQuery> Default for StreamUpdateScratch<DT, Q> {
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
		wake_ids,
		events,
		to_evaluate,
		to_pump,
		batches,
		started_buf,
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
			let core = core_mut(&mut *node);
			wake_ids.clear();
			{
				let mut inbox = core.wake_inbox.lock().unwrap();
				std::mem::swap(&mut *inbox, wake_ids);
			}
			for raw in wake_ids.drain(..) {
				if let Some(entry_id) = EntryId::from_raw(raw)
					&& let Some(entry) = core.entries.get_mut(entry_id)
					&& let Some(run) = &entry.active_run
				{
					match &run.phase {
						StreamRunPhase::Waiting { .. } => queue_evaluate(entry_id, entry, &mut core.to_evaluate),
						StreamRunPhase::Running { .. } => queue_pump(entry_id, entry, &mut core.to_pump),
					}
				}
			}
			{
				let StreamCore { entries, dep_tracker, to_evaluate: eval_q, to_pump: pump_q, .. } = core;
				Q::collect_waiting_completed(
					completed,
					dep_tracker,
					&mut |&entry_id| {
						if let Some(entry) = entries.get_mut(entry_id)
							&& let Some(run) = &entry.active_run
						{
							match &run.phase {
								StreamRunPhase::Waiting { .. } => queue_evaluate(entry_id, entry, eval_q),
								StreamRunPhase::Running { .. } => queue_pump(entry_id, entry, pump_q),
							}
						}
					},
				);
			}

			events.clear();
			std::mem::swap(&mut core.events, events);
			for event in events.drain(..) {
				match event {
					StreamEvent::Request(stream_id, param_id, params, allowed_tick) => {
						let entry_id = *core.by_param.get_or_insert_with(param_id, || {
							let id = core.entry_ids.alloc();
							core.entries.insert(id, StreamParamEntry::new(param_id, params));
							id
						});
						let entry = core.entries.get_mut(entry_id).expect("entry just found/inserted");
						entry.stream.on_request(stream_id, allowed_tick);
						queue_evaluate(entry_id, entry, &mut core.to_evaluate);
					}
					StreamEvent::Cancel(param_id, latest, oldest) => {
						let Some(&entry_id) = core.by_param.get(param_id) else { continue };
						let Some(entry) = core.entries.get_mut(entry_id) else { continue };
						entry.stream.on_cancel(latest, oldest);
						if !entry.stream.is_active() {
							core.by_param.remove(param_id);
							let entry = core.entries.remove(entry_id).expect("just found");
							core.entry_ids.free(entry_id);
							if let Some(run) = entry.active_run {
								discard_stream_run(entry_id, run, &mut core.dep_tracker, &mut core.to_release);
							}
							if let Some(deps) = entry.delivered_deps {
								discard_stream_delivered::<DT, Q>(entry_id, deps, &mut core.dep_tracker, &mut core.to_release);
							}
						} else if entry.stream.target_tick().is_none()
							&& let Some(run) = entry.active_run.take()
						{
							discard_stream_run(entry_id, run, &mut core.dep_tracker, &mut core.to_release);
						} else if let Some(run) = &entry.active_run
							&& !entry.stream.any_waiting_satisfied(run.dirty_state)
						{
							queue_evaluate(entry_id, entry, &mut core.to_evaluate);
						}
					}
				}
			}

			batch.to_begin.clear();
			to_evaluate.clear();
			std::mem::swap(&mut core.to_evaluate, to_evaluate);
			for entry_id in to_evaluate.drain(..) {
				let Some(entry) = core.entries.get_mut(entry_id) else { continue };
				entry.in_evaluate = false;
				if let Some(mut run) = entry.active_run.take() {
					if let StreamRunPhase::Waiting { query } = &mut run.phase {
						Q::advance(query, run.target_tick, completed, &entry_id, &mut core.dep_tracker);
					}
					if !entry.stream.any_waiting_satisfied(run.dirty_state) {
						if entry.stream.should_notify_dirty() {
							stream_on_stale_abort(&mut entry.stream, |stream_id| {
								core.pending_finishes.push(stream_id);
							});
						}
						discard_stream_run(entry_id, run, &mut core.dep_tracker, &mut core.to_release);
					} else {
						match &mut run.phase {
							StreamRunPhase::Waiting { query } if Q::is_ready(query) => {
								let (input, ready_dirty) = Q::take_output(query, run.target_tick);
								run.dirty_state = run.dirty_state.min(ready_dirty);
								if entry.stream.any_waiting_satisfied(run.dirty_state) {
									let StreamRunPhase::Waiting { query } = run.phase else { unreachable!() };
									let context = StreamContext::new(entry_id, run.run_id, core.output_inbox.clone());
									core.pending_spawns.push(StreamPendingSpawn {
										entry_id,
										params: entry.out_params.clone(),
										run_id: run.run_id,
										input,
										context: context.clone(),
									});
									run.phase = StreamRunPhase::Running {
										query,
										context,
										task: None,
										delivered_in_flight: false,
									};
									entry.active_run = Some(run);
								} else {
									discard_stream_run(entry_id, run, &mut core.dep_tracker, &mut core.to_release);
								}
							}
							StreamRunPhase::Waiting { .. } | StreamRunPhase::Running { .. } => {
								entry.active_run = Some(run);
							}
						}
					}
				}
				if entry.active_run.is_none()
					&& let Some(target) = entry.stream.target_tick()
				{
					let query_params = core.map.map(&entry.out_params);
					let run_id = core.next_run_id;
					core.next_run_id += 1;
					batch.to_begin.push((entry_id, target, query_params, run_id));
				}
			}

			batch.running.clear();
			to_pump.clear();
			std::mem::swap(&mut core.to_pump, to_pump);
			for entry_id in to_pump.drain(..) {
				let Some(entry) = core.entries.get_mut(entry_id) else { continue };
				entry.in_pump = false;
				if let Some(run) = entry.active_run.take() {
					if matches!(run.phase, StreamRunPhase::Running { .. }) {
						batch.running.push((entry_id, run));
					} else {
						entry.active_run = Some(run);
					}
				}
			}

			batch.slots.clear();
			batch.slots.extend_from_slice(&core.slots);
			std::mem::swap(&mut core.dep_tracker, &mut batch.tracker);
			batch.wake_inbox = Some(core.wake_inbox.clone());
			batch.to_release.clear();
			std::mem::swap(&mut core.to_release, &mut batch.to_release);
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
			for (entry_id, run) in &mut batch.running {
				if let StreamRunPhase::Running { query, .. } = &mut run.phase {
					Q::pump(
						query,
						&mut run.deps,
						completed,
						entry_id,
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
				let begin_reqs: SmallVec<[(&Q::Params, DirtyState, u64); 8]> = batch.to_begin.iter()
					.map(|(entry_id, target_tick, query_params, _)| (query_params, *target_tick, entry_id.to_raw()))
					.collect();
				started_buf.clear();
				Q::begin_runs(&begin_reqs, wake_inbox, &batch.slots, &mut 0, &mut dyn_params, started_buf);
				drop(begin_reqs);
				for ((entry_id, target_tick, _, run_id), (query, deps)) in batch.to_begin.drain(..).zip(started_buf.drain(..)) {
					begun.push(StreamBegunRun { entry_id, run_id, target_tick, query, deps });
				}
			}
		}
	}

	// Step 3: restore tracker, pumped runs, and queue any immediately-ready begun runs.
	let mut nodes = params.p0();
	for ((mut node, batch), begun_list) in nodes.iter_mut().zip(batches.iter_mut()).zip(begun_per_node.iter_mut()) {
		let core = core_mut(&mut *node);
		std::mem::swap(&mut core.dep_tracker, &mut batch.tracker);
		batch.wake_inbox = None;
		for (entry_id, run) in batch.running.drain(..) {
			let Some(entry) = core.entries.get_mut(entry_id) else {
				discard_stream_run(entry_id, run, &mut core.dep_tracker, &mut core.to_release);
				continue;
			};
			if entry.stream.any_waiting_satisfied(run.dirty_state) {
				entry.active_run = Some(run);
			} else {
				if entry.stream.should_notify_dirty() {
					stream_on_stale_abort(&mut entry.stream, |stream_id| {
						core.pending_finishes.push(stream_id);
					});
				}
				discard_stream_run(entry_id, run, &mut core.dep_tracker, &mut core.to_release);
				if entry.stream.target_tick().is_some() {
					queue_evaluate(entry_id, entry, &mut core.to_evaluate);
				}
			}
		}

		for mut begun in begun_list.drain(..) {
			let Some(entry) = core.entries.get_mut(begun.entry_id) else {
				core.to_release.push(begun.deps);
				continue;
			};
			if Q::is_ready(&begun.query) {
				let (input, ready_dirty) = Q::take_output(&mut begun.query, begun.target_tick);
				if entry.stream.any_waiting_satisfied(ready_dirty) {
					Q::track_held(&begun.deps, &begun.entry_id, false, &mut core.dep_tracker);
					let context = StreamContext::new(begun.entry_id, begun.run_id, core.output_inbox.clone());
					core.pending_spawns.push(StreamPendingSpawn {
						entry_id: begun.entry_id,
						params: entry.out_params.clone(),
						run_id: begun.run_id,
						input,
						context: context.clone(),
					});
					entry.active_run = Some(StreamActiveRun {
						run_id: begun.run_id,
						target_tick: begun.target_tick,
						dirty_state: ready_dirty,
						deps: begun.deps,
						phase: StreamRunPhase::Running {
							query: begun.query,
							context,
							task: None,
							delivered_in_flight: false,
						},
					});
				} else {
					core.to_release.push(begun.deps);
					if entry.stream.target_tick().is_some() {
						queue_evaluate(begun.entry_id, entry, &mut core.to_evaluate);
					}
				}
			} else {
				Q::track_held(&begun.deps, &begun.entry_id, false, &mut core.dep_tracker);
				Q::track_waiting(&begun.query, &begun.entry_id, &mut core.dep_tracker);
				entry.active_run = Some(StreamActiveRun {
					run_id: begun.run_id,
					target_tick: begun.target_tick,
					dirty_state: DirtyState::UpToDate,
					deps: begun.deps,
					phase: StreamRunPhase::Waiting { query: begun.query },
				});
			}
		}
	}
}

pub(crate) struct StreamSpawnScratch<DT: DataType, Q: NodeQuery, Func> {
	drained: Vec<(Entity, Func, Vec<StreamPendingSpawn<DT, Q>>)>,
	pending_pool: Vec<Vec<StreamPendingSpawn<DT, Q>>>,
	results: Vec<(Entity, Func, Vec<(EntryId, u64, Task<()>)>)>,
	spawned_pool: Vec<Vec<(EntryId, u64, Task<()>)>>,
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
		BatchParam<'_, '_, Func::SysParam>,
	)>,
	scratch: &mut StreamSpawnScratch<DT, Q, Func>,
	mut core_mut: impl FnMut(&mut C) -> &mut StreamCore<DT, Q, Map, Func>,
) where
	C: Component<Mutability = Mutable>,
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Marker: 'static,
	Func: NodeFunction<DT::Params, StreamSender<DT>, Marker, Query = Q>,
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
			let core = core_mut(&mut *node);
			core.func = Some(func);
			for (entry_id, run_id, task) in spawned.drain(..) {
				if let Some(entry) = core.entries.get_mut(entry_id)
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
	finishes: Vec<streaming_api::StreamId>,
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
	mut emit: impl FnMut(Entity, StreamPassOp<DT::Data>),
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
		for stream_id in finishes.drain(..) {
			emit(node_entity, StreamPassOp::Finish(stream_id));
		}
		messages.clear();
		{
			let mut inbox = core.output_inbox.lock().unwrap();
			std::mem::swap(&mut *inbox, messages);
		}
		for msg in messages.drain(..) {
			match msg {
				StreamOutputMsg::Part { entry_id, run_id, data } => {
					let Some(entry) = core.entries.get_mut(entry_id) else { continue };
					let Some(run) = &mut entry.active_run else { continue };
					if run.run_id != run_id { continue; }
					let StreamRunPhase::Running { delivered_in_flight, .. } = &mut run.phase else { continue };
					if stream_push_part(&mut entry.stream, data, run.dirty_state, |op| {
						emit(node_entity, op);
					}) {
						*delivered_in_flight = true;
					}
				}
				StreamOutputMsg::Finished { entry_id, run_id } => {
					let Some(entry) = core.entries.get_mut(entry_id) else { continue };
					let Some(run) = entry.active_run.take() else { continue };
					if run.run_id != run_id || !matches!(run.phase, StreamRunPhase::Running { .. }) {
						entry.active_run = Some(run);
						continue;
					}
					let StreamRunPhase::Running { query, delivered_in_flight, .. } = &run.phase else { unreachable!() };
					Q::untrack_waiting(query, &entry_id, &mut core.dep_tracker);
					let delivered = stream_on_finish(&mut entry.stream, run.dirty_state, |op| {
						emit(node_entity, op);
					}) || *delivered_in_flight;
					if delivered {
						Q::promote_held(&run.deps, &entry_id, &mut core.dep_tracker);
						if let Some(old_deps) = entry.delivered_deps.replace(run.deps) {
							discard_stream_delivered::<DT, Q>(entry_id, old_deps, &mut core.dep_tracker, &mut core.to_release);
						}
					} else {
						Q::untrack_held(&run.deps, &entry_id, false, &mut core.dep_tracker);
						core.to_release.push(run.deps);
					}
					if entry.active_run.is_none() && entry.stream.target_tick().is_some() {
						queue_evaluate(entry_id, entry, &mut core.to_evaluate);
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
	fn cost(&self, _fulfiller_params: &mut streaming_api::DynFulfillerParams<DT>, requests: &[CostArgs<'_, DT>]) -> SmallVec<[Option<f32>; 4]> {
		requests.iter().map(|request| self.core.cost.eval(request)).collect()
	}

	fn request(&mut self, _fulfiller_params: &mut streaming_api::DynFulfillerParams<DT>, requests: &mut [Option<streaming_api::StreamRequestArgs<DT>>]) {
		for req in requests {
			let Some(streaming_api::StreamRequestArgs { stream_id, param_id, params, allowed_tick }) = req.take() else { continue };
			self.core.events.push(StreamEvent::Request(stream_id, param_id, params, allowed_tick));
		}
	}

	fn cancel(&mut self, _fulfiller_params: &mut streaming_api::DynFulfillerParams<DT>, cancels: &[streaming_api::CancelArgs]) {
		for cancel in cancels {
			self.core.events.push(StreamEvent::Cancel(cancel.param_id, cancel.latest, cancel.oldest));
		}
	}
}

fn propagate_dirty<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<&mut StreamAsyncNode<DT, Q, Map, Func, Marker>>,
		DynSystemParams<NodeQueryParams<Q>>,
		streaming_api::DataDirtier<'static, 'static, DT>,
	)>,
	mut scratch: Local<StreamPropagateScratch<Q>>,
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
		|dirtier, entries| {
			let dirtied: SmallVec<[streaming_api::DirtyDataArgs<'_, DT>; 8]> = entries.iter()
				.map(|&(param_id, tick)| streaming_api::DirtyDataArgs { param_id, last_clean_tick: tick, diff: None })
				.collect();
			dirtier.mark_dirty(&dirtied);
		},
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
		BatchParam<'_, '_, Func::SysParam>,
	)>,
	mut scratch: Local<StreamSpawnScratch<DT, Q, Func>>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Marker: 'static,
	Func: NodeFunction<DT::Params, StreamSender<DT>, Marker, Query = Q>,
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
		stream_poll_outputs(&mut nodes, poll, |node| &mut node.core, |_, op| ops.push(op));
	}
	if ops.is_empty() { return; }

	let mut pushes: SmallVec<[Option<streaming_api::StoragePushArgs<DT>>; 8]> = SmallVec::new();
	let mut finishes: SmallVec<[streaming_api::StreamId; 8]> = SmallVec::new();
	for op in ops.drain(..) {
		match op {
			StreamPassOp::Push(stream_id, dirty_state, data) => pushes.push(Some(streaming_api::StoragePushArgs { stream_id, dirty_state, data })),
			StreamPassOp::Finish(stream_id) => finishes.push(stream_id),
		}
	}
	let mut passer = params.p1();
	if !pushes.is_empty() {
		passer.push(&mut pushes);
	}
	if !finishes.is_empty() {
		passer.finish(&finishes);
	}
}

/// [`ComputeTarget`] for `bile_data::streaming` async compute nodes.
pub struct StreamTarget<DT: DataType>(PhantomData<fn() -> DT>);

impl<DT: DataType> ComputeTarget for StreamTarget<DT> {
	type Data = DT;
	type Sender = StreamSender<DT>;

	fn install<Q, Map, Func, Marker>(
		app: &mut App,
		map: Map,
		cost: CostFn<DT>,
		func: Func,
	) where
		Q: NodeQuery,
		Map: QueryMapper<DT::Params, Q>,
		Marker: 'static,
		Func: NodeFunction<DT::Params, StreamSender<DT>, Marker, Query = Q>,
	{
		let core = StreamCore::<DT, Q, Map, Func>::new(app, map, cost, func);
		let _ = Func::SysParam::init_state(app.world_mut());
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
