use std::{
	collections::BTreeSet,
	marker::PhantomData,
	sync::{Arc, Mutex, atomic::{AtomicBool, AtomicUsize, Ordering}},
};

use bevy::{ecs::system::SystemParamItem, prelude::*};
use bevy_trait_query::RegisterExt;

use crate::{
	DataType, DirtyState, Request,
	btree_drain,
	cancel_range::in_cancel_range,
	streaming::api as streaming_api,
};
use super::super::{
	builder::AsyncComputeBuilder,
	node::{AsyncComputeImpl, AsyncComputeNode},
	output_backend::OutputBackend,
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

pub(crate) fn stream_on_request(entry: &mut StreamEntryState, stream_id: streaming_api::StreamId, allowed_tick: DirtyState) {
	entry.streams.push(ActiveStream { stream_id, allowed_tick, passed: false });
}

pub(crate) fn stream_on_cancel(entry: &mut StreamEntryState, latest: DirtyState, oldest: Option<u64>) {
	entry.streams.retain(|s| !in_cancel_range(s.allowed_tick, latest, oldest));
	btree_drain::set_drain_range(&mut entry.held, crate::cancel_range::cancel_range(latest, oldest));
}

pub(crate) fn stream_target_tick(entry: &StreamEntryState) -> Option<DirtyState> {
	entry.streams.iter().map(|s| s.allowed_tick).max()
}

pub(crate) fn stream_any_waiting_satisfied(entry: &StreamEntryState, dirty_state: DirtyState) -> bool {
	entry.streams.iter().any(|s| dirty_state.satisfies(s.allowed_tick))
}

pub(crate) fn stream_is_active(entry: &StreamEntryState) -> bool {
	!entry.streams.is_empty() || !entry.held.is_empty()
}

pub(crate) fn stream_should_notify_dirty(entry: &StreamEntryState) -> bool {
	!entry.held.is_empty() || entry.streams.iter().any(|s| s.passed)
}

pub(crate) enum StreamPassOp<D> {
	Push(streaming_api::StreamId, DirtyState, D),
	Finish(streaming_api::StreamId),
}

pub(crate) fn stream_pump_parts<DT: DataType>(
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

pub(crate) fn stream_on_finish<DT: DataType>(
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

pub(crate) fn stream_on_stale_abort(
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

pub struct StreamOutput<DT: DataType>(PhantomData<fn() -> DT>);

impl<DT: DataType> OutputBackend for StreamOutput<DT> {
	type Data = DT;
	type RequestMeta = streaming_api::StreamId;
	type EntryState = StreamEntryState;
	type TaskContext = StreamContext<DT>;
	type TaskSender = StreamSender<DT>;
	type TaskOutput = ();
	type PasserParam = streaming_api::DataPasser<'static, 'static, DT>;
	type DirtierParam = streaming_api::DataDirtier<'static, 'static, DT>;

	fn on_request(entry: &mut Self::EntryState, stream_id: streaming_api::StreamId, allowed_tick: DirtyState) {
		stream_on_request(entry, stream_id, allowed_tick);
	}
	fn on_cancel(entry: &mut Self::EntryState, latest: DirtyState, oldest: Option<u64>) {
		stream_on_cancel(entry, latest, oldest);
	}
	fn target_tick(entry: &Self::EntryState) -> Option<DirtyState> {
		stream_target_tick(entry)
	}
	fn any_waiting_satisfied(entry: &Self::EntryState, dirty_state: DirtyState) -> bool {
		stream_any_waiting_satisfied(entry, dirty_state)
	}
	fn is_active(entry: &Self::EntryState) -> bool {
		stream_is_active(entry)
	}
	fn should_notify_dirty(entry: &Self::EntryState) -> bool {
		stream_should_notify_dirty(entry)
	}
	fn new_context() -> Self::TaskContext {
		StreamContext::new()
	}
	fn make_sender(context: &Self::TaskContext) -> Self::TaskSender {
		context.make_sender()
	}
	fn cancel_context(context: &Self::TaskContext) {
		context.cancel();
	}
	fn can_finish(context: &Self::TaskContext, task_done: bool) -> bool {
		context.can_finish(task_done)
	}
	fn take_task_output(_context: &Self::TaskContext) {}
	fn register_fulfiller<N: AsyncComputeImpl<Self>>(app: &mut App) {
		app.register_component_as::<dyn streaming_api::FulfillerAPI<DT>, AsyncComputeNode<N, Self>>();
	}

	fn pump_running<'w, 's>(
		passer: &mut SystemParamItem<'w, 's, Self::PasserParam>,
		_node_entity: Entity,
		_params: &DT::Params,
		entry: &mut Self::EntryState,
		context: &Self::TaskContext,
		run_dirty: DirtyState,
	) -> bool {
		stream_pump_parts(entry, context, run_dirty, |op| match op {
			StreamPassOp::Push(stream_id, dirty, data) => passer.push(stream_id, dirty, data),
			StreamPassOp::Finish(stream_id) => passer.finish(stream_id),
		})
	}

	fn on_finish<'w, 's>(
		passer: &mut SystemParamItem<'w, 's, Self::PasserParam>,
		_node_entity: Entity,
		_params: &DT::Params,
		entry: &mut Self::EntryState,
		context: Self::TaskContext,
		(): (),
		run_dirty: DirtyState,
	) -> bool {
		stream_on_finish(entry, context, run_dirty, |op| match op {
			StreamPassOp::Push(stream_id, dirty, data) => passer.push(stream_id, dirty, data),
			StreamPassOp::Finish(stream_id) => passer.finish(stream_id),
		})
	}

	fn on_stale_abort<'w, 's>(
		passer: &mut SystemParamItem<'w, 's, Self::PasserParam>,
		_node_entity: Entity,
		_params: &DT::Params,
		entry: &mut Self::EntryState,
	) {
		stream_on_stale_abort(entry, |stream_id| passer.finish(stream_id));
	}

	fn mark_dirty<'w, 's>(
		dirtier: &mut SystemParamItem<'w, 's, Self::DirtierParam>,
		params: &DT::Params,
		tick: u64,
	) {
		dirtier.mark_dirty(params, tick, None);
	}
}

impl<DT: DataType, N: AsyncComputeImpl<StreamOutput<DT>>> streaming_api::FulfillerAPI<DT>
	for AsyncComputeNode<N, StreamOutput<DT>>
{
	fn cost(&self, _fulfiller_params: &mut streaming_api::DynFulfillerParams<DT>, request: &Request<DT>) -> Option<f32> {
		AsyncComputeImpl::cost(self.inner(), request)
	}

	fn request(&mut self, _fulfiller_params: &mut streaming_api::DynFulfillerParams<DT>, stream_id: streaming_api::StreamId, request: Request<DT>) {
		self.push_request(stream_id, request);
	}

	fn cancel(&mut self, _fulfiller_params: &mut streaming_api::DynFulfillerParams<DT>, params: &DT::Params, latest: DirtyState, oldest: Option<u64>) {
		self.push_cancel(params.clone(), latest, oldest);
	}
}

pub trait BileAddAsyncComputeStream {
	fn compute_stream<DT: DataType>(&mut self) -> AsyncComputeBuilder<'_, StreamOutput<DT>>;
}

impl BileAddAsyncComputeStream for App {
	fn compute_stream<DT: DataType>(&mut self) -> AsyncComputeBuilder<'_, StreamOutput<DT>> {
		AsyncComputeBuilder::new(self)
	}
}
