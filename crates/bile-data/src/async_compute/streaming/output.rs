use std::{collections::BTreeSet, future::Future, marker::PhantomData, sync::{Arc, Mutex}};

use bevy::{
	ecs::system::SystemParamItem,
	prelude::*,
	tasks::{AsyncComputeTaskPool, Task},
};
use bevy_trait_query::RegisterExt;

use crate::{
	DataType, DirtyState, Request,
	btree_drain,
	cancel_range::in_cancel_range,
	streaming::api as streaming_api,
};
use super::super::{
	node::{AsyncComputeImpl, AsyncComputeNode, add_node_systems},
	output_backend::OutputBackend,
	query::NodeQuery,
};

/// Handle passed to [`AsyncComputeStream`] and [`AsyncComputeGather`](super::AsyncComputeGather)
/// tasks to emit parts incrementally.
pub struct StreamSender<DT: DataType> {
	parts: Arc<Mutex<Vec<DT::Data>>>,
}

impl<DT: DataType> Clone for StreamSender<DT> {
	fn clone(&self) -> Self {
		Self { parts: self.parts.clone() }
	}
}

impl<DT: DataType> StreamSender<DT> {
	pub(crate) fn new() -> Self {
		Self { parts: Arc::new(Mutex::new(Vec::new())) }
	}

	/// Queues one streamed part to be delivered on the next `BileDataSchedule::PassData` run.
	pub fn push(&self, data: DT::Data) {
		self.parts.lock().unwrap().push(data);
	}

	fn drain(&self) -> Vec<DT::Data> {
		let mut parts = self.parts.lock().unwrap();
		std::mem::take(&mut *parts)
	}
}

/// An async compute node fulfilling a `bile_data::streaming` [`DataType`].
pub trait AsyncComputeStream: Send + Sync + 'static {
	type Output: DataType;
	type Query: NodeQuery;

	fn cost(&self, request: &Request<Self::Output>) -> Option<f32> {
		let _ = request;
		Some(1.0)
	}

	fn query_params(&self, params: &<Self::Output as DataType>::Params) -> <Self::Query as NodeQuery>::BeforeParams;

	fn compute(
		&self,
		params: &<Self::Output as DataType>::Params,
		input: <Self::Query as NodeQuery>::Input,
		sender: StreamSender<Self::Output>,
	) -> impl Future<Output = ()> + Send + 'static;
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
	context: &StreamSender<DT>,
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
	context: StreamSender<DT>,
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
	type TaskContext = StreamSender<DT>;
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
		StreamSender::new()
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

impl<N: AsyncComputeStream> AsyncComputeImpl<StreamOutput<N::Output>> for N {
	type Query = N::Query;

	fn cost(&self, request: &Request<N::Output>) -> Option<f32> {
		AsyncComputeStream::cost(self, request)
	}

	fn query_params(&self, params: &<N::Output as DataType>::Params) -> <Self::Query as NodeQuery>::BeforeParams {
		AsyncComputeStream::query_params(self, params)
	}

	fn spawn(
		&self,
		params: &<N::Output as DataType>::Params,
		input: <Self::Query as NodeQuery>::Input,
		sender: StreamSender<N::Output>,
	) -> Task<()> {
		AsyncComputeTaskPool::get().spawn(AsyncComputeStream::compute(self, params, input, sender))
	}
}

impl<N: AsyncComputeStream> streaming_api::FulfillerAPI<N::Output> for AsyncComputeNode<N, StreamOutput<N::Output>> {
	fn cost(&self, _fulfiller_params: &mut streaming_api::DynFulfillerParams<N::Output>, request: &Request<N::Output>) -> Option<f32> {
		AsyncComputeImpl::cost(self.inner(), request)
	}

	fn request(&mut self, _fulfiller_params: &mut streaming_api::DynFulfillerParams<N::Output>, stream_id: streaming_api::StreamId, request: Request<N::Output>) {
		self.push_request(stream_id, request);
	}

	fn cancel(&mut self, _fulfiller_params: &mut streaming_api::DynFulfillerParams<N::Output>, params: &<N::Output as DataType>::Params, latest: DirtyState, oldest: Option<u64>) {
		self.push_cancel(params.clone(), latest, oldest);
	}
}

pub trait BileAddAsyncComputeStream {
	fn add_async_compute_stream<N: AsyncComputeStream>(&mut self, node: N) -> &mut Self;
}

impl BileAddAsyncComputeStream for App {
	fn add_async_compute_stream<N: AsyncComputeStream>(&mut self, node: N) -> &mut Self {
		add_node_systems::<N, StreamOutput<N::Output>>(self, node, |app| {
			app.register_component_as::<dyn streaming_api::FulfillerAPI<N::Output>, AsyncComputeNode<N, StreamOutput<N::Output>>>();
		});
		self
	}
}
