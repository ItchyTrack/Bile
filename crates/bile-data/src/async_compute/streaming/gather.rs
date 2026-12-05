use std::marker::PhantomData;

use bevy::{ecs::system::SystemParamItem, prelude::*};

use crate::{
	DataType, DirtyState, Request,
	streaming::{api as streaming_api, gather::{self, BileRegisterGather}},
};
use super::super::{
	builder::AsyncComputeBuilder,
	node::{AsyncComputeImpl, AsyncComputeNode},
	output_backend::OutputBackend,
};
use super::output::{
	StreamContext, StreamEntryState, StreamPassOp, StreamSender,
	stream_any_waiting_satisfied, stream_is_active, stream_on_cancel, stream_on_finish,
	stream_on_request, stream_on_stale_abort, stream_pump_parts, stream_should_notify_dirty,
	stream_target_tick,
};

pub struct GatherOutput<DT: DataType>(PhantomData<fn() -> DT>);

impl<DT: DataType> OutputBackend for GatherOutput<DT> {
	type Data = DT;
	type RequestMeta = streaming_api::StreamId;
	type EntryState = StreamEntryState;
	type TaskContext = StreamContext<DT>;
	type TaskSender = StreamSender<DT>;
	type TaskOutput = ();
	type PasserParam = gather::DataPasser<'static, 'static, DT>;
	type DirtierParam = gather::DataDirtier<'static, 'static, DT>;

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
		app.register_producer_gather::<DT, AsyncComputeNode<N, Self>>();
	}

	fn pump_running<'w, 's>(
		passer: &mut SystemParamItem<'w, 's, Self::PasserParam>,
		node_entity: Entity,
		params: &DT::Params,
		entry: &mut Self::EntryState,
		context: &Self::TaskContext,
		run_dirty: DirtyState,
	) -> bool {
		stream_pump_parts(entry, context, run_dirty, |op| match op {
			StreamPassOp::Push(stream_id, dirty, data) => passer.push(node_entity, stream_id, params, dirty, data),
			StreamPassOp::Finish(stream_id) => passer.finish(node_entity, stream_id, params),
		})
	}

	fn on_finish<'w, 's>(
		passer: &mut SystemParamItem<'w, 's, Self::PasserParam>,
		node_entity: Entity,
		params: &DT::Params,
		entry: &mut Self::EntryState,
		context: Self::TaskContext,
		(): (),
		run_dirty: DirtyState,
	) -> bool {
		stream_on_finish(entry, context, run_dirty, |op| match op {
			StreamPassOp::Push(stream_id, dirty, data) => passer.push(node_entity, stream_id, params, dirty, data),
			StreamPassOp::Finish(stream_id) => passer.finish(node_entity, stream_id, params),
		})
	}

	fn on_stale_abort<'w, 's>(
		passer: &mut SystemParamItem<'w, 's, Self::PasserParam>,
		node_entity: Entity,
		params: &DT::Params,
		entry: &mut Self::EntryState,
	) {
		stream_on_stale_abort(entry, |stream_id| passer.finish(node_entity, stream_id, params));
	}

	fn mark_dirty<'w, 's>(
		dirtier: &mut SystemParamItem<'w, 's, Self::DirtierParam>,
		params: &DT::Params,
		tick: u64,
	) {
		dirtier.mark_dirty(params, tick, None);
	}
}

impl<DT: DataType, N: AsyncComputeImpl<GatherOutput<DT>>> gather::ProducingNodeAPI<DT>
	for AsyncComputeNode<N, GatherOutput<DT>>
{
	fn cost(&self, request: &Request<DT>) -> Option<f32> {
		AsyncComputeImpl::cost(self.inner(), request)
	}

	fn request(&mut self, stream_id: streaming_api::StreamId, request: Request<DT>) {
		self.push_request(stream_id, request);
	}

	fn cancel(&mut self, params: &DT::Params, latest: DirtyState, oldest: Option<u64>) {
		self.push_cancel(params.clone(), latest, oldest);
	}
}

pub trait BileAddAsyncComputeGather {
	fn compute_gather<DT: DataType>(&mut self) -> AsyncComputeBuilder<'_, GatherOutput<DT>>;
}

impl BileAddAsyncComputeGather for App {
	fn compute_gather<DT: DataType>(&mut self) -> AsyncComputeBuilder<'_, GatherOutput<DT>> {
		AsyncComputeBuilder::new(self)
	}
}
