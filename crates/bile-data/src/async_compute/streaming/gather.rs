use std::{future::Future, marker::PhantomData};

use bevy::{
	ecs::system::SystemParamItem,
	prelude::*,
	tasks::{AsyncComputeTaskPool, Task},
};

use crate::{
	DataType, DirtyState, Request,
	streaming::{api as streaming_api, gather::{self, BileRegisterGather}},
};
use super::super::{
	node::{AsyncComputeImpl, AsyncComputeNode, add_node_systems},
	output_backend::OutputBackend,
	query::NodeQuery,
};
use super::output::{
	StreamEntryState, StreamPassOp, StreamSender,
	stream_any_waiting_satisfied, stream_is_active, stream_on_cancel, stream_on_finish,
	stream_on_request, stream_on_stale_abort, stream_pump_parts, stream_should_notify_dirty,
	stream_target_tick,
};

/// An async compute node acting as a `bile_data::streaming::gather` producer.
pub trait AsyncComputeGather: Send + Sync + 'static {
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

pub struct GatherOutput<DT: DataType>(PhantomData<fn() -> DT>);

impl<DT: DataType> OutputBackend for GatherOutput<DT> {
	type Data = DT;
	type RequestMeta = streaming_api::StreamId;
	type EntryState = StreamEntryState;
	type TaskContext = StreamSender<DT>;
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
		StreamSender::new()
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

impl<N: AsyncComputeGather> AsyncComputeImpl<GatherOutput<N::Output>> for N {
	type Query = N::Query;

	fn cost(&self, request: &Request<N::Output>) -> Option<f32> {
		AsyncComputeGather::cost(self, request)
	}

	fn query_params(&self, params: &<N::Output as DataType>::Params) -> <Self::Query as NodeQuery>::BeforeParams {
		AsyncComputeGather::query_params(self, params)
	}

	fn spawn(
		&self,
		params: &<N::Output as DataType>::Params,
		input: <Self::Query as NodeQuery>::Input,
		sender: StreamSender<N::Output>,
	) -> Task<()> {
		AsyncComputeTaskPool::get().spawn(AsyncComputeGather::compute(self, params, input, sender))
	}
}

impl<N: AsyncComputeGather> gather::ProducingNodeAPI<N::Output> for AsyncComputeNode<N, GatherOutput<N::Output>> {
	fn cost(&self, request: &Request<N::Output>) -> Option<f32> {
		AsyncComputeImpl::cost(self.inner(), request)
	}

	fn request(&mut self, stream_id: streaming_api::StreamId, request: Request<N::Output>) {
		self.push_request(stream_id, request);
	}

	fn cancel(&mut self, params: &<N::Output as DataType>::Params, latest: DirtyState, oldest: Option<u64>) {
		self.push_cancel(params.clone(), latest, oldest);
	}
}

pub trait BileAddAsyncComputeGather {
	fn add_async_compute_gather<N: AsyncComputeGather>(&mut self, node: N) -> &mut Self;
}

impl BileAddAsyncComputeGather for App {
	fn add_async_compute_gather<N: AsyncComputeGather>(&mut self, node: N) -> &mut Self {
		add_node_systems::<N, GatherOutput<N::Output>>(self, node, |app| {
			app.register_producer_gather::<N::Output, AsyncComputeNode<N, GatherOutput<N::Output>>>();
		});
		self
	}
}
