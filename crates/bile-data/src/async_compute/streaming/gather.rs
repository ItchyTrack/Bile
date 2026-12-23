use std::marker::PhantomData;

use bevy::{ecs::system::SystemParam, prelude::*};
use smallvec::SmallVec;

use crate::{
	BileDataSchedule, BileDataSystemSet, DataType, dyn_system_params::DynSystemParams,
	streaming::{api as streaming_api, gather::{self, BileRegisterGather}},
};
use super::super::{
	builder::{AsyncComputeBuilder, ComputeTarget, register_node_once},
	main_thread::BatchParam,
	param::NodeFunction,
	query::{NodeQuery, QueryMapper},
	query_source::NodeQueryParams,
};
use super::output::{
	StreamCore, StreamEvent, StreamPollScratch, StreamPropagateScratch, StreamSender,
	StreamSpawnScratch, StreamUpdateScratch, stream_poll_node, stream_propagate_dirty,
	stream_spawn_ready_tasks, stream_update_requests,
};

#[derive(Component)]
pub struct GatherAsyncNode<DT: DataType, Q: NodeQuery, Map, Func, Marker> {
	core: StreamCore<DT, Q, Map, Func>,
	_marker: PhantomData<fn() -> Marker>,
}

impl<DT, Q, Map, Func, Marker> gather::ProducingNodeAPI<DT>
	for GatherAsyncNode<DT, Q, Map, Func, Marker>
where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	fn request(&mut self, requests: &[streaming_api::RequestArgs<DT>]) {
		for req in requests {
			self.core.events.push(StreamEvent::Request(req.stream_id, req.param_id, req.params.clone(), req.allowed_tick));
		}
	}

	fn cancel(&mut self, cancels: &[streaming_api::CancelArgs]) {
		for cancel in cancels {
			self.core.events.push(StreamEvent::Cancel(cancel.param_id, cancel.latest, cancel.oldest));
		}
	}
}

fn propagate_dirty<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<&mut GatherAsyncNode<DT, Q, Map, Func, Marker>>,
		DynSystemParams<NodeQueryParams<Q>>,
		gather::DataDirtier<'static, 'static, DT>,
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
		Query<&mut GatherAsyncNode<DT, Q, Map, Func, Marker>>,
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
		Query<(Entity, &mut GatherAsyncNode<DT, Q, Map, Func, Marker>)>,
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

struct GatherPassScratch<DT: DataType> {
	poll: StreamPollScratch<DT>,
	pushes: Vec<streaming_api::StoragePushArgs<DT>>,
	push_batch: Vec<streaming_api::StoragePushArgs<DT>>,
	finishes: Vec<streaming_api::StreamId>,
	push_batches: Vec<(Entity, std::ops::Range<usize>)>,
	finish_batches: Vec<(Entity, std::ops::Range<usize>)>,
}

impl<DT: DataType> Default for GatherPassScratch<DT> {
	fn default() -> Self {
		Self {
			poll: StreamPollScratch::default(),
			pushes: Vec::new(),
			push_batch: Vec::new(),
			finishes: Vec::new(),
			push_batches: Vec::new(),
			finish_batches: Vec::new(),
		}
	}
}

fn pass_outputs<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<(Entity, &mut GatherAsyncNode<DT, Q, Map, Func, Marker>)>,
		gather::DataPasser<'static, 'static, DT>,
	)>,
	mut scratch: Local<GatherPassScratch<DT>>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	let GatherPassScratch { poll, pushes, push_batch, finishes, push_batches, finish_batches } = &mut *scratch;
	pushes.clear();
	finishes.clear();
	push_batches.clear();
	finish_batches.clear();
	{
		let mut nodes = params.p0();
		for (node_entity, mut node) in &mut nodes {
			let push_start = pushes.len();
			let finish_start = finishes.len();
			stream_poll_node(&mut node.core, poll, pushes, finishes);
			if pushes.len() > push_start {
				push_batches.push((node_entity, push_start..pushes.len()));
			}
			if finishes.len() > finish_start {
				finish_batches.push((node_entity, finish_start..finishes.len()));
			}
		}
	}
	if push_batches.is_empty() && finish_batches.is_empty() { return; }

	let mut passer = params.p1();
	for (source_entity, range) in push_batches.drain(..).rev() {
		push_batch.extend(pushes.drain(range));
		passer.push(source_entity, push_batch);
		push_batch.clear();
	}
	for (source_entity, range) in finish_batches.drain(..) {
		passer.finish(source_entity, &finishes[range]);
	}
	pushes.clear();
	finishes.clear();
}

/// [`ComputeTarget`] for `bile_data::streaming::gather` async compute producers.
pub struct GatherTarget<DT: DataType>(PhantomData<fn() -> DT>);

impl<DT: DataType> ComputeTarget for GatherTarget<DT> {
	type Data = DT;
	type Sender = StreamSender<DT>;

	fn install<Q, Map, Func, Marker>(
		app: &mut App,
		map: Map,
		func: Func,
	) where
		Q: NodeQuery,
		Map: QueryMapper<DT::Params, Q>,
		Marker: 'static,
		Func: NodeFunction<DT::Params, StreamSender<DT>, Marker, Query = Q>,
	{
		let core = StreamCore::<DT, Q, Map, Func>::new(app, map, func);
		let _ = Func::SysParam::init_state(app.world_mut());
		app.world_mut().spawn((
			Name::new(std::any::type_name::<DT>()),
			GatherAsyncNode::<DT, Q, Map, Func, Marker> {
				core,
				_marker: PhantomData,
			},
		));
		register_node_once::<GatherAsyncNode<DT, Q, Map, Func, Marker>>(app, |app| {
			app.register_producer_gather::<DT, GatherAsyncNode<DT, Q, Map, Func, Marker>>();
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

pub trait BileAddAsyncComputeGather {
	fn compute_gather<DT: DataType>(&mut self) -> AsyncComputeBuilder<'_, GatherTarget<DT>>;
}

impl BileAddAsyncComputeGather for App {
	fn compute_gather<DT: DataType>(&mut self) -> AsyncComputeBuilder<'_, GatherTarget<DT>> {
		AsyncComputeBuilder::new(self)
	}
}
