use std::marker::PhantomData;

use bevy::{ecs::system::SystemParam, prelude::*};

use super::{
	super::{
		builder::{AsyncComputeBuilder, ComputeTarget, register_node_once},
		main_thread::BatchParam,
		param::NodeFunction,
		query::{NodeQuery, QueryMapper},
	},
	output::{
		StreamCore,
		StreamEvent,
		StreamPollScratch,
		StreamPropagateScratch,
		StreamSender,
		StreamSpawnScratch,
		StreamUpdateScratch,
		stream_poll_node,
		stream_propagate_dirty,
		stream_spawn_ready_tasks,
		stream_update_requests,
	},
};
use crate::{
	BileWork,
	DataType,
	DirtyNotifier,
	PropagateDirtySchedule,
	RequestSchedule,
	async_compute::{Propagate, SlotActivity},
	streaming::{
		fulfiller_api as streaming_api,
		gather::{self, BileRegisterGather},
	},
};

#[derive(Component)]
pub struct GatherAsyncNode<DT: DataType, Q: NodeQuery, Map, Func, Marker> {
	core: StreamCore<DT, Q, Map, Func>,
	_marker: PhantomData<fn() -> Marker>,
}

fn cancel<DT, Q, Map, Func, Marker>(mut nodes: Query<&mut GatherAsyncNode<DT, Q, Map, Func, Marker>>, shared: Res<gather::GatherCancels<DT>>)
where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	for mut node in &mut nodes {
		for &cancel in shared.iter() {
			node.core.events.push(StreamEvent::Cancel(cancel.param_id, cancel.range));
		}
	}
}

fn handle<DT, Q, Map, Func, Marker>(mut nodes: Query<&mut GatherAsyncNode<DT, Q, Map, Func, Marker>>, shared: Res<gather::GatherRequests<DT>>)
where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	for mut node in &mut nodes {
		for request in shared.iter() {
			node.core.events.push(StreamEvent::Request(request.stream_id, request.param_id, request.params.clone(), request.allowed_tick));
		}
	}
}

fn propagate_dirty<DT, Q, Map, Func, Marker>(
	mut work: DirtyNotifier,
	mut params: ParamSet<(
		Query<(Entity, &mut GatherAsyncNode<DT, Q, Map, Func, Marker>)>,
		Q::DirtyAccess,
		Query<'static, 'static, &'static mut gather::ProducerDirties<DT>>,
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
			work.notify();
			for &(entity, param_id) in entries {
				dirtier.get_mut(entity).unwrap().push(streaming_api::DirtyDataArgs { param_id, diff: None });
			}
		},
	);
}

fn update_requests<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(Query<&mut GatherAsyncNode<DT, Q, Map, Func, Marker>>, Q::Access)>, mut scratch: Local<StreamUpdateScratch<DT, Q>>,
	bile_work: Res<BileWork>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	stream_update_requests(&mut params, &mut scratch, &bile_work, |node| &node.core, |node| &mut node.core);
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

fn pass_outputs<DT, Q, Map, Func, Marker>(
	mut nodes: Query<(&mut GatherAsyncNode<DT, Q, Map, Func, Marker>, &mut gather::ProducerPushes<DT>, &mut gather::ProducerFinishes<DT>)>,
	mut scratch: Local<StreamPollScratch<DT>>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	for (mut node, mut output, mut finished) in &mut nodes {
		stream_poll_node(&mut node.core, &mut scratch, &mut *output, &mut *finished);
	}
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
			gather::ProducerPushes::<DT>::default(),
			gather::ProducerFinishes::<DT>::default(),
			gather::ProducerDirties::<DT>::default(),
			GatherAsyncNode::<DT, Q, Map, Func, Marker> {
				core,
				_marker: PhantomData,
			},
		));
		register_node_once::<GatherAsyncNode<DT, Q, Map, Func, Marker>>(app, |app| {
			app.register_gather::<DT>();
			app.add_systems(
				crate::CancelSchedule,
				cancel::<DT, Q, Map, Func, Marker>
					.after(gather::cancel::<DT>)
					.run_if(|shared: Res<gather::GatherCancels<DT>>| !shared.is_empty()),
			);
			app.add_systems(
				RequestSchedule,
				(
					handle::<DT, Q, Map, Func, Marker>
						.after(gather::distribute::<DT>)
						.run_if(|shared: Res<gather::GatherRequests<DT>>| !shared.is_empty()),
					update_requests::<DT, Q, Map, Func, Marker>
						.after(handle::<DT, Q, Map, Func, Marker>)
						.run_if(|nodes: Query<&GatherAsyncNode<DT, Q, Map, Func, Marker>>, slots: Query<&SlotActivity>| {
							nodes.iter().any(|node| node.core.needs_update() || SlotActivity::any_completed(&node.core.slots, &slots))
						}),
				),
			);
			app.add_systems(
				PropagateDirtySchedule,
				propagate_dirty::<DT, Q, Map, Func, Marker>.in_set(Propagate).run_if(
					|nodes: Query<&GatherAsyncNode<DT, Q, Map, Func, Marker>>, slots: Query<&SlotActivity>| {
						nodes.iter().any(|node| SlotActivity::any_dirty(&node.core.slots, &slots))
					},
				),
			);
			app.add_systems(
				PostUpdate,
				spawn_ready_tasks::<DT, Q, Map, Func, Marker>.run_if(|nodes: Query<&GatherAsyncNode<DT, Q, Map, Func, Marker>>| {
					nodes.iter().any(|node| node.core.has_pending_spawns())
				}),
			);
			app.add_systems(
				crate::PassDataSchedule,
				pass_outputs::<DT, Q, Map, Func, Marker>
					.before(gather::collect::<DT>)
					.run_if(|nodes: Query<&GatherAsyncNode<DT, Q, Map, Func, Marker>>| nodes.iter().any(|node| node.core.has_output())),
			);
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
