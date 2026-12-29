//! The columns and scheduling shared by all scene sources.
use bevy::{
	ecs::system::{ScheduleSystem, SystemParam},
	prelude::*,
};
use bile_data::{
	BileDataSchedule,
	BileDataSystemSet,
	DirtyState,
	RequestSchedule,
	simple,
	simple::{
		api,
		ownership::{self, OwnershipSet, Take},
		storage::Costs,
	},
	streaming,
	streaming::{
		api as stream,
		gather::{BileRegisterGather, GatherCancels, GatherRequests},
		storage::Costs as StreamCosts,
	},
};

use crate::{SceneChildrenData, SceneNodeData, SceneNodeId, SceneNodesData};

/// A node and its list of children are always provided by the same owner.
#[derive(SystemParam)]
pub struct SceneCosts<'w, 's, C: Component> {
	nodes: Res<'w, Costs<SceneNodeData>>,
	children: Res<'w, StreamCosts<SceneChildrenData>>,
	sources: Query<'w, 's, (&'static C, &'static mut api::FulfillerCosts<SceneNodeData>, &'static mut stream::FulfillerCosts<SceneChildrenData>)>,
}

impl<C: Component> SceneCosts<'_, '_, C> {
	pub fn bid(&mut self, owns: impl Fn(&C, SceneNodeId, DirtyState) -> bool) {
		for (source, mut nodes, mut children) in &mut self.sources {
			nodes.costs.extend(self.nodes.requests.iter().map(|request| owns(source, request.params, request.allowed_tick).then_some(1.0)));
			children.costs.extend(self.children.requests.iter().map(|request| owns(source, request.params, request.allowed_tick).then_some(1.0)));
		}
	}
}

/// Install the columns for all three scene data types and run the source's systems when their inputs are ready.
pub fn register_scene_source<C: Component, Cost, Cancel, Handle, Transfer>(
	app: &mut App, cost: impl IntoScheduleConfigs<ScheduleSystem, Cost>, cancel: impl IntoScheduleConfigs<ScheduleSystem, Cancel>,
	handle: impl IntoScheduleConfigs<ScheduleSystem, Handle>, transfer: impl IntoScheduleConfigs<ScheduleSystem, Transfer>,
) {
	ownership::configure::<SceneNodeData>(app);
	app.register_gather::<SceneNodesData>()
		.register_required_components::<C, streaming::gather::ProducerPushes<SceneNodesData>>()
		.register_required_components::<C, streaming::gather::ProducerFinishes<SceneNodesData>>()
		.register_required_components::<C, streaming::gather::ProducerDirties<SceneNodesData>>()
		.register_required_components::<C, stream::FulfillerCosts<SceneChildrenData>>()
		.register_required_components::<C, stream::FulfillerRequests<SceneChildrenData>>()
		.register_required_components::<C, stream::FulfillerCancels<SceneChildrenData>>()
		.register_required_components::<C, stream::Dirties<SceneChildrenData>>()
		.register_required_components::<C, stream::Pushes<SceneChildrenData>>()
		.register_required_components::<C, stream::Finishes<SceneChildrenData>>()
		.register_required_components::<C, api::FulfillerCosts<SceneNodeData>>()
		.register_required_components::<C, api::FulfillerRequests<SceneNodeData>>()
		.register_required_components::<C, api::FulfillerCancels<SceneNodeData>>()
		.register_required_components::<C, api::Dirties<SceneNodeData>>()
		.register_required_components::<C, api::Passes<SceneNodeData>>()
		.register_required_components::<C, api::Failures<SceneNodeData>>()
		.register_required_components::<C, Take<SceneNodeData>>()
		.add_systems(
			BileDataSchedule,
			transfer
				.after(OwnershipSet::<SceneNodeData>::default())
				.before(BileDataSystemSet::PropagateDirty)
				.run_if(|nodes: Query<&Take<SceneNodeData>, With<C>>| nodes.iter().any(|n| !n.is_empty())),
		)
		.add_systems(
			bile_data::CancelSchedule,
			cancel
				.after(simple::DataSet::<SceneNodeData>::Cancel)
				.after(streaming::DataSet::<SceneChildrenData>::Cancel)
				.after(streaming::gather::cancel::<SceneNodesData>)
				.run_if(has_cancels::<C>),
		)
		.add_systems(
			RequestSchedule,
			(
				cost.in_set(simple::DataSet::<SceneNodeData>::ReturnCosts).in_set(streaming::DataSet::<SceneChildrenData>::ReturnCosts).run_if(
					|nodes: Res<Costs<SceneNodeData>>, children: Res<StreamCosts<SceneChildrenData>>| {
						!nodes.requests.is_empty() || !children.requests.is_empty()
					},
				),
				handle
					.after(simple::DataSet::<SceneNodeData>::RequestData)
					.after(streaming::DataSet::<SceneChildrenData>::RequestData)
					.after(streaming::gather::distribute::<SceneNodesData>)
					.run_if(has_input::<C>),
			),
		);
}

fn has_input<C: Component>(
	lists: Res<GatherRequests<SceneNodesData>>,
	sources: Query<(&stream::FulfillerRequests<SceneChildrenData>, &api::FulfillerRequests<SceneNodeData>), With<C>>,
) -> bool {
	!lists.requests.is_empty() || sources.iter().any(|(children, nodes)| !children.requests.is_empty() || !nodes.requests.is_empty())
}

fn has_cancels<C: Component>(
	lists: Res<GatherCancels<SceneNodesData>>,
	sources: Query<(&stream::FulfillerCancels<SceneChildrenData>, &api::FulfillerCancels<SceneNodeData>), With<C>>,
) -> bool {
	!lists.cancels.is_empty() || sources.iter().any(|(children, nodes)| !children.cancels.is_empty() || !nodes.cancels.is_empty())
}
