//! The columns and scheduling shared by all scene sources.
use bevy::{
	ecs::system::{ScheduleSystem, SystemParam},
	prelude::*,
};
use bile_data::{
	BileDataSet,
	DirtyState,
	PreStateUpdateSchedule,
	simple,
	simple::{
		fulfiller_api as api,
		ownership::{OwnershipSet, Take},
	},
	streaming,
	streaming::{
		fulfiller_api as stream,
		gather::{BileRegisterGather, GatherCancels, GatherRequests},
	},
};

use crate::{SceneChildrenData, SceneNodeData, SceneNodeId, SceneNodesData};

/// Runs after [`OwnershipSet<SceneNodeData>`] in [`PreStateUpdateSchedule`] when sources handle lost ownership.
#[derive(SystemSet, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SceneSourceTransfer;

/// Runs after cancels for all three scene data types have been distributed.
#[derive(SystemSet, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SceneSourceCancel;

/// Runs after requests for all three scene data types have been distributed.
#[derive(SystemSet, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SceneSourceHandle;

/// A node and its list of children are always provided by the same owner.
#[derive(SystemParam)]
pub struct SceneCosts<'w, 's, C: Component> {
	nodes: Res<'w, api::CostRequests<SceneNodeData>>,
	children: Res<'w, stream::CostRequests<SceneChildrenData>>,
	sources: Query<'w, 's, (&'static C, &'static mut api::Costs<SceneNodeData>, &'static mut stream::Costs<SceneChildrenData>)>,
}

impl<C: Component> SceneCosts<'_, '_, C> {
	pub fn bid(&mut self, owns: impl Fn(&C, SceneNodeId, DirtyState) -> bool) {
		for (source, mut nodes, mut children) in &mut self.sources {
			nodes.extend(self.nodes.iter().map(|request| owns(source, request.params, request.allowed_tick).then_some(1.0)));
			children.extend(self.children.iter().map(|request| owns(source, request.params, request.allowed_tick).then_some(1.0)));
		}
	}
}

/// Install the columns for all three scene data types and run the source's systems when their inputs are ready.
pub fn register_scene_source<C: Component, Cost, Cancel, Handle, Transfer>(
	app: &mut App, cost: impl IntoScheduleConfigs<ScheduleSystem, Cost>, cancel: impl IntoScheduleConfigs<ScheduleSystem, Cancel>,
	handle: impl IntoScheduleConfigs<ScheduleSystem, Handle>, transfer: impl IntoScheduleConfigs<ScheduleSystem, Transfer>,
) {
	app.register_gather::<SceneNodesData>()
		.register_required_components::<C, streaming::gather::ProducerPushes<SceneNodesData>>()
		.register_required_components::<C, streaming::gather::ProducerFinishes<SceneNodesData>>()
		.register_required_components::<C, streaming::gather::ProducerDirties<SceneNodesData>>()
		.register_required_components::<C, stream::Costs<SceneChildrenData>>()
		.register_required_components::<C, stream::Requests<SceneChildrenData>>()
		.register_required_components::<C, stream::Cancels<SceneChildrenData>>()
		.register_required_components::<C, stream::Dirties<SceneChildrenData>>()
		.register_required_components::<C, stream::Pushes<SceneChildrenData>>()
		.register_required_components::<C, stream::Finishes<SceneChildrenData>>()
		.register_required_components::<C, api::Costs<SceneNodeData>>()
		.register_required_components::<C, api::Requests<SceneNodeData>>()
		.register_required_components::<C, api::Cancels<SceneNodeData>>()
		.register_required_components::<C, api::Dirties<SceneNodeData>>()
		.register_required_components::<C, api::Passes<SceneNodeData>>()
		.register_required_components::<C, api::Failures<SceneNodeData>>()
		.register_required_components::<C, Take<SceneNodeData>>()
		.add_systems(
			PreStateUpdateSchedule,
			transfer
				.in_set(SceneSourceTransfer)
				.after(OwnershipSet::<SceneNodeData>::default())
				.run_if(|nodes: Query<&Take<SceneNodeData>, With<C>>| nodes.iter().any(|n| !n.is_empty())),
		)
		.add_systems(
			Update,
			(
				cancel
					.in_set(SceneSourceCancel)
					.in_set(BileDataSet)
					.after(streaming::gather::cancel::<SceneNodesData>)
					.after(simple::DataSet::<SceneNodeData>::Cancel)
					.after(streaming::DataSet::<SceneChildrenData>::Cancel)
					.run_if(has_cancels::<C>),
				cost
					.in_set(simple::DataSet::<SceneNodeData>::ReturnCosts)
					.in_set(streaming::DataSet::<SceneChildrenData>::ReturnCosts)
					.run_if(|nodes: Res<api::CostRequests<SceneNodeData>>, children: Res<stream::CostRequests<SceneChildrenData>>| {
						!nodes.is_empty() || !children.is_empty()
					}),
				handle
					.in_set(SceneSourceHandle)
					.in_set(BileDataSet)
					.after(SceneSourceCancel)
					.after(streaming::gather::distribute::<SceneNodesData>)
					.after(simple::DataSet::<SceneNodeData>::RequestData)
					.after(streaming::DataSet::<SceneChildrenData>::RequestData)
					.run_if(has_input::<C>),
			),
		);
}

fn has_input<C: Component>(
	lists: Res<GatherRequests<SceneNodesData>>,
	sources: Query<(&stream::Requests<SceneChildrenData>, &api::Requests<SceneNodeData>), With<C>>,
) -> bool {
	!lists.is_empty() || sources.iter().any(|(children, nodes)| !children.is_empty() || !nodes.is_empty())
}

fn has_cancels<C: Component>(
	lists: Res<GatherCancels<SceneNodesData>>,
	sources: Query<(&stream::Cancels<SceneChildrenData>, &api::Cancels<SceneNodeData>), With<C>>,
) -> bool {
	!lists.is_empty() || sources.iter().any(|(children, nodes)| !children.is_empty() || !nodes.is_empty())
}
