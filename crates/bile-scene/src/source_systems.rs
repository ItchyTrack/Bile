//! The columns and scheduling shared by all scene sources.
use bevy::{
	ecs::system::{ScheduleSystem, SystemParam},
	prelude::*,
};
use bile_data::{
	RequestSchedule,
	simple,
	simple::{api::Fulfiller, ownership::Transfers, storage::Costs},
	streaming,
	streaming::{
		api as stream,
		gather::{BileRegisterGather, Producer},
		storage::Costs as StreamCosts,
	},
};

use crate::{SceneChildrenData, SceneNodeData, SceneNodeId, SceneNodesData};

/// A node and its list of children are always provided by the same owner.
#[derive(SystemParam)]
pub struct SceneCosts<'w, 's, C: Component> {
	nodes: Res<'w, Costs<SceneNodeData>>,
	children: Res<'w, StreamCosts<SceneChildrenData>>,
	sources: Query<
		'w,
		's,
		(&'static C, &'static Transfers<SceneNodeData>, &'static mut Fulfiller<SceneNodeData>, &'static mut stream::Fulfiller<SceneChildrenData>),
	>,
}

impl<C: Component> SceneCosts<'_, '_, C> {
	pub fn bid(&mut self, owns: impl Fn(&C, SceneNodeId) -> bool) {
		for (source, transfers, mut nodes, mut children) in &mut self.sources {
			nodes.costs.extend(
				self.nodes.requests.iter().map(|request| (!transfers.taken.contains(&request.params) && owns(source, request.params)).then_some(1.0)),
			);
			children.costs.extend(
				self.children
					.requests
					.iter()
					.map(|request| (!transfers.taken.contains(&request.params) && owns(source, request.params)).then_some(1.0)),
			);
		}
	}
}

/// Install the three scene columns and run the source's systems when their inputs are ready.
pub fn register_scene_source<C: Component, Cost, Cancel, Handle, Transfer>(
	app: &mut App, cost: impl IntoScheduleConfigs<ScheduleSystem, Cost>, cancel: impl IntoScheduleConfigs<ScheduleSystem, Cancel>,
	handle: impl IntoScheduleConfigs<ScheduleSystem, Handle>, transfer: impl IntoScheduleConfigs<ScheduleSystem, Transfer>,
) {
	app.register_gather::<SceneNodesData>()
		.register_required_components::<C, Producer<SceneNodesData>>()
		.register_required_components::<C, stream::Fulfiller<SceneChildrenData>>()
		.register_required_components::<C, Fulfiller<SceneNodeData>>()
		.register_required_components::<C, Transfers<SceneNodeData>>()
		.add_systems(
			bile_data::CancelSchedule,
			cancel
				.in_set(simple::CancelSet::<SceneNodeData>::Handle)
				.in_set(streaming::CancelSet::<SceneChildrenData>::Handle)
				.in_set(streaming::gather::GatherCancelSet::<SceneNodesData>::Handle)
				.run_if(has_cancels::<C>),
		)
		.add_systems(
			RequestSchedule,
			(
				cost.in_set(simple::RequestSet::<SceneNodeData>::Cost).in_set(streaming::RequestSet::<SceneChildrenData>::Cost).run_if(
					|nodes: Res<Costs<SceneNodeData>>, children: Res<StreamCosts<SceneChildrenData>>| {
						!nodes.requests.is_empty() || !children.requests.is_empty()
					},
				),
				handle
					.in_set(simple::RequestSet::<SceneNodeData>::Handle)
					.in_set(streaming::RequestSet::<SceneChildrenData>::Handle)
					.in_set(streaming::gather::GatherRequestSet::<SceneNodesData>::Handle)
					.run_if(has_input::<C>),
				transfer
					.after(simple::RequestSet::<SceneNodeData>::Handle)
					.run_if(|nodes: Query<&Transfers<SceneNodeData>, With<C>>| nodes.iter().any(|n| !n.taken.is_empty() || !n.lost.is_empty())),
			),
		);
}

type SourceInputs<'w, 's, C> =
	Query<'w, 's, (&'static Producer<SceneNodesData>, &'static stream::Fulfiller<SceneChildrenData>, &'static Fulfiller<SceneNodeData>), With<C>>;

fn has_input<C: Component>(sources: SourceInputs<C>) -> bool {
	sources.iter().any(|(lists, children, nodes)| !lists.requests.is_empty() || !children.requests.is_empty() || !nodes.requests.is_empty())
}

fn has_cancels<C: Component>(sources: SourceInputs<C>) -> bool {
	sources.iter().any(|(lists, children, nodes)| !lists.cancels.is_empty() || !children.cancels.is_empty() || !nodes.cancels.is_empty())
}
