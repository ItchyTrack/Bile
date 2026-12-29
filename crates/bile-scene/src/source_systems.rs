//! The columns and scheduling shared by all scene sources.
use bevy::{
	ecs::system::{ScheduleSystem, SystemParam},
	prelude::*,
};
use bile_data::{
	RequestSchedule,
	simple,
	simple::{
		api::{self, Fulfiller},
		cost::Costs,
		ownership::Transfers,
	},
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
		(
			&'static C,
			&'static Transfers<SceneNodeData>,
			&'static mut api::FulfillerCosts<SceneNodeData>,
			&'static mut stream::FulfillerCosts<SceneChildrenData>,
		),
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

/// Install the columns for all three scene data types and run the source's systems when their inputs are ready.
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
				(
					handle
						.after(simple::DataSet::<SceneNodeData>::RequestData)
						.after(streaming::DataSet::<SceneChildrenData>::RequestData)
						.after(streaming::gather::distribute::<SceneNodesData>)
						.run_if(has_input::<C>),
					transfer
						.run_if(|nodes: Query<&Transfers<SceneNodeData>, With<C>>| nodes.iter().any(|n| !n.taken.is_empty() || !n.lost.is_empty())),
				)
					.chain(),
			),
		);
}

fn has_input<C: Component>(
	sources: Query<
		(&streaming::gather::ProducerRequests<SceneNodesData>, &stream::FulfillerRequests<SceneChildrenData>, &api::FulfillerRequests<SceneNodeData>),
		With<C>,
	>,
) -> bool {
	sources.iter().any(|(lists, children, nodes)| !lists.requests.is_empty() || !children.requests.is_empty() || !nodes.requests.is_empty())
}

fn has_cancels<C: Component>(
	sources: Query<
		(&streaming::gather::ProducerCancels<SceneNodesData>, &stream::FulfillerCancels<SceneChildrenData>, &api::FulfillerCancels<SceneNodeData>),
		With<C>,
	>,
) -> bool {
	sources.iter().any(|(lists, children, nodes)| !lists.cancels.is_empty() || !children.cancels.is_empty() || !nodes.cancels.is_empty())
}
