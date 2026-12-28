//! The columns and scheduling shared by all scene sources.
use bevy::{
	ecs::system::{ScheduleSystem, SystemParam},
	prelude::*,
};
use bile_data::{
	Exchange,
	ExchangeSet,
	simple::{api::Fulfiller, ownership::Transfers, storage::Costs},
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
	sources: Query<'w, 's, (&'static C, &'static mut Fulfiller<SceneNodeData>, &'static mut stream::Fulfiller<SceneChildrenData>)>,
}

impl<C: Component> SceneCosts<'_, '_, C> {
	pub fn bid(&mut self, owns: impl Fn(&C, SceneNodeId) -> bool) {
		for (source, mut nodes, mut children) in &mut self.sources {
			nodes.costs.extend(self.nodes.requests.iter().map(|request| owns(source, request.params).then_some(1.0)));
			children.costs.extend(self.children.requests.iter().map(|request| owns(source, request.params).then_some(1.0)));
		}
	}
}

/// Install the three scene columns and run the source's systems when their inputs are ready.
pub fn register_scene_source<C: Component, Cost, Handle, Transfer>(
	app: &mut App, cost: impl IntoScheduleConfigs<ScheduleSystem, Cost>, handle: impl IntoScheduleConfigs<ScheduleSystem, Handle>,
	transfer: impl IntoScheduleConfigs<ScheduleSystem, Transfer>,
) {
	app.register_gather::<SceneNodesData>()
		.register_required_components::<C, Producer<SceneNodesData>>()
		.register_required_components::<C, stream::Fulfiller<SceneChildrenData>>()
		.register_required_components::<C, Fulfiller<SceneNodeData>>()
		.register_required_components::<C, Transfers<SceneNodeData>>()
		.add_systems(
			Exchange,
			(
				cost.in_set(ExchangeSet::Cost).run_if(|nodes: Res<Costs<SceneNodeData>>, children: Res<StreamCosts<SceneChildrenData>>| {
					!nodes.requests.is_empty() || !children.requests.is_empty()
				}),
				handle.in_set(ExchangeSet::Handle).run_if(has_input::<C>),
				transfer
					.in_set(ExchangeSet::Transfer)
					.run_if(|nodes: Query<&Transfers<SceneNodeData>, With<C>>| nodes.iter().any(|n| !n.taken.is_empty() || !n.lost.is_empty())),
			),
		);
}

fn has_input<C: Component>(
	sources: Query<(&Producer<SceneNodesData>, &stream::Fulfiller<SceneChildrenData>, &Fulfiller<SceneNodeData>), With<C>>,
) -> bool {
	sources.iter().any(|(lists, children, nodes)| {
		!lists.requests.is_empty()
			|| !lists.cancels.is_empty()
			|| !children.requests.is_empty()
			|| !children.cancels.is_empty()
			|| !nodes.requests.is_empty()
			|| !nodes.cancels.is_empty()
	})
}
