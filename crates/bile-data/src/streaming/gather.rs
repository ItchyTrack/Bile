//! Gather fans each request out to every producer and finishes once all of them have finished.
use super::{CancelSet, PassDataSet, PropagateDirtySet, RequestSet, api::*, storage::Costs};
use crate::{CancelSchedule, DataType, DirtyState, ParamId, PassDataSchedule, PropagateDirtySchedule, RequestSchedule, setup::data_set};
use bevy::prelude::*;
use rustc_hash::FxHashMap;
use smallvec::SmallVec;

#[derive(Component)]
pub struct Producer<DT: DataType> {
	pub requests: Vec<RequestArgs<DT>>,
	pub cancels: Vec<CancelArgs>,
	pub pushes: Vec<StoragePushArgs<DT>>,
	pub finishes: Vec<StreamId>,
	pub dirtied: Vec<DirtyDataArgs<DT>>,
}

impl<DT: DataType> Default for Producer<DT> {
	fn default() -> Self { Self { requests: default(), cancels: default(), pushes: default(), finishes: default(), dirtied: default() } }
}

struct Stream {
	param_id: ParamId,
	tick: DirtyState,
	remaining: SmallVec<[Entity; 4]>,
}

#[derive(Resource)]
struct Gather<DT: DataType> {
	streams: FxHashMap<StreamId, Stream>,
	by_param: FxHashMap<ParamId, SmallVec<[StreamId; 1]>>,
	marker: std::marker::PhantomData<fn() -> DT>,
}

impl<DT: DataType> Default for Gather<DT> {
	fn default() -> Self { Self { streams: default(), by_param: default(), marker: default() } }
}

data_set!(GatherRequestSet { Distribute, Handle });
data_set!(GatherCancelSet { Distribute, Handle });
data_set!(GatherPassDataSet { Produce, Collect });
data_set!(GatherPropagateDirtySet { Produce, Collect });

fn cost<DT: DataType>(costs: Res<Costs<DT>>, mut gather: Single<&mut Fulfiller<DT>, With<Gather<DT>>>) {
	gather.costs.resize(costs.requests.len(), Some(1.0));
}

fn distribute<DT: DataType>(gather: Single<(&mut Gather<DT>, &mut Fulfiller<DT>)>, mut producers: Query<(Entity, &mut Producer<DT>)>) {
	let (mut gather, mut node) = gather.into_inner();
	let node = &mut *node;
	let remaining: SmallVec<[_; 4]> = producers.iter().map(|(entity, _)| entity).collect();
	let Some((&last, others)) = remaining.split_last() else {
		node.finishes.extend(node.requests.drain(..).map(|request| request.stream_id));
		return;
	};
	for request in &node.requests {
		gather.by_param.entry(request.param_id).or_default().push(request.stream_id);
		gather.streams.insert(request.stream_id, Stream { param_id: request.param_id, tick: request.allowed_tick, remaining: remaining.clone() });
	}
	for &entity in others {
		producers.get_mut(entity).unwrap().1.requests.extend_from_slice(&node.requests);
	}
	producers.get_mut(last).unwrap().1.requests.append(&mut node.requests);
}

fn collect<DT: DataType>(gather: Single<(&mut Gather<DT>, &mut Fulfiller<DT>)>, mut producers: Query<(Entity, &mut Producer<DT>)>) {
	let (mut gather, mut node) = gather.into_inner();
	for (entity, mut producer) in &mut producers {
		node.pushes
			.extend(producer.pushes.drain(..).filter(|push| gather.streams.get(&push.stream_id).is_some_and(|s| s.remaining.contains(&entity))));
		for id in producer.finishes.drain(..) {
			let Some(stream) = gather.streams.get_mut(&id) else { continue };
			stream.remaining.retain(|source| *source != entity);
			if stream.remaining.is_empty() {
				let param_id = stream.param_id;
				gather.streams.remove(&id);
				let ids = gather.by_param.get_mut(&param_id).unwrap();
				ids.retain(|other| *other != id);
				if ids.is_empty() {
					gather.by_param.remove(&param_id);
				}
				node.finishes.push(id);
			}
		}
	}
}

fn cancel<DT: DataType>(gather: Single<(&mut Gather<DT>, &mut Fulfiller<DT>)>, mut producers: Query<&mut Producer<DT>>) {
	let (mut gather, mut node) = gather.into_inner();
	for mut producer in &mut producers {
		producer.cancels.extend_from_slice(&node.cancels);
	}
	let gather = &mut *gather;
	for CancelArgs { param_id, range } in node.cancels.drain(..) {
		let Some(ids) = gather.by_param.get_mut(&param_id) else { continue };
		ids.retain(|id| {
			if !range.contains(gather.streams[id].tick) {
				return true;
			}
			gather.streams.remove(id);
			false
		});
		if ids.is_empty() {
			gather.by_param.remove(&param_id);
		}
	}
}

fn dirty<DT: DataType>(mut node: Single<&mut Fulfiller<DT>, With<Gather<DT>>>, mut producers: Query<&mut Producer<DT>>) {
	for mut producer in &mut producers {
		node.dirtied.append(&mut producer.dirtied);
	}
}

pub trait BileRegisterGather {
	fn register_gather<DT: DataType>(&mut self) -> &mut Self;
}

impl BileRegisterGather for App {
	fn register_gather<DT: DataType>(&mut self) -> &mut Self {
		if self.world().contains_resource::<Gather<DT>>() {
			return self;
		}
		self.init_resource::<Gather<DT>>();
		let entity = self.world().resource_entity::<Gather<DT>>().unwrap();
		self.world_mut().entity_mut(entity).insert(Fulfiller::<DT>::default());
		self.configure_sets(
			RequestSchedule,
			(GatherRequestSet::<DT>::Distribute, GatherRequestSet::<DT>::Handle).chain().in_set(RequestSet::<DT>::Handle),
		)
		.configure_sets(CancelSchedule, (GatherCancelSet::<DT>::Distribute, GatherCancelSet::<DT>::Handle).chain().in_set(CancelSet::<DT>::Handle))
		.configure_sets(
			PassDataSchedule,
			(GatherPassDataSet::<DT>::Produce, GatherPassDataSet::<DT>::Collect).chain().in_set(PassDataSet::<DT>::Produce),
		)
		.configure_sets(
			PropagateDirtySchedule,
			(GatherPropagateDirtySet::<DT>::Produce, GatherPropagateDirtySet::<DT>::Collect).chain().before(PropagateDirtySet::<DT>::Storage),
		)
		.add_systems(
			RequestSchedule,
			(
				cost::<DT>.in_set(RequestSet::<DT>::Cost).run_if(Costs::<DT>::pending),
				distribute::<DT>
					.in_set(GatherRequestSet::<DT>::Distribute)
					.run_if(|node: Single<&Fulfiller<DT>, With<Gather<DT>>>| !node.requests.is_empty()),
			),
		)
		.add_systems(
			CancelSchedule,
			cancel::<DT>.in_set(GatherCancelSet::<DT>::Distribute).run_if(|node: Single<&Fulfiller<DT>, With<Gather<DT>>>| !node.cancels.is_empty()),
		)
		.add_systems(
			PropagateDirtySchedule,
			dirty::<DT>
				.in_set(GatherPropagateDirtySet::<DT>::Collect)
				.run_if(|nodes: Query<&Producer<DT>>| nodes.iter().any(|n| !n.dirtied.is_empty())),
		)
		.add_systems(
			PassDataSchedule,
			collect::<DT>
				.in_set(GatherPassDataSet::<DT>::Collect)
				.run_if(|nodes: Query<&Producer<DT>>| nodes.iter().any(|n| !n.pushes.is_empty() || !n.finishes.is_empty())),
		)
	}
}
