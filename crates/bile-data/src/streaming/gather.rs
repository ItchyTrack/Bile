//! Gather fans each request out to every producer and finishes once all of them have finished.
use super::{DataSet, api::*, storage::Costs};
use crate::{CancelSchedule, DataType, DirtyState, ParamId, PassDataSchedule, PropagateDirtySchedule, RequestSchedule};
use bevy::prelude::*;
use rustc_hash::FxHashMap;
use smallvec::SmallVec;

#[derive(Component)]
#[require(ProducerRequests<DT>, ProducerCancels<DT>, ProducerPushes<DT>, ProducerFinishes<DT>, ProducerDirties<DT>)]
pub struct Producer<DT: DataType>(std::marker::PhantomData<fn() -> DT>);

impl<DT: DataType> Default for Producer<DT> {
	fn default() -> Self { Self(default()) }
}

column!(ProducerRequests<DT>, pub requests: RequestArgs<DT>);
column!(ProducerCancels<DT>, pub cancels: CancelArgs);
column!(ProducerPushes<DT>, pub pushes: StoragePushArgs<DT>);
column!(ProducerFinishes<DT>, pub finishes: StreamId);
column!(ProducerDirties<DT>, pub dirtied: DirtyDataArgs<DT>);

struct Stream {
	param_id: ParamId,
	tick: DirtyState,
	remaining: SmallVec<[Entity; 4]>,
}

#[derive(Resource)]
pub struct Gather<DT: DataType> {
	streams: FxHashMap<StreamId, Stream>,
	by_param: FxHashMap<ParamId, SmallVec<[StreamId; 1]>>,
	marker: std::marker::PhantomData<fn() -> DT>,
}

impl<DT: DataType> Default for Gather<DT> {
	fn default() -> Self { Self { streams: default(), by_param: default(), marker: default() } }
}

fn cost<DT: DataType>(costs: Res<Costs<DT>>, mut gather: Single<&mut FulfillerCosts<DT>, With<Gather<DT>>>) {
	gather.costs.resize(costs.requests.len(), Some(1.0));
}

/// Producer request handlers run after this system.
pub fn distribute<DT: DataType>(
	gather: Single<(&mut Gather<DT>, &mut FulfillerRequests<DT>, &mut Finishes<DT>)>, mut producers: Query<(Entity, &mut ProducerRequests<DT>)>,
) {
	let (mut gather, mut node, mut finishes) = gather.into_inner();
	let remaining: SmallVec<[_; 4]> = producers.iter().map(|(entity, _)| entity).collect();
	let Some((&last, others)) = remaining.split_last() else {
		finishes.finishes.extend(node.requests.drain(..).map(|request| request.stream_id));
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

/// Producers submit pushes and finishes before this system.
pub fn collect<DT: DataType>(
	gather: Single<(&mut Gather<DT>, &mut Pushes<DT>, &mut Finishes<DT>)>,
	mut producers: Query<(Entity, &mut ProducerPushes<DT>, &mut ProducerFinishes<DT>)>,
) {
	let (mut gather, mut node, mut finishes) = gather.into_inner();
	for (entity, mut producer, mut finished) in &mut producers {
		node.pushes
			.extend(producer.pushes.drain(..).filter(|push| gather.streams.get(&push.stream_id).is_some_and(|s| s.remaining.contains(&entity))));
		for id in finished.finishes.drain(..) {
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
				finishes.finishes.push(id);
			}
		}
	}
}

/// Producer cancellation handlers run after this system.
pub fn cancel<DT: DataType>(gather: Single<(&mut Gather<DT>, &mut FulfillerCancels<DT>)>, mut producers: Query<&mut ProducerCancels<DT>>) {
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

/// Forward producer invalidations to streaming storage.
pub fn dirty<DT: DataType>(mut node: Single<&mut Dirties<DT>, With<Gather<DT>>>, mut producers: Query<&mut ProducerDirties<DT>>) {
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
		self.add_systems(
			RequestSchedule,
			(
				cost::<DT>.in_set(DataSet::<DT>::ReturnCosts).run_if(Costs::<DT>::pending),
				distribute::<DT>
					.after(DataSet::<DT>::RequestData)
					.run_if(|node: Single<&FulfillerRequests<DT>, With<Gather<DT>>>| !node.requests.is_empty()),
			),
		)
		.add_systems(
			CancelSchedule,
			cancel::<DT>.after(DataSet::<DT>::Cancel).run_if(|node: Single<&FulfillerCancels<DT>, With<Gather<DT>>>| !node.cancels.is_empty()),
		)
		.add_systems(
			PropagateDirtySchedule,
			dirty::<DT>
				.before(DataSet::<DT>::PropagateDirty)
				.run_if(|nodes: Query<&ProducerDirties<DT>>| nodes.iter().any(|n| !n.dirtied.is_empty())),
		)
		.add_systems(
			PassDataSchedule,
			collect::<DT>.before(DataSet::<DT>::PassData).run_if(|nodes: Query<(&ProducerPushes<DT>, &ProducerFinishes<DT>)>| {
				nodes.iter().any(|(n, f)| !n.pushes.is_empty() || !f.finishes.is_empty())
			}),
		)
	}
}
