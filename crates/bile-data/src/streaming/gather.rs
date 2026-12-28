//! Gather fans each request out to every producer and finishes once all of them have finished.
use super::{api::*, storage::Costs};
use crate::{DataType, DirtyState, Exchange, ExchangeSet, ParamId, Pending};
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
	marker: std::marker::PhantomData<fn() -> DT>,
}

impl<DT: DataType> Default for Gather<DT> {
	fn default() -> Self { Self { streams: default(), marker: default() } }
}

fn cost<DT: DataType>(costs: Res<Costs<DT>>, mut gather: Single<&mut Fulfiller<DT>, With<Gather<DT>>>) {
	gather.costs.resize(costs.requests.len(), Some(1.0));
}

fn distribute<DT: DataType>(
	gather: Single<(&mut Gather<DT>, &mut Fulfiller<DT>)>, mut producers: Query<(Entity, &mut Producer<DT>)>, pending: Res<Pending>,
) {
	let (mut gather, mut node) = gather.into_inner();
	let node = &mut *node;
	for &CancelArgs { param_id, range } in &node.cancels {
		gather.streams.retain(|_, stream| stream.param_id != param_id || !range.contains(stream.tick));
	}
	let mut remaining = SmallVec::new();
	for (entity, mut producer) in &mut producers {
		remaining.push(entity);
		producer.cancels.extend_from_slice(&node.cancels);
		producer.requests.extend_from_slice(&node.requests);
	}
	node.cancels.clear();
	for request in node.requests.drain(..) {
		if remaining.is_empty() {
			node.finishes.push(request.stream_id);
			pending.wake();
		} else {
			gather.streams.insert(request.stream_id, Stream { param_id: request.param_id, tick: request.allowed_tick, remaining: remaining.clone() });
		}
	}
}

fn collect<DT: DataType>(
	gather: Single<(&mut Gather<DT>, &mut Fulfiller<DT>)>, mut producers: Query<(Entity, &mut Producer<DT>)>, pending: Res<Pending>,
) {
	let (mut gather, mut node) = gather.into_inner();
	for (entity, mut producer) in &mut producers {
		node.dirtied.append(&mut producer.dirtied);
		node.pushes
			.extend(producer.pushes.drain(..).filter(|push| gather.streams.get(&push.stream_id).is_some_and(|s| s.remaining.contains(&entity))));
		for id in producer.finishes.drain(..) {
			let Some(stream) = gather.streams.get_mut(&id) else { continue };
			stream.remaining.retain(|source| *source != entity);
			if stream.remaining.is_empty() {
				gather.streams.remove(&id);
				node.finishes.push(id);
			}
		}
	}
	if node.has_output() {
		pending.wake();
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
			Exchange,
			(
				cost::<DT>.in_set(ExchangeSet::Cost).run_if(Costs::<DT>::pending),
				distribute::<DT>
					.after(ExchangeSet::Dispatch)
					.before(ExchangeSet::Handle)
					.run_if(|node: Single<&Fulfiller<DT>, With<Gather<DT>>>| !node.requests.is_empty() || !node.cancels.is_empty()),
				collect::<DT>.in_set(ExchangeSet::Transfer).run_if(|nodes: Query<&Producer<DT>>| {
					nodes.iter().any(|n| !n.dirtied.is_empty() || !n.pushes.is_empty() || !n.finishes.is_empty())
				}),
			),
		)
	}
}
