//! Gather fans each request out to every producer and finishes once all of them have finished.
use super::{DataSet, fulfiller_api::*};
use crate::{BileNotifier, CancelSchedule, DataType, DirtyNotifier, DirtyState, ParamId, PassDataSchedule, PreBileTickSchedule, PrePropagateDirtySchedule, PropagateDirtySchedule, RequestSchedule, bile_column, bile_resource_column};
use bevy::prelude::*;
use rustc_hash::FxHashMap;
use small_map::FxSmallSet;
use smallvec::SmallVec;

bile_column!(ProducerPushes<DT>, PushArgs<DT>);
pub fn notify_producer_pushes<DT: DataType>(items: Query<&ProducerPushes<DT>>, mut work: BileNotifier) {
	if items.iter().any(|i| !i.is_empty()) { work.notify(); }
}

bile_column!(ProducerFinishes<DT>, StreamId);
pub fn notify_producer_finishes<DT: DataType>(items: Query<&ProducerFinishes<DT>>, mut work: BileNotifier) {
	if items.iter().any(|i| !i.is_empty()) { work.notify(); }
}

bile_column!(ProducerDirties<DT>, DirtyDataArgs<DT>);
pub fn notify_producer_dirties<DT: DataType>(items: Query<&ProducerDirties<DT>>, mut work: BileNotifier) {
	if items.iter().any(|i| !i.is_empty()) { work.notify(); }
}
pub fn notify_producer_dirties_dirty<DT: DataType>(items: Query<&ProducerDirties<DT>>, mut work: DirtyNotifier) {
	if items.iter().any(|i| !i.is_empty()) { work.notify(); }
}

bile_column!(ProducerFailures<DT>, FailArgs);
pub fn notify_producer_failures<DT: DataType>(items: Query<&ProducerFailures<DT>>, mut work: BileNotifier) {
	if items.iter().any(|i| !i.is_empty()) { work.notify(); }
}
pub fn notify_producer_failures_dirty<DT: DataType>(items: Query<&ProducerFailures<DT>>, mut work: DirtyNotifier) {
	if items.iter().any(|i| !i.is_empty()) { work.notify(); }
}

bile_resource_column!(GatherRequests<DT>, RequestArgs<DT>);
bile_resource_column!(GatherCancels<DT>, CancelArgs);

struct Stream {
	param_id: ParamId,
	tick: DirtyState,
	remaining: FxSmallSet<4, Entity>,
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

fn cost<DT: DataType>(costs: Res<CostRequests<DT>>, mut gather: Single<&mut Costs<DT>, With<Gather<DT>>>) {
	gather.resize(costs.len(), Some(1.0));
}

/// Producer request handlers run after this system.
pub fn distribute<DT: DataType>(
	gather: Single<(&mut Gather<DT>, &mut Requests<DT>, &mut Finishes<DT>)>,
	producers: Query<Entity, With<ProducerFinishes<DT>>>,
	mut shared: ResMut<GatherRequests<DT>>,
	mut bile_work: BileNotifier,
) {
	if !shared.is_empty() {
		shared.clear();
	}
	let (mut gather, mut node, mut finishes) = gather.into_inner();
	if node.is_empty() {
		return;
	}
	let entities: SmallVec<[Entity; 4]> = producers.iter().collect();
	if entities.is_empty() {
		finishes.extend(node.drain(..).map(|request| request.stream_id));
		bile_work.notify();
		return;
	}
	for request in node.iter() {
		let mut remaining = FxSmallSet::<4, Entity>::default();
		for &entity in &entities {
			remaining.insert(entity);
		}
		gather.by_param.entry(request.param_id).or_default().push(request.stream_id);
		gather.streams.insert(request.stream_id, Stream { param_id: request.param_id, tick: request.allowed_tick, remaining });
	}
	shared.append(&mut *node);
	bile_work.notify();
}

/// Producers submit pushes and finishes before this system.
pub fn collect<DT: DataType>(
	gather: Single<(&mut Gather<DT>, &mut Pushes<DT>, &mut Finishes<DT>)>,
	mut producers: Query<(Entity, &mut ProducerPushes<DT>, &mut ProducerFinishes<DT>)>,
) {
	let (mut gather, mut node, mut finishes) = gather.into_inner();
	for (entity, mut producer, mut finished) in &mut producers {
		for push in producer.drain(..) {
			if gather.streams.get(&push.stream_id).is_some_and(|s| s.remaining.contains(&entity)) {
				node.push(push);
			}
		}
		for id in finished.drain(..) {
			let Some(stream) = gather.streams.get_mut(&id) else { continue };
			stream.remaining.remove(&entity);
			if stream.remaining.is_empty() {
				let param_id = stream.param_id;
				gather.streams.remove(&id);
				let ids = gather.by_param.get_mut(&param_id).unwrap();
				ids.retain(|other| *other != id);
				if ids.is_empty() {
					gather.by_param.remove(&param_id);
				}
				finishes.push(id);
			}
		}
	}
}

/// Producer cancellation handlers run after this system.
pub fn cancel<DT: DataType>(
	gather: Single<(&mut Gather<DT>, &mut Cancels<DT>)>, mut shared: ResMut<GatherCancels<DT>>, mut bile_work: BileNotifier,
) {
	if !shared.is_empty() {
		shared.clear();
	}
	let (mut gather, mut node) = gather.into_inner();
	if node.is_empty() {
		return;
	}
	shared.extend_from_slice(&node);
	bile_work.notify();
	let gather = &mut *gather;
	for CancelArgs { param_id, range } in node.drain(..) {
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
pub fn dirty<DT: DataType>(
	mut node: Single<&mut Dirties<DT>, With<Gather<DT>>>, mut producers: Query<&mut ProducerDirties<DT>>,
) {
	for mut producer in &mut producers {
		if !producer.is_empty() {
			node.append(&mut *producer);
		}
	}
}

/// Forward producer failures to streaming storage and drop affected active streams.
pub fn fail<DT: DataType>(
	gather: Single<(&mut Gather<DT>, &mut Failures<DT>)>, mut producers: Query<(Entity, &mut ProducerFailures<DT>)>,
) {
	let (mut gather, mut node) = gather.into_inner();
	let gather = &mut *gather;
	for (entity, mut producer) in &mut producers {
		producer.sort_by_key(|args| (args.param_id, args.oldest));
		producer.dedup_by_key(|args| args.param_id);
		for args in producer.drain(..) {
			let Some(ids) = gather.by_param.get_mut(&args.param_id) else { continue };
			let mut failed = false;
			ids.retain(|id| {
				let stream = &gather.streams[id];
				if !stream.remaining.contains(&entity) || !args.oldest.is_none_or(|t| stream.tick > t) {
					return true;
				}
				gather.streams.remove(id);
				failed = true;
				false
			});
			if ids.is_empty() {
				gather.by_param.remove(&args.param_id);
			}
			if failed {
				node.push(args);
			}
		}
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
		self.init_resource::<Gather<DT>>().init_resource::<GatherRequests<DT>>().init_resource::<GatherCancels<DT>>();
		let entity = self.world().resource_entity::<Gather<DT>>().unwrap();
		self.world_mut().entity_mut(entity).insert((
			Costs::<DT>::default(),
			Requests::<DT>::default(),
			Cancels::<DT>::default(),
			Dirties::<DT>::default(),
			Failures::<DT>::default(),
			Pushes::<DT>::default(),
			Finishes::<DT>::default(),
		));
		self.add_systems(
			PreBileTickSchedule,
			(
				notify_producer_pushes::<DT>,
				notify_producer_finishes::<DT>,
				notify_producer_dirties::<DT>,
				notify_producer_failures::<DT>,
			),
		)
		.add_systems(
			PrePropagateDirtySchedule,
			(
				notify_producer_dirties_dirty::<DT>,
				notify_producer_failures_dirty::<DT>,
			),
		)
		.add_systems(
			RequestSchedule,
			(
				cost::<DT>.in_set(DataSet::<DT>::ReturnCosts).run_if(CostRequests::<DT>::pending),
				distribute::<DT>.run_if(
					|node: Single<&Requests<DT>, With<Gather<DT>>>, shared: Res<GatherRequests<DT>>| {
						!node.is_empty() || !shared.is_empty()
					},
				),
			),
		)
		.add_systems(
			CancelSchedule,
			cancel::<DT>.run_if(
				|node: Single<&Cancels<DT>, With<Gather<DT>>>, shared: Res<GatherCancels<DT>>| {
					!node.is_empty() || !shared.is_empty()
				},
			),
		)
		.add_systems(
			PropagateDirtySchedule,
			(
				dirty::<DT>.run_if(|nodes: Query<&ProducerDirties<DT>>| nodes.iter().any(|n| !n.is_empty())),
				fail::<DT>.run_if(|nodes: Query<&ProducerFailures<DT>>| nodes.iter().any(|n| !n.is_empty())),
			),
		)
		.add_systems(
			PassDataSchedule,
			collect::<DT>.run_if(|nodes: Query<(&ProducerPushes<DT>, &ProducerFinishes<DT>)>| {
				nodes.iter().any(|(n, f)| !n.is_empty() || !f.is_empty())
			}),
		)
	}
}
