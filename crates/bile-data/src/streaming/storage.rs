use bevy::prelude::*;
use small_map::FxSmallSet;
use smallvec::SmallVec;

use super::api::*;
use crate::{
	DataType,
	DirtyState,
	Exchange,
	ExchangeSet,
	IdAllocator,
	IdMap,
	ParamId,
	ParamIdAllocator,
	Pending,
	cancel_range::{CancelRange, for_each_unheld_range},
	columns::Command,
};

struct Subscriber {
	entity: Entity,
	stream_id: StreamId,
	param_id: ParamId,
}

struct Stream {
	allowed_tick: DirtyState,
	subscribers: SmallVec<[Subscriber; 2]>,
	started: bool,
	finished: bool,
}

/// A stream can be shared until its first push or finish. Storage keeps no data.
#[derive(Resource)]
pub struct Storage<DT: DataType> {
	ids: IdAllocator<StreamId>,
	streams: IdMap<StreamId, Stream>,
	params: ParamIdAllocator<DT::Params>,
	by_param: IdMap<ParamId, SmallVec<[StreamId; 1]>>,
}

impl<DT: DataType> Default for Storage<DT> {
	fn default() -> Self { Self { ids: default(), streams: default(), params: default(), by_param: default() } }
}

#[derive(Resource)]
pub struct Costs<DT: DataType> {
	pub requests: Vec<RequestArgs<DT>>,
}

impl<DT: DataType> Default for Costs<DT> {
	fn default() -> Self { Self { requests: default() } }
}

impl<DT: DataType> Costs<DT> {
	pub fn pending(costs: Res<Self>) -> bool { !costs.requests.is_empty() }
}

impl<DT: DataType> Storage<DT> {
	pub fn param_id(&self, params: &DT::Params) -> Option<ParamId> { self.params.id(params) }

	fn request(&mut self, entity: Entity, local: StreamId, arg: CostArgs<DT>, costs: &mut Costs<DT>) {
		let (param_id, _) = self.params.allocate(&arg.params);
		let streams = self.by_param.get_or_default(param_id);
		let existing = streams.iter().copied().find(|&id| {
			let stream = &self.streams[id];
			!stream.started && stream.allowed_tick == arg.allowed_tick
		});
		let stream_id = existing.unwrap_or_else(|| {
			let stream_id = self.ids.alloc();
			self.streams.insert(stream_id, Stream { allowed_tick: arg.allowed_tick, subscribers: default(), started: false, finished: false });
			streams.push(stream_id);
			costs.requests.push(RequestArgs { stream_id, param_id, params: arg.params, allowed_tick: arg.allowed_tick });
			stream_id
		});
		self.streams[stream_id].subscribers.push(Subscriber { entity, stream_id: local, param_id: arg.param_id });
	}

	fn cancel(&mut self, entity: Entity, param_id: ParamId, range: CancelRange, nodes: &mut Query<&mut Fulfiller<DT>>) {
		let Some(ids) = self.by_param.get_mut(param_id) else { return };
		let mut cancelled = SmallVec::<[DirtyState; 4]>::new();
		ids.retain(|&mut id| {
			let stream = &mut self.streams[id];
			if !range.contains(stream.allowed_tick) {
				return true;
			}
			stream.subscribers.retain(|sub| sub.entity != entity);
			if !stream.subscribers.is_empty() {
				return true;
			}
			cancelled.push(stream.allowed_tick);
			self.streams.remove(id);
			self.ids.free(id);
			false
		});
		if cancelled.is_empty() {
			return;
		}
		let held = ids.iter().map(|&id| self.streams[id].allowed_tick);
		for_each_unheld_range(held, range, |range| {
			if cancelled.iter().any(|&tick| range.contains(tick)) {
				for mut node in &mut *nodes {
					node.cancels.push(CancelArgs { param_id, range });
				}
			}
		});
		if ids.is_empty() {
			self.by_param.remove(param_id);
			self.params.remove(param_id);
		}
	}
}

fn has_input<DT: DataType>(requests: Query<&Requests<DT>>, mut removed: RemovedComponents<Requests<DT>>, nodes: Query<&Fulfiller<DT>>) -> bool {
	removed.read().count() > 0 || requests.iter().any(|r| !r.is_empty()) || nodes.iter().any(Fulfiller::has_output)
}

fn receive<DT: DataType>(
	mut storage: ResMut<Storage<DT>>, mut costs: ResMut<Costs<DT>>, mut requests: Query<(Entity, &mut Requests<DT>)>,
	mut removed: RemovedComponents<Requests<DT>>, mut nodes: Query<&mut Fulfiller<DT>>, mut replies: Query<&mut Replies<DT>>, pending: Res<Pending>,
) {
	pending.wake();
	for entity in removed.read() {
		let ids: Vec<_> = storage.by_param.iter().map(|(id, _)| id).collect();
		for id in ids {
			storage.cancel(entity, id, CancelRange::ALL, &mut nodes);
		}
	}
	for mut node in &mut nodes {
		for StoragePushArgs { stream_id, dirty_state, data } in node.pushes.drain(..) {
			let Some(stream) = storage.streams.get_mut(stream_id) else { continue };
			if stream.finished {
				continue;
			}
			stream.started = true;
			let mut data = Some(data);
			for (i, sub) in stream.subscribers.iter().enumerate() {
				let Ok(mut reply) = replies.get_mut(sub.entity) else { continue };
				let data = if i + 1 == stream.subscribers.len() { data.take().unwrap() } else { data.as_ref().unwrap().clone() };
				reply.pushes.push(PushArgs { stream_id: sub.stream_id, param_id: sub.param_id, dirty_state, data });
			}
		}
		for id in node.finishes.drain(..) {
			let Some(stream) = storage.streams.get_mut(id) else { continue };
			if stream.finished {
				continue;
			}
			stream.started = true;
			stream.finished = true;
			for sub in &stream.subscribers {
				if let Ok(mut reply) = replies.get_mut(sub.entity) {
					reply.finishes.push(FinishArgs { stream_id: sub.stream_id, param_id: sub.param_id });
				}
			}
		}
		for DirtyDataArgs { param_id, dirtied_tick, diff } in node.dirtied.drain(..) {
			let Some(ids) = storage.by_param.get(param_id) else { continue };
			let mut seen = FxSmallSet::<4, Entity>::default();
			for &id in ids {
				let stream = &storage.streams[id];
				if !stream.started {
					continue;
				}
				for sub in &stream.subscribers {
					if seen.insert(sub.entity)
						&& let Ok(mut reply) = replies.get_mut(sub.entity)
					{
						reply.dirtied.push(DirtyDataArgs { param_id: sub.param_id, dirtied_tick, diff: diff.clone() });
					}
				}
			}
		}
	}
	for (entity, mut column) in &mut requests {
		for command in column.queue.drain(..) {
			match command {
				Command::Request(arg, stream) => storage.request(entity, stream, arg, &mut costs),
				Command::Cancel(params, range) => {
					if let Some(id) = storage.params.id(&params) {
						storage.cancel(entity, id, range, &mut nodes);
					}
				}
			}
		}
	}
	costs.requests.retain(|arg| storage.streams.contains(arg.stream_id));
}

fn dispatch<DT: DataType>(mut costs: ResMut<Costs<DT>>, mut nodes: Query<(Entity, &mut Fulfiller<DT>)>) {
	for (_, node) in &nodes {
		assert_eq!(node.costs.len(), costs.requests.len(), "expected one cost per stream");
	}
	for (i, request) in costs.requests.drain(..).enumerate() {
		let winner = nodes.iter().filter_map(|(entity, node)| Some((node.costs[i]?, entity))).min_by(|a, b| a.0.total_cmp(&b.0));
		let (_, entity) = winner.unwrap_or_else(|| panic!("No fulfiller of {} can fulfill the request", std::any::type_name::<DT>()));
		nodes.get_mut(entity).unwrap().1.requests.push(request);
	}
	for (_, mut node) in &mut nodes {
		node.costs.clear();
	}
}

pub trait BileAddStreamingStorage {
	fn add_streaming_storage<DT: DataType>(&mut self) -> &mut Self;
}

impl BileAddStreamingStorage for App {
	fn add_streaming_storage<DT: DataType>(&mut self) -> &mut Self {
		self.init_resource::<Storage<DT>>().init_resource::<Costs<DT>>().add_systems(
			Exchange,
			(
				receive::<DT>.in_set(ExchangeSet::Receive).run_if(has_input::<DT>),
				dispatch::<DT>.in_set(ExchangeSet::Dispatch).run_if(Costs::<DT>::pending),
			),
		)
	}
}
