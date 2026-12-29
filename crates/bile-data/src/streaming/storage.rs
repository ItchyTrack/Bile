use bevy::prelude::*;
use rustc_hash::FxHashMap;
use small_map::FxSmallSet;
use smallvec::SmallVec;

use super::api::*;
use crate::{
	CancelSchedule,
	DataType,
	DirtyState,
	DirtyWork,
	IdAllocator,
	IdMap,
	ParamId,
	ParamIdAllocator,
	PassDataSchedule,
	PropagateDirtySchedule,
	RequestSchedule,
	cancel_range::{CancelRange, for_each_unheld_range},
	streaming::DataSet,
};

struct Subscriber {
	entity: Entity,
	stream_id: RequesterStreamId,
	param_id: RequesterParamId,
}

struct Stream {
	param_id: ParamId,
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
	requester_params: FxHashMap<Entity, IdMap<RequesterParamId, ParamId>>,
	open: FxHashMap<(ParamId, DirtyState), StreamId>,
	by_param: IdMap<ParamId, SmallVec<[StreamId; 1]>>,
}

impl<DT: DataType> Default for Storage<DT> {
	fn default() -> Self {
		Self { ids: default(), streams: default(), params: default(), requester_params: default(), by_param: default(), open: default() }
	}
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

	fn request(
		&mut self, entity: Entity, local: RequesterStreamId, local_param: RequesterParamId, params: &DT::Params, allowed_tick: DirtyState,
		costs: &mut Costs<DT>,
	) -> ParamId {
		let (param_id, _) = self.params.allocate(params);
		self.requester_params.entry(entity).or_default().insert(local_param, param_id);
		let stream_id = *self.open.entry((param_id, allowed_tick)).or_insert_with(|| {
			let stream_id = self.ids.alloc();
			self.streams.insert(stream_id, Stream { param_id, allowed_tick, subscribers: default(), started: false, finished: false });
			self.by_param.get_or_default(param_id).push(stream_id);
			costs.requests.push(RequestArgs { stream_id, param_id, params: params.clone(), allowed_tick });
			stream_id
		});
		self.streams[stream_id].subscribers.push(Subscriber { entity, stream_id: local, param_id: local_param });
		param_id
	}

	/// Once any output arrives, late subscribers need their own stream.
	fn begin_output(&mut self, id: StreamId) -> Option<&mut Stream> {
		let stream = self.streams.get_mut(id)?;
		if stream.finished {
			return None;
		}
		if !stream.started {
			self.open.remove(&(stream.param_id, stream.allowed_tick));
			stream.started = true;
		}
		Some(stream)
	}

	fn cancel(&mut self, entity: Entity, param_id: ParamId, range: CancelRange, nodes: &mut Query<&mut FulfillerCancels<DT>>) {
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
			if !stream.started {
				self.open.remove(&(param_id, stream.allowed_tick));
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

fn cancel<DT: DataType>(
	mut storage: ResMut<Storage<DT>>, mut requests: Query<(Entity, &mut Cancels<DT>)>, mut removed: ResMut<Removed<DT>>,
	mut nodes: Query<&mut FulfillerCancels<DT>>,
) {
	for entity in removed.0.drain(..) {
		let Some(mut mapped) = storage.requester_params.remove(&entity) else { continue };
		for (_, param_id) in mapped.drain() {
			storage.cancel(entity, param_id, CancelRange::ALL, &mut nodes);
		}
	}
	for (entity, mut column) in &mut requests {
		for RequesterCancelArgs { param_id: local, range } in column.cancels.drain(..) {
			let param_id = {
				let Some(mapped) = storage.requester_params.get_mut(&entity) else { continue };
				let param_id = if range.is_all() { mapped.remove(local) } else { mapped.get(local).copied() };
				if mapped.is_empty() {
					storage.requester_params.remove(&entity);
				}
				param_id
			};
			if let Some(param_id) = param_id {
				storage.cancel(entity, param_id, range, &mut nodes);
			}
		}
	}
}

fn request<DT: DataType>(mut storage: ResMut<Storage<DT>>, mut costs: ResMut<Costs<DT>>, mut requests: Query<(Entity, &mut Requests<DT>)>) {
	for (entity, mut column) in &mut requests {
		for StorageRequestArgs { stream_id, param_id: local, params, allowed_tick } in column.requests.drain(..) {
			storage.request(entity, stream_id, local, &params, allowed_tick, &mut costs);
		}
	}
}

fn pass<DT: DataType>(
	mut storage: ResMut<Storage<DT>>, mut nodes: Query<(&mut Pushes<DT>, &mut Finishes<DT>)>, mut replies: Query<&mut Pushed<DT>>,
	mut finished: Query<&mut Finished<DT>>,
) {
	for (mut node, mut ends) in &mut nodes {
		for StoragePushArgs { stream_id, dirty_state, data } in node.pushes.drain(..) {
			let Some(stream) = storage.begin_output(stream_id) else { continue };
			let Some((last, others)) = stream.subscribers.split_last() else { continue };
			for sub in others {
				if let Ok(mut reply) = replies.get_mut(sub.entity) {
					reply.pushes.push(PushArgs { stream_id: sub.stream_id, param_id: sub.param_id, dirty_state, data: data.clone() });
				}
			}
			if let Ok(mut reply) = replies.get_mut(last.entity) {
				reply.pushes.push(PushArgs { stream_id: last.stream_id, param_id: last.param_id, dirty_state, data });
			}
		}
		for id in ends.finishes.drain(..) {
			let Some(stream) = storage.begin_output(id) else { continue };
			stream.finished = true;
			for sub in &stream.subscribers {
				if let Ok(mut reply) = finished.get_mut(sub.entity) {
					reply.finishes.push(FinishArgs { stream_id: sub.stream_id, param_id: sub.param_id });
				}
			}
		}
	}
}

fn dirty<DT: DataType>(storage: Res<Storage<DT>>, mut nodes: Query<&mut Dirties<DT>>, mut replies: Query<&mut Dirtied<DT>>, work: Res<DirtyWork>) {
	let mut notified = false;
	for mut node in &mut nodes {
		for DirtyDataArgs { param_id, mut diff } in node.dirtied.drain(..) {
			let Some(ids) = storage.by_param.get(param_id) else { continue };
			let mut seen = FxSmallSet::<4, Entity>::default();
			let mut readers = ids
				.iter()
				.map(|&id| &storage.streams[id])
				.filter(|stream| stream.started)
				.flat_map(|stream| &stream.subscribers)
				.filter(|sub| seen.insert(sub.entity))
				.peekable();
			while let Some(sub) = readers.next() {
				if let Ok(mut reply) = replies.get_mut(sub.entity) {
					let diff = if readers.peek().is_none() { diff.take() } else { diff.clone() };
					reply.dirtied.push(RequesterDirtyDataArgs { param_id: sub.param_id, diff });
					notified = true;
				}
			}
		}
	}
	if notified {
		work.propagate_again();
	}
}

fn dispatch<DT: DataType>(
	mut costs: ResMut<Costs<DT>>, mut nodes: Query<(Entity, &mut FulfillerCosts<DT>)>, mut requests: Query<&mut FulfillerRequests<DT>>,
) {
	for (_, node) in &nodes {
		assert_eq!(node.costs.len(), costs.requests.len(), "expected one cost per stream");
	}
	for (i, request) in costs.requests.drain(..).enumerate() {
		let winner = nodes.iter().filter_map(|(entity, node)| Some((node.costs[i]?, entity))).min_by(|a, b| a.0.total_cmp(&b.0));
		let (_, entity) = winner.unwrap_or_else(|| panic!("No fulfiller of {} can fulfill the request", std::any::type_name::<DT>()));
		requests.get_mut(entity).unwrap().requests.push(request);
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
		super::configure::<DT>(self);
		self.init_resource::<Storage<DT>>()
			.init_resource::<Costs<DT>>()
			.add_systems(
				CancelSchedule,
				cancel::<DT>.in_set(DataSet::<DT>::Cancel).run_if(|requests: Query<&Cancels<DT>>, removed: Res<Removed<DT>>| {
					!removed.0.is_empty() || requests.iter().any(|r| !r.cancels.is_empty())
				}),
			)
			.add_systems(
				RequestSchedule,
				(
					request::<DT>
						.in_set(DataSet::<DT>::RequestCosts)
						.run_if(|requests: Query<&Requests<DT>>| requests.iter().any(|r| !r.requests.is_empty())),
					dispatch::<DT>.in_set(DataSet::<DT>::RequestData).run_if(Costs::<DT>::pending),
				),
			)
			.add_systems(
				PropagateDirtySchedule,
				dirty::<DT>
					.in_set(DataSet::<DT>::PropagateDirty)
					.run_if(|nodes: Query<&Dirties<DT>>| nodes.iter().any(|node| !node.dirtied.is_empty())),
			)
			.add_systems(
				PassDataSchedule,
				pass::<DT>.in_set(DataSet::<DT>::PassData).run_if(|nodes: Query<(&Pushes<DT>, &Finishes<DT>)>| {
					nodes.iter().any(|(node, end)| !node.pushes.is_empty() || !end.finishes.is_empty())
				}),
			)
	}
}
