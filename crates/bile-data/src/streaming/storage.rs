use bevy::prelude::*;
use rustc_hash::FxHashMap;
use small_map::FxSmallSet;
use smallvec::SmallVec;

use super::{fulfiller_api as fulfiller, requester_api as requester};
use crate::{
	DataType,
	DirtyNotifier,
	DirtyState,
	IdAllocator,
	IdMap,
	ParamId,
	ParamIdAllocator,
	PropagateDirtySchedule,
	cancel_range::{CancelRange, for_each_unheld_range},
};

struct Subscriber {
	entity: Entity,
	stream_id: requester::RequesterStreamId,
	param_id: requester::RequesterParamId,
}

struct Stream {
	param_id: ParamId,
	allowed_tick: DirtyState,
	source: Option<Entity>,
	subscribers: SmallVec<[Subscriber; 2]>,
	started: bool,
	finished: bool,
}

/// A stream can be shared until its first push or finish. Storage keeps no data.
#[derive(Resource)]
pub struct Storage<DT: DataType> {
	ids: IdAllocator<fulfiller::StreamId>,
	streams: IdMap<fulfiller::StreamId, Stream>,
	params: ParamIdAllocator<DT::Params>,
	requester_params: FxHashMap<Entity, IdMap<requester::RequesterParamId, ParamId>>,
	open: FxHashMap<(ParamId, DirtyState), fulfiller::StreamId>,
	by_param: IdMap<ParamId, SmallVec<[fulfiller::StreamId; 1]>>,
}

impl<DT: DataType> Default for Storage<DT> {
	fn default() -> Self {
		Self { ids: default(), streams: default(), params: default(), requester_params: default(), by_param: default(), open: default() }
	}
}

impl<DT: DataType> Storage<DT> {
	pub fn param_id(&self, params: &DT::Params) -> Option<ParamId> { self.params.id(params) }

	fn request(
		&mut self, entity: Entity, local: requester::RequesterStreamId, local_param: requester::RequesterParamId, params: &DT::Params,
		allowed_tick: DirtyState, costs: &mut fulfiller::CostRequests<DT>,
	) -> ParamId {
		let (param_id, _) = self.params.allocate(params);
		self.requester_params.entry(entity).or_default().insert(local_param, param_id);
		let stream_id = *self.open.entry((param_id, allowed_tick)).or_insert_with(|| {
			let stream_id = self.ids.alloc();
			self.streams.insert(
				stream_id,
				Stream { param_id, allowed_tick, source: None, subscribers: default(), started: false, finished: false },
			);
			self.by_param.get_or_default(param_id).push(stream_id);
			costs.push(fulfiller::RequestArgs { stream_id, param_id, params: params.clone(), allowed_tick });
			stream_id
		});
		self.streams[stream_id].subscribers.push(Subscriber { entity, stream_id: local, param_id: local_param });
		param_id
	}

	/// Once any output arrives, late subscribers need their own stream.
	fn begin_output(&mut self, id: fulfiller::StreamId) -> Option<&mut Stream> {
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

	fn cancel(
		&mut self, entity: Entity, param_id: ParamId, range: CancelRange, nodes: &mut Query<&mut fulfiller::Cancels<DT>>,
	) {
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
					node.push(fulfiller::CancelArgs { param_id, range });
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
	mut storage: ResMut<Storage<DT>>, mut requests: Query<(Entity, &mut requester::Cancels<DT>)>, mut nodes: Query<&mut fulfiller::Cancels<DT>>,
) {
	for (entity, mut column) in &mut requests {
		for requester::CancelArgs { param_id: local, range } in column.drain(..) {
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

fn request<DT: DataType>(
	mut storage: ResMut<Storage<DT>>, mut costs: ResMut<fulfiller::CostRequests<DT>>, mut requests: Query<(Entity, &mut requester::Requests<DT>)>,
) {
	for (entity, mut column) in &mut requests {
		for requester::RequestArgs { stream_id, param_id: local, params, allowed_tick } in column.drain(..) {
			storage.request(entity, stream_id, local, &params, allowed_tick, &mut costs);
		}
	}
}

fn pass<DT: DataType>(
	mut storage: ResMut<Storage<DT>>, mut nodes: Query<(&mut fulfiller::Pushes<DT>, &mut fulfiller::Finishes<DT>)>,
	mut replies: Query<&mut requester::Pushed<DT>>, mut finished: Query<&mut requester::Finished<DT>>,
) {
	for (mut node, mut ends) in &mut nodes {
		for fulfiller::PushArgs { stream_id, dirty_state, data } in node.drain(..) {
			let Some(stream) = storage.begin_output(stream_id) else { continue };
			let Some((last, others)) = stream.subscribers.split_last() else { continue };
			for sub in others {
				if let Ok(mut reply) = replies.get_mut(sub.entity) {
					reply.push(requester::PushArgs { stream_id: sub.stream_id, param_id: sub.param_id, dirty_state, data: data.clone() });
				}
			}
			if let Ok(mut reply) = replies.get_mut(last.entity) {
				reply.push(requester::PushArgs { stream_id: last.stream_id, param_id: last.param_id, dirty_state, data });
			}
		}
		for id in ends.drain(..) {
			let Some(stream) = storage.begin_output(id) else { continue };
			stream.finished = true;
			for sub in &stream.subscribers {
				if let Ok(mut reply) = finished.get_mut(sub.entity) {
					reply.push(requester::FinishArgs { stream_id: sub.stream_id, param_id: sub.param_id });
				}
			}
		}
	}
}

fn dirty<DT: DataType>(
	mut storage: ResMut<Storage<DT>>, mut dirties: Query<&mut fulfiller::Dirties<DT>>, mut failures: Query<(Entity, &mut fulfiller::Failures<DT>)>,
	mut replies: Query<&mut requester::Dirtied<DT>>, mut failed_replies: Query<&mut requester::Failed<DT>>, mut work: DirtyNotifier,
) {
	let storage = &mut *storage;
	for mut node in &mut dirties {
		for fulfiller::DirtyDataArgs { param_id, mut diff } in node.drain(..) {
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
					reply.push(requester::DirtyDataArgs { param_id: sub.param_id, diff });
					work.notify();
				}
			}
		}
	}
	for (source, mut failures) in &mut failures {
		failures.sort_by_key(|args| (args.param_id, args.oldest));
		failures.dedup_by_key(|args| args.param_id);
		for args in failures.drain(..) {
			let param_id = args.param_id;
			let Some(ids) = storage.by_param.get_mut(param_id) else { continue };
			let mut failed_subs: FxHashMap<(Entity, requester::RequesterParamId), DirtyState> = default();
			ids.retain(|&mut id| {
				let stream = &storage.streams[id];
				if stream.source != Some(source) || !args.oldest.is_none_or(|t| stream.allowed_tick > t) {
					return true;
				}
				if !stream.started {
					storage.open.remove(&(param_id, stream.allowed_tick));
				}
				for sub in &stream.subscribers {
					if stream.started
						&& let Ok(mut reply) = replies.get_mut(sub.entity)
					{
						reply.push(requester::DirtyDataArgs { param_id: sub.param_id, diff: None });
						work.notify();
					}
					failed_subs
						.entry((sub.entity, sub.param_id))
						.and_modify(|first| *first = (*first).min(stream.allowed_tick))
						.or_insert(stream.allowed_tick);
				}
				storage.streams.remove(id);
				storage.ids.free(id);
				false
			});
			for ((entity, local), first_failed) in failed_subs {
				let max_kept_below = ids
					.iter()
					.map(|&id| &storage.streams[id])
					.filter(|stream| stream.allowed_tick < first_failed && stream.subscribers.iter().any(|sub| sub.entity == entity && sub.param_id == local))
					.filter_map(|stream| match stream.allowed_tick {
						DirtyState::Dirty(t) => Some(t),
						DirtyState::UpToDate => None,
					})
					.max();
				let oldest = args.oldest.max(max_kept_below);
				if let Ok(mut out) = failed_replies.get_mut(entity) {
					out.push(requester::FailArgs { param_id: local, oldest });
				}
			}
			if ids.is_empty() {
				storage.by_param.remove(param_id);
				storage.params.remove(param_id);
			}
		}
	}
}

fn dispatch<DT: DataType>(
	mut storage: ResMut<Storage<DT>>, mut costs: ResMut<fulfiller::CostRequests<DT>>, mut nodes: Query<(Entity, &mut fulfiller::Costs<DT>)>,
	mut requests: Query<&mut fulfiller::Requests<DT>>,
) {
	for (_, node) in &nodes {
		assert_eq!(node.len(), costs.len(), "expected one cost per stream");
	}
	for (i, request) in costs.drain(..).enumerate() {
		let winner = nodes.iter().filter_map(|(entity, node)| Some((node[i]?, entity))).min_by(|a, b| a.0.total_cmp(&b.0));
		let (_, entity) = winner.unwrap_or_else(|| panic!("No fulfiller of {} can fulfill the request", std::any::type_name::<DT>()));
		if let Some(stream) = storage.streams.get_mut(request.stream_id) {
			stream.source = Some(entity);
		}
		requests.get_mut(entity).unwrap().push(request);
	}
	for (_, mut node) in &mut nodes {
		node.clear();
	}
}

pub trait BileAddStreamingStorage {
	fn add_streaming_storage<DT: DataType>(&mut self) -> &mut Self;
}

impl BileAddStreamingStorage for App {
	fn add_streaming_storage<DT: DataType>(&mut self) -> &mut Self {
		if !self.is_plugin_added::<fulfiller::FulfillerApiPlugin<DT>>() {
			self.add_plugins(fulfiller::FulfillerApiPlugin::<DT>::default());
		}
		if !self.is_plugin_added::<requester::RequesterApiPlugin<DT>>() {
			self.add_plugins(requester::RequesterApiPlugin::<DT>::default());
		}
		self.init_resource::<Storage<DT>>()
			.configure_sets(
				Update,
				(
					requester::DataSet::<DT>::Cancel.before(fulfiller::DataSet::<DT>::Cancel),
					requester::DataSet::<DT>::Request.before(fulfiller::DataSet::<DT>::RequestCosts),
					fulfiller::DataSet::<DT>::PassData.before(requester::DataSet::<DT>::PassData),
				),
			)
			.configure_sets(
				PropagateDirtySchedule,
				fulfiller::DataSet::<DT>::PropagateDirty.before(requester::DataSet::<DT>::PropagateDirty),
			)
			.add_systems(
				Update,
				(
					cancel::<DT>
						.in_set(requester::DataSet::<DT>::Cancel)
						.run_if(|requests: Query<&requester::Cancels<DT>>| requests.iter().any(|r| !r.is_empty())),
					request::<DT>
						.in_set(requester::DataSet::<DT>::Request)
						.run_if(|requests: Query<&requester::Requests<DT>>| requests.iter().any(|r| !r.is_empty())),
					dispatch::<DT>.in_set(fulfiller::DataSet::<DT>::ReturnCosts).run_if(fulfiller::CostRequests::<DT>::pending),
					pass::<DT>.in_set(fulfiller::DataSet::<DT>::PassData).run_if(|nodes: Query<(&fulfiller::Pushes<DT>, &fulfiller::Finishes<DT>)>| {
						nodes.iter().any(|(node, end)| !node.is_empty() || !end.is_empty())
					}),
				),
			)
			.add_systems(
				PropagateDirtySchedule,
				dirty::<DT>
					.in_set(fulfiller::DataSet::<DT>::PropagateDirty)
					.run_if(|dirties: Query<&fulfiller::Dirties<DT>>, failures: Query<&fulfiller::Failures<DT>>| {
						dirties.iter().any(|d| !d.is_empty()) || failures.iter().any(|f| !f.is_empty())
					}),
			)
	}
}
