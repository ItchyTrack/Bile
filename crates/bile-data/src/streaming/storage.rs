use bevy::prelude::*;
use rustc_hash::FxHashMap;
use small_map::FxSmallSet;
use smallvec::SmallVec;

use super::{fulfiller_api as fulfiller, requester_api as requester};
use crate::{
	DataType,
	DirtyState,
	IdAllocator,
	IdMap,
	ParamId,
	ParamIdAllocator,
	PropagateDirtySchedule,
	cancel_range::for_each_unheld_range,
	setup::DirtiedTick,
};

struct Subscriber {
	entity: Entity,
	requester_stream_id: requester::RequesterStreamId,
	requester_param_id: requester::RequesterParamId,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StreamState {
	Open,
	Started,
	Finished,
}

struct Stream {
	param_id: ParamId,
	allowed_tick: DirtyState,
	fulfiller: Option<Entity>,
	subscribers: SmallVec<[Subscriber; 2]>,
	state: StreamState,
}

/// A stream can be shared until its first push or finish. Storage keeps no data.
#[derive(Resource)]
pub struct Storage<DT: DataType> {
	stream_ids: IdAllocator<fulfiller::StreamId>,
	streams: IdMap<fulfiller::StreamId, Stream>,
	param_ids: ParamIdAllocator<DT::Params>,
	requester_params: FxHashMap<Entity, IdMap<requester::RequesterParamId, ParamId>>,
	streams_by_param: IdMap<ParamId, SmallVec<[fulfiller::StreamId; 1]>>,
}

impl<DT: DataType> Default for Storage<DT> {
	fn default() -> Self {
		Self { stream_ids: default(), streams: default(), param_ids: default(), requester_params: default(), streams_by_param: default() }
	}
}

impl<DT: DataType> Storage<DT> {
	pub fn param_id(&self, params: &DT::Params) -> Option<ParamId> { self.param_ids.id(params) }

	/// Once any output arrives, late subscribers need their own stream.
	fn begin_output(&mut self, stream_id: fulfiller::StreamId) -> Option<&mut Stream> {
		let stream = self.streams.get_mut(stream_id)?;
		if stream.state == StreamState::Finished {
			return None;
		}
		stream.state = StreamState::Started;
		Some(stream)
	}
}

fn cancel<DT: DataType>(
	mut storage: ResMut<Storage<DT>>,
	mut requester_cancels: Query<(Entity, &mut requester::Cancels<DT>)>,
	mut fulfiller_cancels: Query<&mut fulfiller::Cancels<DT>>,
) {
	let storage = &mut *storage;
	for (requester, mut cancels) in &mut requester_cancels {
		for requester::CancelArgs { param_id: requester_param_id, range } in cancels.drain(..) {
			let Some(requester_map) = storage.requester_params.get_mut(&requester) else { continue };
			let param_id = if range.is_all() { requester_map.remove(requester_param_id) } else { requester_map.get(requester_param_id).copied() };
			if requester_map.is_empty() {
				storage.requester_params.remove(&requester);
			}
			let Some(param_id) = param_id else { continue };
			let Some(stream_ids) = storage.streams_by_param.get_mut(param_id) else { continue };
			let mut cancelled_ticks = SmallVec::<[DirtyState; 4]>::new();
			stream_ids.retain(|&mut stream_id| {
				let stream = &mut storage.streams[stream_id];
				if !range.contains(stream.allowed_tick) {
					return true;
				}
				stream.subscribers.retain(|subscriber| subscriber.entity != requester);
				if !stream.subscribers.is_empty() {
					return true;
				}
				cancelled_ticks.push(stream.allowed_tick);
				storage.streams.remove(stream_id);
				storage.stream_ids.free(stream_id);
				false
			});
			if cancelled_ticks.is_empty() {
				continue;
			}
			let held_ticks = stream_ids.iter().map(|&stream_id| storage.streams[stream_id].allowed_tick);
			for_each_unheld_range(held_ticks, range, |sub_range| {
				if cancelled_ticks.iter().any(|&tick| sub_range.contains(tick)) {
					for mut out_cancels in &mut fulfiller_cancels {
						out_cancels.push(fulfiller::CancelArgs { param_id, range: sub_range });
					}
				}
			});
			if stream_ids.is_empty() {
				storage.streams_by_param.remove(param_id);
				storage.param_ids.remove(param_id);
			}
		}
	}
}

fn request<DT: DataType>(
	mut storage: ResMut<Storage<DT>>,
	mut cost_requests: ResMut<fulfiller::CostRequests<DT>>,
	mut requester_requests: Query<(Entity, &mut requester::Requests<DT>)>,
) {
	let storage = &mut *storage;
	for (requester, mut requests) in &mut requester_requests {
		for requester::RequestArgs { stream_id: requester_stream_id, param_id: requester_param_id, params, allowed_tick } in requests.drain(..) {
			let (param_id, _) = storage.param_ids.allocate(&params);
			storage.requester_params.entry(requester).or_default().insert(requester_param_id, param_id);
			let stream_ids = storage.streams_by_param.get_or_default(param_id);
			let existing_stream_id = stream_ids.iter().copied().find(|&stream_id| {
				let stream = &storage.streams[stream_id];
				stream.state == StreamState::Open && stream.allowed_tick == allowed_tick
			});
			let stream_id = match existing_stream_id {
				Some(stream_id) => stream_id,
				None => {
					let stream_id = storage.stream_ids.alloc();
					storage.streams.insert(
						stream_id,
						Stream { param_id, allowed_tick, fulfiller: None, subscribers: default(), state: StreamState::Open },
					);
					stream_ids.push(stream_id);
					cost_requests.push(fulfiller::RequestArgs { stream_id, param_id, params, allowed_tick });
					stream_id
				}
			};
			storage.streams[stream_id].subscribers.push(Subscriber { entity: requester, requester_stream_id, requester_param_id });
		}
	}
}

fn pass<DT: DataType>(
	mut storage: ResMut<Storage<DT>>,
	mut fulfillers: Query<(&mut fulfiller::Pushes<DT>, &mut fulfiller::Finishes<DT>)>,
	mut requester_pushed: Query<&mut requester::Pushed<DT>>,
	mut requester_finished: Query<&mut requester::Finished<DT>>,
) {
	for (mut pushes, mut finishes) in &mut fulfillers {
		for fulfiller::PushArgs { stream_id, dirty_state, data } in pushes.drain(..) {
			let Some(stream) = storage.begin_output(stream_id) else { continue };
			let Some((last, others)) = stream.subscribers.split_last() else { continue };
			for subscriber in others {
				if let Ok(mut pushed) = requester_pushed.get_mut(subscriber.entity) {
					pushed.push(requester::PushArgs {
						stream_id: subscriber.requester_stream_id,
						param_id: subscriber.requester_param_id,
						dirty_state,
						data: data.clone(),
					});
				}
			}
			if let Ok(mut pushed) = requester_pushed.get_mut(last.entity) {
				pushed.push(requester::PushArgs {
					stream_id: last.requester_stream_id,
					param_id: last.requester_param_id,
					dirty_state,
					data,
				});
			}
		}
		for stream_id in finishes.drain(..) {
			let Some(stream) = storage.begin_output(stream_id) else { continue };
			stream.state = StreamState::Finished;
			for subscriber in &stream.subscribers {
				if let Ok(mut finished) = requester_finished.get_mut(subscriber.entity) {
					finished.push(requester::FinishArgs { stream_id: subscriber.requester_stream_id, param_id: subscriber.requester_param_id });
				}
			}
		}
	}
}

fn dirty<DT: DataType>(
	mut storage: ResMut<Storage<DT>>,
	mut fulfiller_dirties: Query<&mut fulfiller::Dirties<DT>>,
	mut fulfiller_failures: Query<(Entity, &mut fulfiller::Failures<DT>)>,
	mut requester_dirtied: Query<&mut requester::Dirtied<DT>>,
	mut requester_failed: Query<&mut requester::Failed<DT>>,
) {
	let storage = &mut *storage;
	for mut dirties in &mut fulfiller_dirties {
		for fulfiller::DirtyDataArgs { param_id, mut diff } in dirties.drain(..) {
			let Some(stream_ids) = storage.streams_by_param.get(param_id) else { continue };
			let mut seen = FxSmallSet::<4, Entity>::default();
			let mut subscribers = stream_ids
				.iter()
				.map(|&stream_id| &storage.streams[stream_id])
				.filter(|stream| stream.state != StreamState::Open)
				.flat_map(|stream| &stream.subscribers)
				.filter(|subscriber| seen.insert(subscriber.entity))
				.peekable();
			while let Some(subscriber) = subscribers.next() {
				if let Ok(mut dirtied) = requester_dirtied.get_mut(subscriber.entity) {
					let diff = if subscribers.peek().is_none() { diff.take() } else { diff.clone() };
					dirtied.push(requester::DirtyDataArgs { param_id: subscriber.requester_param_id, diff });
				}
			}
		}
	}
	let mut failed_subscribers: FxHashMap<(Entity, requester::RequesterParamId), (DirtyState, Option<DirtiedTick>)> = default();
	for (fulfiller, mut failures) in &mut fulfiller_failures {
		failures.sort_by_key(|failure| (failure.param_id, failure.oldest));
		failures.dedup_by_key(|failure| failure.param_id);
		for failure in failures.drain(..) {
			let param_id = failure.param_id;
			let Some(stream_ids) = storage.streams_by_param.get_mut(param_id) else { continue };
			stream_ids.retain(|&mut stream_id| {
				let stream = &storage.streams[stream_id];
				if stream.fulfiller != Some(fulfiller) || !failure.oldest.is_none_or(|t| stream.allowed_tick > t) {
					return true;
				}
				for subscriber in &stream.subscribers {
					if stream.state != StreamState::Open && let Ok(mut dirtied) = requester_dirtied.get_mut(subscriber.entity)
					{
						dirtied.push(requester::DirtyDataArgs { param_id: subscriber.requester_param_id, diff: None });
					}
					failed_subscribers
						.entry((subscriber.entity, subscriber.requester_param_id))
						.and_modify(|(first, _)| *first = (*first).min(stream.allowed_tick))
						.or_insert((stream.allowed_tick, None));
				}
				storage.streams.remove(stream_id);
				storage.stream_ids.free(stream_id);
				false
			});
			for &stream_id in stream_ids.iter() {
				let stream = &storage.streams[stream_id];
				let DirtyState::Dirty(tick) = stream.allowed_tick else { continue };
				for subscriber in &stream.subscribers {
					if let Some((first_failed, max_kept_below)) = failed_subscribers.get_mut(&(subscriber.entity, subscriber.requester_param_id))
						&& stream.allowed_tick < *first_failed
					{
						*max_kept_below = (*max_kept_below).max(Some(tick));
					}
				}
			}
			for ((requester, requester_param_id), (_, max_kept_below)) in failed_subscribers.drain() {
				let oldest = failure.oldest.max(max_kept_below);
				if let Ok(mut failed) = requester_failed.get_mut(requester) {
					failed.push(requester::FailArgs { param_id: requester_param_id, oldest });
				}
			}
			if stream_ids.is_empty() {
				storage.streams_by_param.remove(param_id);
				storage.param_ids.remove(param_id);
			}
		}
	}
}

fn dispatch<DT: DataType>(
	mut storage: ResMut<Storage<DT>>,
	mut cost_requests: ResMut<fulfiller::CostRequests<DT>>,
	mut fulfiller_costs: Query<(Entity, &mut fulfiller::Costs<DT>)>,
	mut fulfiller_requests: Query<&mut fulfiller::Requests<DT>>,
) {
	for (_, costs) in &fulfiller_costs {
		assert_eq!(costs.len(), cost_requests.len(), "expected one cost per stream");
	}
	for (i, cost_request) in cost_requests.drain(..).enumerate() {
		let winner = fulfiller_costs.iter().filter_map(|(fulfiller, costs)| Some((costs[i]?, fulfiller))).min_by(|a, b| a.0.total_cmp(&b.0));
		let (_, fulfiller) = winner.unwrap_or_else(|| panic!("No fulfiller of {} can fulfill the request", std::any::type_name::<DT>()));
		if let Some(stream) = storage.streams.get_mut(cost_request.stream_id) {
			stream.fulfiller = Some(fulfiller);
		}
		fulfiller_requests.get_mut(fulfiller).unwrap().push(cost_request);
	}
	for (_, mut costs) in &mut fulfiller_costs {
		costs.clear();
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
						.run_if(|requester_cancels: Query<&requester::Cancels<DT>>| requester_cancels.iter().any(|c| !c.is_empty())),
					request::<DT>
						.in_set(requester::DataSet::<DT>::Request)
						.run_if(|requester_requests: Query<&requester::Requests<DT>>| requester_requests.iter().any(|r| !r.is_empty())),
					dispatch::<DT>.in_set(fulfiller::DataSet::<DT>::ReturnCosts).run_if(fulfiller::CostRequests::<DT>::pending),
					pass::<DT>
						.in_set(fulfiller::DataSet::<DT>::PassData)
						.run_if(|fulfillers: Query<(&fulfiller::Pushes<DT>, &fulfiller::Finishes<DT>)>| {
							fulfillers.iter().any(|(pushes, finishes)| !pushes.is_empty() || !finishes.is_empty())
						}),
				),
			)
			.add_systems(
				PropagateDirtySchedule,
				dirty::<DT>
					.in_set(fulfiller::DataSet::<DT>::PropagateDirty)
					.run_if(|fulfiller_dirties: Query<&fulfiller::Dirties<DT>>, fulfiller_failures: Query<&fulfiller::Failures<DT>>| {
						fulfiller_dirties.iter().any(|d| !d.is_empty()) || fulfiller_failures.iter().any(|f| !f.is_empty())
					}),
			)
	}
}
