use std::marker::PhantomData;

use bevy::{ecs::{resource::IsResource, system::SystemParam}, prelude::*};
use bevy_trait_query::{One, RegisterExt};
use rustc_hash::FxHashMap;
use small_map::FxSmallSet;
use smallvec::SmallVec;
use tracy_client::span;

use crate::{BileDataSchedule, BileDataSystemSet, DataType, DirtyState, ParamId, StateTick, cancel_range::in_cancel_range, dyn_system_params::{DynParam, RegisterDynParam}, id::IdMap, setup::DirtiedTick};
use super::api::{CancelArgs, DirtyDataArgs, DynFulfillerParams, DynStorageFulfillerParams, FulfillerAPI, FulfillerParams, StorageFulfillerAPI, StoragePushArgs, StreamId, CostArgs, RequestArgs};

// ============================ Producing API ============================

// A node produces a part of the data
#[bevy_trait_query::queryable]
pub trait ProducingNodeAPI<DT: DataType> {
	fn request(&mut self, requests: &[RequestArgs<DT>]);
	fn cancel(&mut self, cancels: &[CancelArgs]);
}

// ============================ Gather Fulfiller ============================

pub struct GatherSystemParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> DynParam<FulfillerParams<DT>> for GatherSystemParams<DT> {
	type Param = Query<'static, 'static, (Entity, One<&'static mut dyn ProducingNodeAPI<DT>>)>;
}

struct GatherStream {
	allowed_tick: DirtyState,
	nodes: SmallVec<[(Entity, bool); 4]>,
}

// Every node that can is asked and streams its part into the same stream, which is finished when all of them finished
#[derive(Resource)]
pub struct GatherFulfiller<DT: DataType> {
	streams: FxHashMap<StreamId, GatherStream>,
	by_param: IdMap<ParamId, SmallVec<[StreamId; 1]>>,
	empty_finishes: Vec<(StreamId, ParamId)>,
	_marker: PhantomData<fn() -> DT>,
}

impl<DT: DataType> Default for GatherFulfiller<DT> {
	fn default() -> Self {
		Self {
			streams: FxHashMap::default(),
			by_param: IdMap::default(),
			empty_finishes: Vec::new(),
			_marker: PhantomData,
		}
	}
}

impl<DT: DataType> GatherFulfiller<DT> {
	fn is_streaming(&self, source_entity: Entity, stream_id: StreamId) -> bool {
		self.streams.get(&stream_id).is_some_and(|stream| {
			stream.nodes.iter().any(|&(entity, streaming)| entity == source_entity && streaming)
		})
	}
	// Returns if the node finished the last part of the stream, or None if it does not stream a part of it
	fn finish(&mut self, source_entity: Entity, stream_id: StreamId) -> Option<bool> {
		let stream = self.streams.get_mut(&stream_id)?;
		let (_, streaming) = stream.nodes.iter_mut().find(|(entity, streaming)| *entity == source_entity && *streaming)?;
		*streaming = false;
		Some(stream.nodes.iter().all(|&(_, streaming)| !streaming))
	}
}

impl<DT: DataType> FulfillerAPI<DT> for GatherFulfiller<DT> {
	fn cost(
		&self,
		_fulfiller_params: &mut DynFulfillerParams<DT>,
		requests: &[CostArgs<'_, DT>],
	) -> SmallVec<[Option<f32>; 4]> {
		let _zone = span!("streaming::GatherFulfiller::cost");
		smallvec::smallvec![Some(1.0); requests.len()]
	}
	fn request(
		&mut self,
		fulfiller_params: &mut DynFulfillerParams<DT>,
		requests: &mut Vec<RequestArgs<DT>>,
	) {
		let _zone = span!("streaming::GatherFulfiller::request");
		if requests.is_empty() { return; }
		let mut producing_nodes = fulfiller_params.get::<GatherSystemParams<DT>>();
		let mut entities: SmallVec<[Entity; 8]> = SmallVec::new();
		for (entity, mut node) in &mut producing_nodes {
			node.request(requests);
			entities.push(entity);
		}
		for RequestArgs { stream_id, param_id, allowed_tick, .. } in requests.drain(..) {
			let nodes = entities.iter().map(|&entity| (entity, true)).collect();
			self.streams.insert(stream_id, GatherStream {
				allowed_tick,
				nodes,
			});
			self.by_param.get_or_default(param_id).push(stream_id);
			if entities.is_empty() {
				self.empty_finishes.push((stream_id, param_id));
			}
		}
	}
	fn cancel(
		&mut self,
		fulfiller_params: &mut DynFulfillerParams<DT>,
		cancels: &[CancelArgs],
	) {
		let _zone = span!("streaming::GatherFulfiller::cancel");
		let Self { streams, by_param, .. } = self;
		let mut deliveries: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
		let mut cancel_nodes: FxSmallSet<8, Entity> = FxSmallSet::default();
		for (cancel_idx, &CancelArgs { param_id, latest, oldest }) in cancels.iter().enumerate() {
			let Some(param_streams) = by_param.get_mut(param_id) else { continue; };
			cancel_nodes.clear();
			param_streams.retain(|&mut stream_id| {
				let Some(stream) = streams.get(&stream_id) else { return false; };
				if !in_cancel_range(stream.allowed_tick, latest, oldest) { return true; }
				let stream = streams.remove(&stream_id).expect("stream just checked");
				for (entity, _) in stream.nodes {
					if cancel_nodes.insert(entity) {
						deliveries.push((entity, cancel_idx));
					}
				}
				false
			});
			if param_streams.is_empty() {
				by_param.remove(param_id);
			}
		}
		if deliveries.is_empty() { return; }
		deliveries.sort_unstable_by_key(|&(entity, idx)| (entity, idx));
		let mut producing_nodes = fulfiller_params.get::<GatherSystemParams<DT>>();
		let mut node_cancels: SmallVec<[CancelArgs; 8]> = SmallVec::new();
		for group in deliveries.chunk_by(|a, b| a.0 == b.0) {
			let entity = group[0].0;
			let Ok((_, mut node)) = producing_nodes.get_mut(entity) else { continue; };
			node_cancels.clear();
			node_cancels.extend(group.iter().map(|&(_, idx)| cancels[idx]));
			node.cancel(&node_cancels);
		}
	}
}

// ============================ Data Passer ============================

#[derive(SystemParam)]
pub struct DataPasser<'w, 's, DT: DataType> {
	gather: ResMut<'w, GatherFulfiller<DT>>,
	storage: Single<'w, 's, One<&'static mut dyn StorageFulfillerAPI<DT>>, With<IsResource>>,
	storage_params: DynStorageFulfillerParams<'w, 's, DT>,
}

impl<DT: DataType> DataPasser<'_, '_, DT> {
	// Only from a node that was asked for a part of the stream, until it finished its part
	pub fn push(&mut self, source_entity: Entity, pushes: &mut Vec<StoragePushArgs<DT>>) {
		let _zone = span!("streaming::GatherDataPasser::push");
		pushes.retain(|push| self.gather.is_streaming(source_entity, push.stream_id));
		if !pushes.is_empty() {
			self.storage.push(&mut self.storage_params, pushes);
		}
	}
	// The stream is finished when every node finished its part
	pub fn finish(&mut self, source_entity: Entity, finishes: &[StreamId]) {
		let _zone = span!("streaming::GatherDataPasser::finish");
		let mut stream_ids: SmallVec<[StreamId; 8]> = SmallVec::with_capacity(finishes.len());
		for &stream_id in finishes {
			if self.gather.finish(source_entity, stream_id) == Some(true) {
				stream_ids.push(stream_id);
			}
		}
		if !stream_ids.is_empty() {
			self.storage.finish(&mut self.storage_params, &stream_ids);
		}
	}
}

// ============================ Data Dirtier ============================

#[derive(SystemParam)]
pub struct DataDirtier<'w, 's, DT: DataType> {
	bile_state_tick: Res<'w, StateTick>,
	storage: Single<'w, 's, One<&'static mut dyn StorageFulfillerAPI<DT>>, With<IsResource>>,
	storage_params: DynStorageFulfillerParams<'w, 's, DT>,
}

impl<DT: DataType> DataDirtier<'_, '_, DT> {
	// The tick a leaf source dirties with, a node that passes on a dirty uses the tick it got
	pub fn dirtied_tick(&self) -> DirtiedTick {
		self.bile_state_tick.dirtied_tick()
	}
	pub fn mark_dirty(&mut self, dirtied: &[DirtyDataArgs<'_, DT>]) {
		let _zone = span!("streaming::GatherDataDirtier::mark_dirty");
		self.storage.dirty_data(&mut self.storage_params, dirtied);
	}
}

fn finish_empty_gather_streams<DT: DataType>(
	mut gather: ResMut<GatherFulfiller<DT>>,
	mut storage: Single<One<&'static mut dyn StorageFulfillerAPI<DT>>, With<IsResource>>,
	mut storage_params: DynStorageFulfillerParams<DT>,
) {
	let pending = std::mem::take(&mut gather.empty_finishes);
	if pending.is_empty() { return; }
	let mut stream_ids: SmallVec<[StreamId; 8]> = SmallVec::with_capacity(pending.len());
	for (stream_id, param_id) in pending {
		if gather.streams.remove(&stream_id).is_some() {
			if let Some(param_streams) = gather.by_param.get_mut(param_id) {
				param_streams.retain(|&mut id| id != stream_id);
				if param_streams.is_empty() {
					gather.by_param.remove(param_id);
				}
			}
			stream_ids.push(stream_id);
		}
	}
	if !stream_ids.is_empty() {
		storage.finish(&mut storage_params, &stream_ids);
	}
}

pub trait BileRegisterGather {
	fn register_gather<DT: DataType>(&mut self) -> &mut Self;
	fn register_producer_gather<DT, C>(&mut self) -> &mut Self
	where DT: DataType, C: Component + ProducingNodeAPI<DT>;
}

impl BileRegisterGather for App {
	fn register_gather<DT: DataType>(&mut self) -> &mut Self {
		if self.world().contains_resource::<GatherFulfiller<DT>>() {
			return self;
		}
		self.init_resource::<GatherFulfiller<DT>>()
			.register_component_as::<dyn FulfillerAPI<DT>, GatherFulfiller<DT>>()
			.register_dyn_param::<FulfillerParams<DT>, GatherSystemParams<DT>>()
			.add_systems(BileDataSchedule, finish_empty_gather_streams::<DT>.in_set(BileDataSystemSet::PassData))
	}

	fn register_producer_gather<DT, C>(&mut self) -> &mut Self
	where DT: DataType, C: Component + ProducingNodeAPI<DT>,
	{
		self.register_gather::<DT>()
			.register_component_as::<dyn ProducingNodeAPI<DT>, C>()
	}
}
