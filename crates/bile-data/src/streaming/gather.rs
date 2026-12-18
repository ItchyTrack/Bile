use std::marker::PhantomData;

use bevy::{ecs::{resource::IsResource, system::SystemParam}, prelude::*};
use bevy_trait_query::{One, RegisterExt};
use rustc_hash::FxHashMap;
use small_map::FxSmallSet;
use smallvec::SmallVec;
use tracy_client::span;

use crate::{CostArgs, DataType, DirtyState, ParamId, StateTick, cancel_range::in_cancel_range, dyn_system_params::{DynParam, RegisterDynParam}};
use super::api::{CancelArgs, DirtyDataArgs, DynFulfillerParams, DynStorageFulfillerParams, FulfillerAPI, FulfillerParams, StorageFulfillerAPI, StoragePushArgs, StreamId, StreamRequestArgs};

// ============================ Producing API ============================

// A node produces a part of the data
#[bevy_trait_query::queryable]
pub trait ProducingNodeAPI<DT: DataType> {
	fn request(&mut self, requests: &[StreamRequestArgs<DT>]);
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
	by_param: FxHashMap<ParamId, SmallVec<[StreamId; 1]>>,
	_marker: PhantomData<fn() -> DT>,
}

impl<DT: DataType> Default for GatherFulfiller<DT> {
	fn default() -> Self {
		Self {
			streams: FxHashMap::default(),
			by_param: FxHashMap::default(),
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
		fulfiller_params: &mut DynFulfillerParams<DT>,
		requests: &[CostArgs<'_, DT>],
	) -> SmallVec<[Option<f32>; 4]> {
		let _zone = span!("streaming::GatherFulfiller::cost");
		let cost = (!fulfiller_params.get::<GatherSystemParams<DT>>().is_empty()).then_some(1.0);
		smallvec::smallvec![cost; requests.len()]
	}
	fn request(
		&mut self,
		fulfiller_params: &mut DynFulfillerParams<DT>,
		requests: &mut [Option<StreamRequestArgs<DT>>],
	) {
		let _zone = span!("streaming::GatherFulfiller::request");
		let mut batch: SmallVec<[StreamRequestArgs<DT>; 8]> = SmallVec::new();
		for req in requests {
			let Some(req) = req.take() else { continue; };
			batch.push(req);
		}
		if batch.is_empty() { return; }
		let mut producing_nodes = fulfiller_params.get::<GatherSystemParams<DT>>();
		let mut entities: SmallVec<[Entity; 8]> = SmallVec::new();
		for (entity, mut node) in &mut producing_nodes {
			node.request(&batch);
			entities.push(entity);
		}
		for StreamRequestArgs { stream_id, param_id, allowed_tick, .. } in batch {
			let nodes = entities.iter().map(|&entity| (entity, true)).collect();
			self.streams.insert(stream_id, GatherStream {
				allowed_tick,
				nodes,
			});
			self.by_param.entry(param_id).or_default().push(stream_id);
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
			let Some(param_streams) = by_param.get_mut(&param_id) else { continue; };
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
				by_param.remove(&param_id);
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

pub struct GatherPushArgs<DT: DataType> {
	pub source_entity: Entity,
	pub stream_id: StreamId,
	pub dirty_state: DirtyState,
	pub data: DT::Data,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GatherFinishArgs {
	pub source_entity: Entity,
	pub stream_id: StreamId,
}

#[derive(SystemParam)]
pub struct DataPasser<'w, 's, DT: DataType> {
	gather: ResMut<'w, GatherFulfiller<DT>>,
	storage: Single<'w, 's, One<&'static mut dyn StorageFulfillerAPI<DT>>, With<IsResource>>,
	storage_params: DynStorageFulfillerParams<'w, 's, DT>,
}

impl<DT: DataType> DataPasser<'_, '_, DT> {
	// Only from a node that was asked for a part of the stream, until it finished its part
	pub fn push(&mut self, pushes: &mut [Option<GatherPushArgs<DT>>]) {
		let _zone = span!("streaming::GatherDataPasser::push");
		let mut batch: SmallVec<[Option<StoragePushArgs<DT>>; 8]> = SmallVec::with_capacity(pushes.len());
		for push in pushes {
			let Some(push) = push.take() else { continue; };
			if !self.gather.is_streaming(push.source_entity, push.stream_id) { continue; }
			batch.push(Some(StoragePushArgs {
				stream_id: push.stream_id,
				dirty_state: push.dirty_state,
				data: push.data,
			}));
		}
		if !batch.is_empty() {
			self.storage.push(&mut self.storage_params, &mut batch);
		}
	}
	// The stream is finished when every node finished its part
	pub fn finish(&mut self, finishes: &[GatherFinishArgs]) {
		let _zone = span!("streaming::GatherDataPasser::finish");
		let mut stream_ids: SmallVec<[StreamId; 8]> = SmallVec::with_capacity(finishes.len());
		for finish in finishes {
			if self.gather.finish(finish.source_entity, finish.stream_id) == Some(true) {
				stream_ids.push(finish.stream_id);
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
	pub fn current_tick(&self) -> u64 {
		self.bile_state_tick.current_tick()
	}
	pub fn mark_dirty(&mut self, dirtied: &[DirtyDataArgs<'_, DT>]) {
		let _zone = span!("streaming::GatherDataDirtier::mark_dirty");
		self.storage.dirty_data(&mut self.storage_params, dirtied);
	}
}

pub trait BileRegisterGather {
	fn register_producer_gather<DT, C>(&mut self) -> &mut Self
	where DT: DataType, C: Component + ProducingNodeAPI<DT>;
}

impl BileRegisterGather for App {
	fn register_producer_gather<DT, C>(&mut self) -> &mut Self
	where DT: DataType, C: Component + ProducingNodeAPI<DT>,
	{
		self.init_resource::<GatherFulfiller<DT>>()
			.register_component_as::<dyn ProducingNodeAPI<DT>, C>()
			.register_component_as::<dyn FulfillerAPI<DT>, GatherFulfiller<DT>>()
			.register_dyn_param::<FulfillerParams<DT>, GatherSystemParams<DT>>()
	}
}
