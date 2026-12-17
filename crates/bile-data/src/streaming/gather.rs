use std::marker::PhantomData;

use bevy::{ecs::{resource::IsResource, system::SystemParam}, prelude::*};
use bevy_trait_query::{One, RegisterExt};
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;
use tracy_client::span;

use crate::{DataType, DirtyState, Request, StateTick, cancel_range::in_cancel_range, dyn_system_params::{DynParam, RegisterDynParam}};
use super::api::{CancelArgs, DirtyDataArgs, DynFulfillerParams, DynStorageFulfillerParams, FulfillerAPI, FulfillerParams, StorageFulfillerAPI, StoragePushArgs, StreamId, StreamRequestArgs};

// ============================ Producing API ============================

// A node produces a part of the data
#[bevy_trait_query::queryable]
pub trait ProducingNodeAPI<DT: DataType> {
	fn request(&mut self, requests: &[StreamRequestArgs<DT>]);
	fn cancel(&mut self, cancels: &[CancelArgs<'_, DT>]);
}

// ============================ Gather Fulfiller ============================

pub struct GatherSystemParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> DynParam<FulfillerParams<DT>> for GatherSystemParams<DT> {
	type Param = Query<'static, 'static, (Entity, One<&'static mut dyn ProducingNodeAPI<DT>>)>;
}

// Every node that can is asked and streams its part into the same stream, which is finished when all of them finished
#[derive(Resource)]
pub struct GatherFulfiller<DT: DataType> {
	streams: FxHashMap<DT::Params, FxHashMap<StreamId, (DirtyState, FxHashMap<Entity, bool>)>>, // Params -> Stream -> The allowed tick it was requested with, and its nodes with if they still stream
	free_node_maps: Vec<FxHashMap<Entity, bool>>,
	cancel_nodes_scratch: FxHashSet<Entity>,
}

impl<DT: DataType> Default for GatherFulfiller<DT> {
	fn default() -> Self {
		Self {
			streams: FxHashMap::default(),
			free_node_maps: Vec::new(),
			cancel_nodes_scratch: FxHashSet::default(),
		}
	}
}

impl<DT: DataType> GatherFulfiller<DT> {
	fn is_streaming(&self, source_entity: Entity, stream_id: StreamId, params: &DT::Params) -> bool {
		self.streams.get(params).and_then(|streams| streams.get(&stream_id)?.1.get(&source_entity)).is_some_and(|&streaming| streaming)
	}
	// Returns if the node finished the last part of the stream, or None if it does not stream a part of it
	fn finish(&mut self, source_entity: Entity, stream_id: StreamId, params: &DT::Params) -> Option<bool> {
		let (_, nodes) = self.streams.get_mut(params)?.get_mut(&stream_id)?;
		let streaming = nodes.get_mut(&source_entity).filter(|streaming| **streaming)?;
		*streaming = false;
		Some(!nodes.values().any(|&streaming| streaming))
	}
}

impl<DT: DataType> FulfillerAPI<DT> for GatherFulfiller<DT> {
	fn cost(
		&self,
		fulfiller_params: &mut DynFulfillerParams<DT>,
		requests: &[Request<DT>],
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
		let mut producing_nodes = fulfiller_params.get::<GatherSystemParams<DT>>();
		for req in requests {
			let Some(StreamRequestArgs { stream_id, request }) = req.take() else { continue; };
			let mut nodes = self.free_node_maps.pop().unwrap_or_default();
			nodes.clear();
			for (entity, mut node) in &mut producing_nodes {
				node.request(&[StreamRequestArgs { stream_id, request: request.clone() }]);
				nodes.insert(entity, true);
			}
			self.streams.entry(request.params).or_default().insert(stream_id, (request.allowed_tick, nodes));
		}
	}
	fn cancel(
		&mut self,
		fulfiller_params: &mut DynFulfillerParams<DT>,
		cancels: &[CancelArgs<'_, DT>],
	) {
		let _zone = span!("streaming::GatherFulfiller::cancel");
		let Self { streams: all_streams, free_node_maps, cancel_nodes_scratch } = self;
		let mut producing_nodes = fulfiller_params.get::<GatherSystemParams<DT>>();
		for &CancelArgs { params, latest, oldest } in cancels {
			let Some(streams) = all_streams.get_mut(params) else { continue; };
			cancel_nodes_scratch.clear();
			let mut nodes = std::mem::take(cancel_nodes_scratch);
			streams.retain(|_, (allowed_tick, stream_nodes)| {
				if !in_cancel_range(*allowed_tick, latest, oldest) { return true; }
				nodes.extend(stream_nodes.keys().copied());
				let mut recycled = std::mem::take(stream_nodes);
				recycled.clear();
				free_node_maps.push(recycled);
				false
			});
			if streams.is_empty() { all_streams.remove(params); }
			for entity in nodes.drain() {
				if let Ok((_, mut node)) = producing_nodes.get_mut(entity) {
					node.cancel(&[CancelArgs { params, latest, oldest }]);
				}
			}
			*cancel_nodes_scratch = nodes;
		}
	}
}

// ============================ Data Passer ============================

pub struct GatherPushArgs<'a, DT: DataType> {
	pub source_entity: Entity,
	pub stream_id: StreamId,
	pub params: &'a DT::Params,
	pub dirty_state: DirtyState,
	pub data: DT::Data,
}

pub struct GatherFinishArgs<'a, DT: DataType> {
	pub source_entity: Entity,
	pub stream_id: StreamId,
	pub params: &'a DT::Params,
}

#[derive(SystemParam)]
pub struct DataPasser<'w, 's, DT: DataType> {
	gather: ResMut<'w, GatherFulfiller<DT>>,
	storage: Single<'w, 's, One<&'static mut dyn StorageFulfillerAPI<DT>>, With<IsResource>>,
	storage_params: DynStorageFulfillerParams<'w, 's, DT>,
}

impl<DT: DataType> DataPasser<'_, '_, DT> {
	// Only from a node that was asked for a part of the stream, until it finished its part
	pub fn push(&mut self, pushes: &mut [Option<GatherPushArgs<'_, DT>>]) {
		let _zone = span!("streaming::GatherDataPasser::push");
		for push in pushes {
			let Some(push) = push.take() else { continue; };
			if !self.gather.is_streaming(push.source_entity, push.stream_id, push.params) { continue; }
			self.storage.push(
				&mut self.storage_params,
				&mut [Some(StoragePushArgs {
					stream_id: push.stream_id,
					dirty_state: push.dirty_state,
					data: push.data,
				})],
			);
		}
	}
	// The stream is finished when every node finished its part
	pub fn finish(&mut self, finishes: &[GatherFinishArgs<'_, DT>]) {
		let _zone = span!("streaming::GatherDataPasser::finish");
		for finish in finishes {
			if self.gather.finish(finish.source_entity, finish.stream_id, finish.params) != Some(true) { continue; }
			self.storage.finish(&mut self.storage_params, &[finish.stream_id]);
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
