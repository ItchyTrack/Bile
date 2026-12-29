//! Streaming columns. Each requester sees its own stream and parameter IDs,
//! even when storage shares a single upstream stream between several entities.
use super::{PassDataSet, PropagateDirtySet};
use crate::{ArenaId, DataType, DirtyState, IdMap, ParamId, ParamIdAllocator, PassDataSchedule, PropagateDirtySchedule, cancel_range::CancelRange};
use bevy::{ecs::system::SystemParam, prelude::*};
use smallvec::SmallVec;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct StreamId(pub u64);

impl ArenaId for StreamId {
	#[inline]
	fn from_parts(index: u32, generation: u32) -> Self {
		let gen_bits = generation.max(1) as u64;
		Self((gen_bits << 32) | (index as u64))
	}

	#[inline]
	fn index(self) -> usize { (self.0 as u32) as usize }

	#[inline]
	fn generation(self) -> u32 { (self.0 >> 32) as u32 }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CancelArgs {
	pub param_id: ParamId,
	pub range: CancelRange,
}

pub struct StorageRequestArgs<'a, DT: DataType> {
	pub params: &'a DT::Params,
	pub allowed_tick: DirtyState,
}

/// Invalidations always apply to the current state tick.
pub struct DirtyDataArgs<DT: DataType> {
	pub param_id: ParamId,
	pub diff: Option<DT::Diff>,
}

#[derive(Component)]
pub struct Requests<DT: DataType> {
	pub(super) ids: ParamIdAllocator<DT::Params>,
	pub(super) mapped: IdMap<ParamId, ParamId>,
	pub(super) requests: Vec<(ParamId, DirtyState, StreamId)>,
	pub(super) cancels: Vec<CancelArgs>,
	next_stream: u64,
}

impl<DT: DataType> Default for Requests<DT> {
	fn default() -> Self { Self { ids: default(), mapped: default(), requests: default(), cancels: default(), next_stream: 0 } }
}

impl<DT: DataType> Requests<DT> {
	pub fn id(&self, params: &DT::Params) -> Option<ParamId> { self.ids.id(params) }
	pub fn is_empty(&self) -> bool { self.requests.is_empty() && self.cancels.is_empty() }

	pub fn request(&mut self, request: &StorageRequestArgs<DT>) -> (StreamId, ParamId) {
		let (param_id, _) = self.ids.allocate(request.params);
		let stream_id = StreamId((1_u64 << 32) + self.next_stream);
		self.next_stream += 1;
		self.requests.push((param_id, request.allowed_tick, stream_id));
		(stream_id, param_id)
	}

	pub fn cancel(&mut self, cancels: &[CancelArgs]) {
		// Work withdrawn before submission never reaches storage.
		if !self.requests.is_empty() && !cancels.is_empty() {
			let mut ranges = rustc_hash::FxHashMap::<ParamId, SmallVec<[CancelRange; 1]>>::default();
			for cancel in cancels {
				ranges.entry(cancel.param_id).or_default().push(cancel.range);
			}
			self.requests.retain(|&(id, tick, ..)| !ranges.get(&id).is_some_and(|rs| rs.iter().any(|r| r.contains(tick))));
		}
		for &CancelArgs { param_id, range } in cancels {
			let mapped = if range.is_all() {
				self.ids.remove(param_id);
				self.mapped.remove(param_id)
			} else {
				self.mapped.get(param_id).copied()
			};
			if let Some(param_id) = mapped {
				self.cancels.push(CancelArgs { param_id, range });
			}
		}
	}
}

/// Keep cancellations from despawned requesters without scanning all stored parameters.
#[derive(Resource)]
pub(super) struct Removed<DT: DataType>(pub Vec<(Entity, CancelArgs)>, std::marker::PhantomData<fn() -> DT>);

impl<DT: DataType> Default for Removed<DT> {
	fn default() -> Self { Self(Vec::new(), default()) }
}

pub(super) fn remove<DT: DataType>(event: On<Discard<Requests<DT>>>, nodes: Query<&Requests<DT>>, mut removed: ResMut<Removed<DT>>) {
	let Ok(node) = nodes.get(event.entity) else { return };
	removed.0.extend(node.mapped.iter().map(|(_, &param_id)| (event.entity, CancelArgs { param_id, range: CancelRange::ALL })));
	removed.0.extend(node.cancels.iter().copied().map(|cancel| (event.entity, cancel)));
}

#[derive(SystemParam)]
pub struct Requester<'w, 's, DT: DataType> {
	requests: Query<'w, 's, &'static mut Requests<DT>>,
}

impl<DT: DataType> Requester<'_, '_, DT> {
	pub fn request(&mut self, entity: Entity, requests: &[StorageRequestArgs<DT>]) -> SmallVec<[(StreamId, ParamId); 4]> {
		let mut column = self.requests.get_mut(entity).expect("missing streaming request column");
		requests.iter().map(|request| column.request(request)).collect()
	}

	pub fn cancel(&mut self, entity: Entity, cancels: &[CancelArgs]) {
		self.requests.get_mut(entity).expect("missing streaming request column").cancel(cancels);
	}
}

#[derive(Component)]
pub struct Replies<DT: DataType> {
	pub pushes: Vec<PushArgs<DT>>,
	pub finishes: Vec<FinishArgs>,
	pub dirtied: Vec<DirtyDataArgs<DT>>,
}

impl<DT: DataType> Default for Replies<DT> {
	fn default() -> Self { Self { pushes: default(), finishes: default(), dirtied: default() } }
}

impl<DT: DataType> Replies<DT> {
	pub fn is_empty(&self) -> bool { self.pushes.is_empty() && self.finishes.is_empty() && self.dirtied.is_empty() }
}

pub struct PushArgs<DT: DataType> {
	pub stream_id: StreamId,
	pub param_id: ParamId,
	pub dirty_state: DirtyState,
	pub data: DT::Data,
}

#[derive(Clone, Copy)]
pub struct FinishArgs {
	pub stream_id: StreamId,
	pub param_id: ParamId,
}

pub struct StoragePushArgs<DT: DataType> {
	pub stream_id: StreamId,
	pub dirty_state: DirtyState,
	pub data: DT::Data,
}

pub struct RequestArgs<DT: DataType> {
	pub stream_id: StreamId,
	pub param_id: ParamId,
	pub params: DT::Params,
	pub allowed_tick: DirtyState,
}

#[derive(Component)]
pub struct Fulfiller<DT: DataType> {
	pub costs: Vec<Option<f32>>,
	pub requests: Vec<RequestArgs<DT>>,
	pub cancels: Vec<CancelArgs>,
	pub pushes: Vec<StoragePushArgs<DT>>,
	pub finishes: Vec<StreamId>,
	pub dirtied: Vec<DirtyDataArgs<DT>>,
}

impl<DT: DataType> Default for Fulfiller<DT> {
	fn default() -> Self {
		Self { costs: default(), requests: default(), cancels: default(), pushes: default(), finishes: default(), dirtied: default() }
	}
}

impl<DT: DataType> Clone for RequestArgs<DT> {
	fn clone(&self) -> Self {
		Self { stream_id: self.stream_id, param_id: self.param_id, params: self.params.clone(), allowed_tick: self.allowed_tick }
	}
}

/// Drain invalidations during propagation and completed data after delivery.
pub fn add_requester<DT: DataType, C: Component<Mutability = bevy::ecs::component::Mutable>>(app: &mut App, receive: fn(&mut C, &mut Replies<DT>)) {
	let drain = move |mut nodes: Query<(&mut C, &mut Replies<DT>)>| {
		for (mut node, mut replies) in &mut nodes {
			if !replies.is_empty() {
				receive(&mut node, &mut replies);
			}
		}
	};
	app.register_required_components::<C, Requests<DT>>()
		.register_required_components::<C, Replies<DT>>()
		.add_systems(
			PropagateDirtySchedule,
			drain.in_set(PropagateDirtySet::<DT>::Notify).run_if(|nodes: Query<&Replies<DT>, With<C>>| nodes.iter().any(|r| !r.dirtied.is_empty())),
		)
		.add_systems(
			PassDataSchedule,
			drain.in_set(PassDataSet::<DT>::Notify).run_if(|nodes: Query<&Replies<DT>, With<C>>| nodes.iter().any(|r| !r.is_empty())),
		);
}
