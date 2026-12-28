//! Streaming columns. Each requester sees its own stream and parameter IDs,
//! even when storage shares a single upstream stream between several entities.
pub use crate::columns::{CancelArgs, CostArgs, DirtyDataArgs, StorageRequestArgs};
use crate::{ArenaId, DataType, DirtyState, ParamId};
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

pub type Requests<DT> = crate::columns::Requests<DT, StreamId>;

impl<DT: DataType> Requests<DT> {
	pub fn request(&mut self, request: &StorageRequestArgs<DT>) -> (StreamId, ParamId) {
		let stream_id = StreamId((1_u64 << 32) + self.next_stream);
		self.next_stream += 1;
		(stream_id, self.enqueue(request, stream_id))
	}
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

impl<DT: DataType> Fulfiller<DT> {
	pub fn has_output(&self) -> bool { !self.pushes.is_empty() || !self.finishes.is_empty() || !self.dirtied.is_empty() }
}

impl<DT: DataType> Clone for RequestArgs<DT> {
	fn clone(&self) -> Self {
		Self { stream_id: self.stream_id, param_id: self.param_id, params: self.params.clone(), allowed_tick: self.allowed_tick }
	}
}

/// Attach both columns to a requester and drain replies in the same exchange round.
pub fn add_requester<DT: DataType, C: Component<Mutability = bevy::ecs::component::Mutable>>(app: &mut App, receive: fn(&mut C, &mut Replies<DT>)) {
	app.register_required_components::<C, Requests<DT>>().register_required_components::<C, Replies<DT>>().add_systems(
		crate::Exchange,
		(move |mut nodes: Query<(&mut C, &mut Replies<DT>)>| {
			for (mut node, mut replies) in &mut nodes {
				if !replies.is_empty() {
					receive(&mut node, &mut replies);
				}
			}
		})
		.in_set(crate::ExchangeSet::Handle)
		.run_if(|nodes: Query<&Replies<DT>, With<C>>| nodes.iter().any(|r| !r.is_empty())),
	);
}
