//! Streaming columns. Each requester sees its own stream and parameter IDs,
//! even when storage shares a single upstream stream between several entities.
use crate::{ArenaId, DataType, DirtyState, IdMap, ParamId, ParamIdAllocator, cancel_range::CancelRange};
use bevy::prelude::*;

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

column!(Cancels<DT>, pub cancels: CancelArgs);
column!(Dirtied<DT>, pub dirtied: DirtyDataArgs<DT>);
column!(Pushed<DT>, pub pushes: PushArgs<DT>);
column!(Finished<DT>, pub finishes: FinishArgs);

/// Queues requests and installs the requester’s cancellation and reply columns.
#[derive(Component)]
#[require(Cancels<DT>, Dirtied<DT>, Pushed<DT>, Finished<DT>)]
pub struct Requests<DT: DataType> {
	pub ids: ParamIdAllocator<DT::Params>,
	pub mapped: IdMap<ParamId, ParamId>,
	pub requests: Vec<(ParamId, DirtyState, StreamId)>,
	next_stream: u64,
}

impl<DT: DataType> Default for Requests<DT> {
	fn default() -> Self { Self { ids: default(), mapped: default(), requests: default(), next_stream: 0 } }
}

impl<DT: DataType> Requests<DT> {
	pub fn id(&self, params: &DT::Params) -> Option<ParamId> { self.ids.id(params) }
	pub fn is_empty(&self) -> bool { self.requests.is_empty() }

	pub fn request(&mut self, request: &StorageRequestArgs<DT>) -> (StreamId, ParamId) {
		let (param_id, _) = self.ids.allocate(request.params);
		let stream_id = StreamId((1_u64 << 32) + self.next_stream);
		self.next_stream += 1;
		self.requests.push((param_id, request.allowed_tick, stream_id));
		(stream_id, param_id)
	}

	/// Cancel previously submitted work. Requesters omit work withdrawn before submission.
	pub fn cancel(&mut self, output: &mut Cancels<DT>, cancels: &[CancelArgs]) {
		for &CancelArgs { param_id, range } in cancels {
			let mapped = if range.is_all() {
				self.ids.remove(param_id);
				self.mapped.remove(param_id)
			} else {
				self.mapped.get(param_id).copied()
			};
			if let Some(param_id) = mapped {
				output.cancels.push(CancelArgs { param_id, range });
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

pub(super) fn remove<DT: DataType>(
	event: On<Discard<Requests<DT>>>, mut nodes: Query<(&Requests<DT>, Option<&mut Cancels<DT>>)>, mut removed: ResMut<Removed<DT>>,
) {
	let Ok((node, cancels)) = nodes.get_mut(event.entity) else { return };
	removed.0.extend(node.mapped.iter().map(|(_, &param_id)| (event.entity, CancelArgs { param_id, range: CancelRange::ALL })));
	if let Some(mut cancels) = cancels {
		removed.0.extend(cancels.cancels.drain(..).filter(|cancel| cancel.range.is_all()).map(|cancel| (event.entity, cancel)));
	}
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

/// Installs the fulfiller columns. Systems query each column directly.
#[derive(Component)]
#[require(FulfillerCosts<DT>, FulfillerRequests<DT>, FulfillerCancels<DT>, Dirties<DT>, Pushes<DT>, Finishes<DT>)]
pub struct Fulfiller<DT: DataType>(std::marker::PhantomData<fn() -> DT>);

impl<DT: DataType> Default for Fulfiller<DT> {
	fn default() -> Self { Self(default()) }
}

column!(FulfillerCosts<DT>, pub costs: Option<f32>);
column!(FulfillerRequests<DT>, pub requests: RequestArgs<DT>);
column!(FulfillerCancels<DT>, pub cancels: CancelArgs);
column!(Dirties<DT>, pub dirtied: DirtyDataArgs<DT>);
column!(Pushes<DT>, pub pushes: StoragePushArgs<DT>);
column!(Finishes<DT>, pub finishes: StreamId);

impl<DT: DataType> Clone for RequestArgs<DT> {
	fn clone(&self) -> Self {
		Self { stream_id: self.stream_id, param_id: self.param_id, params: self.params.clone(), allowed_tick: self.allowed_tick }
	}
}
