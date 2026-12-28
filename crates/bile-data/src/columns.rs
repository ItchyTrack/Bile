//! Requester-local handles. Storage owns the mapping from parameters to shared work.
//! Keeping commands ordered makes request/cancel/request in one round unambiguous.

use crate::{DataType, DirtyState, ParamId, ParamIdAllocator, cancel_range::CancelRange, setup::DirtiedTick};
use bevy::prelude::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CancelArgs {
	pub param_id: ParamId,
	pub range: CancelRange,
}

pub struct StorageRequestArgs<'a, DT: DataType> {
	pub params: &'a DT::Params,
	pub allowed_tick: DirtyState,
}

/// A source normally uses the current tick. Forward the original tick for a
/// delayed invalidation or ownership change so older snapshots stay valid.
pub struct DirtyDataArgs<DT: DataType> {
	pub param_id: ParamId,
	pub dirtied_tick: DirtiedTick,
	pub diff: Option<DT::Diff>,
}

pub struct CostArgs<DT: DataType> {
	pub param_id: ParamId,
	pub params: DT::Params,
	pub allowed_tick: DirtyState,
}

pub(crate) enum Command<DT: DataType, S> {
	Request(CostArgs<DT>, S),
	Cancel(DT::Params, CancelRange),
}

#[derive(Component)]
pub struct Requests<DT: DataType, S: Send + Sync + 'static = ()> {
	ids: ParamIdAllocator<DT::Params>,
	pub(crate) queue: Vec<Command<DT, S>>,
	pub(crate) next_stream: u64,
}

impl<DT: DataType, S: Send + Sync + 'static> Default for Requests<DT, S> {
	fn default() -> Self { Self { ids: default(), queue: default(), next_stream: default() } }
}

impl<DT: DataType, S: Send + Sync + 'static> Requests<DT, S> {
	pub fn id(&self, params: &DT::Params) -> Option<ParamId> { self.ids.id(params) }

	pub fn is_empty(&self) -> bool { self.queue.is_empty() }

	pub(crate) fn enqueue(&mut self, request: &StorageRequestArgs<DT>, stream: S) -> ParamId {
		let (param_id, _) = self.ids.allocate(request.params);
		self.queue.push(Command::Request(CostArgs { param_id, params: request.params.clone(), allowed_tick: request.allowed_tick }, stream));
		param_id
	}

	pub fn cancel(&mut self, cancels: &[CancelArgs]) {
		for &CancelArgs { param_id, range } in cancels {
			let params = if range.is_all() { self.ids.remove(param_id) } else { self.ids.get(param_id).cloned() };
			if let Some(params) = params {
				self.queue.push(Command::Cancel(params, range));
			}
		}
	}
}
