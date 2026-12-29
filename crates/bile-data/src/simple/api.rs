//! Each requester owns its requests and replies. Each fulfiller writes one cost per
//! shared cost request, then drains the work selected for it by storage.
use crate::{DataType, DirtyState, IdMap, ParamId, ParamIdAllocator, cancel_range::CancelRange, setup::DirtiedTick};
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

/// Invalidations always apply to the current state tick.
pub struct DirtyDataArgs<DT: DataType> {
	pub param_id: ParamId,
	pub diff: Option<DT::Diff>,
}

pub struct CostArgs<DT: DataType> {
	pub param_id: ParamId,
	pub params: DT::Params,
	pub allowed_tick: DirtyState,
}

column!(Cancels<DT>, pub cancels: CancelArgs);
column!(Dirtied<DT>, pub dirtied: DirtyDataArgs<DT>);
column!(Passed<DT>, pub passed: PassDataArgs<DT>);
column!(Failed<DT>, pub failed: FailArgs);

/// Queues requests and installs the requester’s cancellation and reply columns.
#[derive(Component)]
#[require(Cancels<DT>, Dirtied<DT>, Passed<DT>, Failed<DT>)]
pub struct Requests<DT: DataType> {
	pub ids: ParamIdAllocator<DT::Params>,
	pub mapped: IdMap<ParamId, ParamId>,
	pub requests: Vec<(ParamId, DirtyState)>,
}

impl<DT: DataType> Default for Requests<DT> {
	fn default() -> Self { Self { ids: default(), mapped: default(), requests: default() } }
}

impl<DT: DataType> Requests<DT> {
	pub fn id(&self, params: &DT::Params) -> Option<ParamId> { self.ids.id(params) }
	pub fn is_empty(&self) -> bool { self.requests.is_empty() }

	pub fn request(&mut self, request: StorageRequestArgs<DT>) -> ParamId {
		let (param_id, _) = self.ids.allocate(request.params);
		self.requests.push((param_id, request.allowed_tick));
		param_id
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
pub struct Removed<DT: DataType>(pub Vec<(Entity, CancelArgs)>, std::marker::PhantomData<fn() -> DT>);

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

pub struct PassDataArgs<DT: DataType> {
	pub param_id: ParamId,
	pub dirty_state: DirtyState,
	pub data: DT::Data,
}

pub type StoragePassDataArgs<DT> = PassDataArgs<DT>;
pub type RequestArgs<DT> = CostArgs<DT>;

/// Installs the fulfiller columns. Systems query each column directly.
#[derive(Component)]
#[require(FulfillerCosts<DT>, FulfillerRequests<DT>, FulfillerCancels<DT>, Dirties<DT>, Passes<DT>, Failures<DT>)]
pub struct Fulfiller<DT: DataType>(std::marker::PhantomData<fn() -> DT>);

impl<DT: DataType> Default for Fulfiller<DT> {
	fn default() -> Self { Self(default()) }
}

column!(FulfillerCosts<DT>, pub costs: Option<f32>);
column!(FulfillerRequests<DT>, pub requests: RequestArgs<DT>);
column!(FulfillerCancels<DT>, pub cancels: CancelArgs);
column!(Dirties<DT>, pub dirtied: DirtyDataArgs<DT>);
column!(Passes<DT>, pub passes: StoragePassDataArgs<DT>);
column!(Failures<DT>, pub fails: FailArgs);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FailArgs {
	/// Id of the Params for the data.
	pub param_id: ParamId,
	/// The oldest tick that clean data can not be provided for, so data that is [`DirtyState::Dirty`]`{ tick: oldest }` still
	/// can. None if no data can be provided.
	pub oldest: Option<DirtiedTick>,
}

impl FailArgs {
	/// Checks if a request for data with this dirty state fails.
	pub fn fails(&self, dirty_state: DirtyState) -> bool { self.oldest.is_none_or(|tick| dirty_state > DirtyState::Dirty(tick)) }

	/// What fails for one requester, after a fulfiller failed with these args. The requester has the `waiting` requests, and no
	/// other fulfiller can fulfill the `unfulfilled` ones. The oldest `unfulfilled` request of the requester fails, and every
	/// newer request, even if it still has a fulfiller. The older requests do not fail. `None` if nothing fails.
	pub fn for_requester(self, waiting: &[DirtyState], unfulfilled: &[DirtyState]) -> Option<Self> {
		let oldest_unfulfilled = waiting.iter().filter(|dirty_state| unfulfilled.contains(dirty_state)).min()?;
		let oldest = match waiting.iter().filter(|dirty_state| *dirty_state < oldest_unfulfilled).max() {
			Some(&DirtyState::Dirty(tick)) => self.oldest.max(Some(tick)),
			_ => self.oldest,
		};
		Some(Self { oldest, ..self })
	}
}
