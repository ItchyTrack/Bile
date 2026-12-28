//! Each requester owns its requests and replies. Each fulfiller writes one cost per
//! shared cost request, then drains the work selected for it by storage.
pub use crate::columns::{CancelArgs, CostArgs, DirtyDataArgs, Requests, StorageRequestArgs};
use crate::{DataType, DirtyState, ParamId, setup::DirtiedTick};
use bevy::{ecs::system::SystemParam, prelude::*};
use smallvec::SmallVec;

impl<DT: DataType> Requests<DT> {
	pub fn request(&mut self, request: StorageRequestArgs<DT>) -> ParamId { self.enqueue(&request, ()) }
}

#[derive(SystemParam)]
pub struct Requester<'w, 's, DT: DataType> {
	requests: Query<'w, 's, &'static mut Requests<DT>>,
}

impl<DT: DataType> Requester<'_, '_, DT> {
	pub fn request(&mut self, entity: Entity, requests: &[StorageRequestArgs<DT>]) -> SmallVec<[ParamId; 1]> {
		let mut column = self.requests.get_mut(entity).expect("missing simple request column");
		requests.iter().map(|request| column.enqueue(request, ())).collect()
	}

	pub fn cancel(&mut self, entity: Entity, cancels: &[CancelArgs]) {
		self.requests.get_mut(entity).expect("missing simple request column").cancel(cancels);
	}
}

#[derive(Component)]
pub struct Replies<DT: DataType> {
	pub passed: Vec<PassDataArgs<DT>>,
	pub dirtied: Vec<DirtyDataArgs<DT>>,
	pub failed: Vec<FailArgs>,
}

impl<DT: DataType> Default for Replies<DT> {
	fn default() -> Self { Self { passed: default(), dirtied: default(), failed: default() } }
}

impl<DT: DataType> Replies<DT> {
	pub fn is_empty(&self) -> bool { self.passed.is_empty() && self.dirtied.is_empty() && self.failed.is_empty() }
}

pub struct PassDataArgs<DT: DataType> {
	pub param_id: ParamId,
	pub dirty_state: DirtyState,
	pub data: DT::Data,
}

pub type StoragePassDataArgs<DT> = PassDataArgs<DT>;
pub type RequestArgs<DT> = CostArgs<DT>;

#[derive(Component)]
pub struct Fulfiller<DT: DataType> {
	pub costs: Vec<Option<f32>>,
	pub requests: Vec<RequestArgs<DT>>,
	pub cancels: Vec<CancelArgs>,
	pub passes: Vec<StoragePassDataArgs<DT>>,
	pub dirtied: Vec<DirtyDataArgs<DT>>,
	pub fails: Vec<FailArgs>,
}

impl<DT: DataType> Default for Fulfiller<DT> {
	fn default() -> Self {
		Self { costs: default(), requests: default(), cancels: default(), passes: default(), dirtied: default(), fails: default() }
	}
}

impl<DT: DataType> Fulfiller<DT> {
	pub fn has_output(&self) -> bool { !self.passes.is_empty() || !self.dirtied.is_empty() || !self.fails.is_empty() }
}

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
