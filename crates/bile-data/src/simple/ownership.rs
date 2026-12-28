//! Data with one owner at a time. The owner is the only fulfiller that accepts requests for the data.
//!
//! To take the data from its owner, a node
//! 1. requests data that is clean for the current tick, so [`DirtyState::Dirty`](crate::DirtyState::Dirty)`{ tick: current_tick + 1 }`.
//!    If the storage does not have it, then the previous owner still passes it.
//! 2. starts to accept requests for the data, and calls [`OwnershipTaker::take`], in the same tick as step 1.
//! 3. waits for the answer to its own request. After that, but not before the next tick, it passes the data to its requesters
//!    and can edit it. If its own request failed then the previous owner could not pass the
//!    data, so the node decides what the data is.
//! 4. cancels its own request.
//!
//! Changing the owner does not change the data, so the new owner does not dirty it before its first edit. If the stored data is
//! from the previous owner, then the storage dirties it once without a diff, so that it is requested from the new owner.

use super::api::{FailArgs, Fulfiller};
use crate::{DataType, ParamId, Pending, StateTick, setup::DirtiedTick};
use bevy::{ecs::system::SystemParam, prelude::*};

/// Requests for the previous owner are dispatched before ownership changes.
/// The new owner cannot bid on its own handoff request.
#[derive(Component)]
pub struct Transfers<DT: DataType> {
	pub taken: Vec<DT::Params>,
	pub lost: Vec<DT::Params>,
	pub tick: Option<DirtiedTick>,
}

impl<DT: DataType> Default for Transfers<DT> {
	fn default() -> Self { Self { taken: default(), lost: default(), tick: default() } }
}

impl<DT: DataType> Transfers<DT> {
	/// Return any work the previous owner can no longer finish to storage for reassignment.
	pub fn apply<I: IntoIterator<Item = ParamId>>(
		&mut self, output: &mut Fulfiller<DT>, pending: &Pending, lose: impl FnOnce(&[DT::Params], DirtiedTick) -> I,
	) {
		self.taken.clear();
		let Some(tick) = self.tick.take() else { return };
		let lost = lose(&self.lost, tick);
		self.lost.clear();
		output.fails.extend(lost.into_iter().map(|param_id| FailArgs { param_id, oldest: Some(tick) }));
		pending.wake();
	}
}

#[derive(SystemParam)]
pub struct OwnershipTaker<'w, 's, DT: DataType> {
	nodes: Query<'w, 's, (Entity, &'static mut Transfers<DT>)>,
	tick: Res<'w, StateTick>,
}

impl<DT: DataType> OwnershipTaker<'_, '_, DT> {
	pub fn take(&mut self, owner: Entity, params: &[DT::Params]) {
		for (entity, mut column) in &mut self.nodes {
			if entity == owner {
				column.taken.extend_from_slice(params);
			} else {
				column.lost.extend_from_slice(params);
				column.tick = Some(self.tick.currently_clean_dirtied_tick());
			}
		}
	}
}
