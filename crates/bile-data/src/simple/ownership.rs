//! Data with one owner at a time. The owner is the only fulfiller that accepts requests for the data.
//!
//! To take the data from its owner, a node
//! 1. requests data that is clean for the current tick, so [`DirtyState::Dirty`](crate::DirtyState::Dirty)`{ tick: current_tick + 1 }`.
//!    If the storage does not have it, then the previous owner still passes it.
//! 2. starts to accept requests for the data, and calls [`OwnershipTaker::take`], in the same tick as step 1.
//! 3. waits for the answer to its own request. After that, but not before the next tick, it passes the data to its requesters
//!    and can edit it. If its own request [failed](super::api::RequesterAPI::fail) then the previous owner could not pass the
//!    data, so the node decides what the data is.
//! 4. cancels its own request.
//!
//! Changing the owner does not change the data, so the new owner does not dirty it before its first edit. If the stored data is
//! from the previous owner, then the storage dirties it once without a diff, so that it is requested from the new owner.

use std::marker::PhantomData;

use bevy::{ecs::system::SystemParam, prelude::*};
use bevy_trait_query::{One, RegisterExt};
use smallvec::SmallVec;
use tracy_client::span;

use crate::{DataType, ParamId, StateTick, dyn_system_params::DynSystemParams, setup::DirtiedTick};
use super::api::{DataFailer, FailArgs, FulfillerAPI, SimpleFulfillerAPI};

// ============================ Owner ============================

/// The tag struct used to define [`DynOwnershipFulfillerParams`]
pub struct OwnershipFulfillerParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> Default for OwnershipFulfillerParams<DT> {
	fn default() -> Self { Self(Default::default()) }
}

/// The [`DynSystemParams`] that the [`OwnershipFulfillerAPI`] impl needs.
pub type DynOwnershipFulfillerParams<'w, 's, DT: DataType> = DynSystemParams<'w, 's, OwnershipFulfillerParams<DT>>;

/// A fulfiller that other nodes can take data from.
#[bevy_trait_query::queryable]
pub trait OwnershipFulfillerAPI<DT: DataType>: FulfillerAPI<DT> {
	/// Another node owns the data from `tick` on, which is the next tick. This is called on every node except for the new owner,
	/// also if the node does not have the data.
	///
	/// The node immediately stops accepting requests for the data, and does not dirty it anymore. It still passes the data for
	/// the requests that it already has, at most as fresh as [`DirtyState::Dirty`](crate::DirtyState::Dirty)`{ tick }`.
	///
	/// Returns the [`ParamId`]s of the lost data that is requested from the node, also of data that it already passed. The
	/// [`OwnershipTaker`] then fails the requests for data that is newer than that.
	fn lose_ownership(
		&mut self,
		ownership_params: &mut DynOwnershipFulfillerParams<DT>,
		params: &[DT::Params],
		tick: DirtiedTick,
	) -> SmallVec<[ParamId; 4]>;
}

/// [`OwnershipFulfillerAPI`] for nodes that do not need [`DynOwnershipFulfillerParams`].
pub trait SimpleOwnershipFulfillerAPI<DT: DataType>: SimpleFulfillerAPI<DT> {
	fn lose_ownership(&mut self, params: &[DT::Params], tick: DirtiedTick) -> SmallVec<[ParamId; 4]>;
}

impl<DT: DataType, T: SimpleOwnershipFulfillerAPI<DT>> OwnershipFulfillerAPI<DT> for T {
	fn lose_ownership(&mut self, _ownership_params: &mut DynOwnershipFulfillerParams<DT>, params: &[DT::Params], tick: DirtiedTick) -> SmallVec<[ParamId; 4]> {
		SimpleOwnershipFulfillerAPI::lose_ownership(self, params, tick)
	}
}

// ============================ Taking ============================

/// Makes a node the owner of data, see the [module](self) for how to use it.
///
/// It accesses the storage and all owners, fulfillers and requesters of the data. A system that also accesses one of these
/// needs a [`ParamSet`].
#[derive(SystemParam)]
pub struct OwnershipTaker<'w, 's, DT: DataType> {
	params: ParamSet<'w, 's, (
		(
			Query<'static, 'static, (Entity, One<&'static mut dyn OwnershipFulfillerAPI<DT>>)>,
			DynOwnershipFulfillerParams<'static, 'static, DT>,
		),
		DataFailer<'static, 'static, DT>,
		Res<'static, StateTick>,
	)>,
}

impl<DT: DataType> OwnershipTaker<'_, '_, DT> {
	/// The new `owner` must already accept requests for the data.
	pub fn take(&mut self, owner: Entity, params: &[DT::Params]) {
		let _zone = span!("simple::OwnershipTaker::take");
		let tick = self.params.p2().currently_clean_dirtied_tick();
		let mut lost: SmallVec<[(Entity, SmallVec<[ParamId; 4]>); 4]> = SmallVec::new();
		{
			let (mut nodes, mut ownership_params) = self.params.p0();
			for (entity, mut node) in &mut nodes {
				if entity == owner { continue; }
				let param_ids = node.lose_ownership(&mut ownership_params, params, tick);
				if !param_ids.is_empty() { lost.push((entity, param_ids)); }
			}
		}
		let mut failer = self.params.p1();
		for (previous_owner, param_ids) in lost {
			let fails: SmallVec<[FailArgs; 4]> = param_ids.into_iter().map(|param_id| FailArgs { param_id, oldest: Some(tick) }).collect();
			failer.fail(previous_owner, &fails);
		}
	}
}

pub trait BileRegisterOwnershipFulfiller {
	fn register_ownership_fulfiller<DT, C>(&mut self) -> &mut Self
	where DT: DataType, C: Component + OwnershipFulfillerAPI<DT>;
}

impl BileRegisterOwnershipFulfiller for App {
	fn register_ownership_fulfiller<DT, C>(&mut self) -> &mut Self
	where DT: DataType, C: Component + OwnershipFulfillerAPI<DT>,
	{
		self.register_component_as::<dyn FulfillerAPI<DT>, C>()
			.register_component_as::<dyn OwnershipFulfillerAPI<DT>, C>()
	}
}
