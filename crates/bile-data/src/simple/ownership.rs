//! Data with one owner at a time, the only fulfiller that provides it.
//!
//! To take the data from its owner, a node
//! 1. requests it as it is now, as [`DirtyState::Dirty`](crate::DirtyState::Dirty)`{ tick: current_tick + 1 }`. The previous
//!    owner still passes that, if the storage does not have it already.
//! 2. starts to accept requests for it, and calls [`OwnershipTaker::take`] in the same tick.
//! 3. passes the data and edits it from the next tick on, as soon as its own request was answered. If that one
//!    [failed](super::api::RequesterAPI::fail) the previous owner did not have it, so the node decides what the data is.
//!
//! After that it cancels its own request. The data stays the same, so the new owner does not dirty it until it makes the first
//! edit. Only the storage dirties it once without a diff, if the previous owner had passed it, so that what uses it requests it
//! again and the new owner knows of it.

use std::marker::PhantomData;

use bevy::{ecs::system::SystemParam, prelude::*};
use bevy_trait_query::{One, RegisterExt};
use smallvec::SmallVec;
use tracy_client::span;

use crate::{DataType, ParamId, StateTick, dyn_system_params::DynSystemParams};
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
	/// Another node owns the data from the tick `earliest` on. This is called on every other node, also on those that do not
	/// have it.
	///
	/// The node does not take requests for it anymore, and does not dirty it. What was requested before it still passes, at
	/// most as fresh as [`DirtyState::Dirty`](crate::DirtyState::Dirty)`{ tick: earliest }`. Everything newer than that fails.
	///
	/// Returns what of it was requested from the node.
	fn lose_ownership(
		&mut self,
		ownership_params: &mut DynOwnershipFulfillerParams<DT>,
		params: &[DT::Params],
		earliest: u64,
	) -> SmallVec<[ParamId; 4]>;
}

/// [`OwnershipFulfillerAPI`] for nodes that do not need [`DynOwnershipFulfillerParams`].
pub trait SimpleOwnershipFulfillerAPI<DT: DataType>: SimpleFulfillerAPI<DT> {
	fn lose_ownership(&mut self, params: &[DT::Params], earliest: u64) -> SmallVec<[ParamId; 4]>;
}

impl<DT: DataType, T: SimpleOwnershipFulfillerAPI<DT>> OwnershipFulfillerAPI<DT> for T {
	fn lose_ownership(&mut self, _ownership_params: &mut DynOwnershipFulfillerParams<DT>, params: &[DT::Params], earliest: u64) -> SmallVec<[ParamId; 4]> {
		SimpleOwnershipFulfillerAPI::lose_ownership(self, params, earliest)
	}
}

// ============================ Taking ============================

/// Makes a node the owner of data, see the [module](self) for how to use it.
///
/// It tells the other nodes, so a system needs a [`ParamSet`] to use it next to one of them.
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
	/// The `owner` already has to accept requests for the data.
	pub fn take(&mut self, owner: Entity, params: &[DT::Params]) {
		let _zone = span!("simple::OwnershipTaker::take");
		let earliest = self.params.p2().current_tick() + 1;
		let mut lost: SmallVec<[(Entity, SmallVec<[ParamId; 4]>); 4]> = SmallVec::new();
		{
			let (mut nodes, mut ownership_params) = self.params.p0();
			for (entity, mut node) in &mut nodes {
				if entity == owner { continue; }
				let param_ids = node.lose_ownership(&mut ownership_params, params, earliest);
				if !param_ids.is_empty() { lost.push((entity, param_ids)); }
			}
		}
		let mut failer = self.params.p1();
		for (previous_owner, param_ids) in lost {
			let fails: SmallVec<[FailArgs; 4]> = param_ids.into_iter().map(|param_id| FailArgs { param_id, earliest: Some(earliest) }).collect();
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
