use std::marker::PhantomData;

use bevy::{ecs::{resource::IsResource, system::SystemParam}, prelude::*};
use bevy_trait_query::One;
use tracy_client::span;

use crate::{DataType, DirtyState, ParamId, dyn_system_params::DynSystemParams};
use super::super::api::{FulfillerAPI, SimpleFulfillerAPI};

// ============================ Fulfiller Ownership ============================

pub struct OwnershipFulfillerParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> Default for OwnershipFulfillerParams<DT> {
	fn default() -> Self { Self(Default::default()) }
}

pub type DynOwnershipFulfillerParams<'w, 's, DT: DataType> = DynSystemParams<'w, 's, OwnershipFulfillerParams<DT>>;

pub struct GainOwnershipArgs<DT: DataType> {
	pub param_id: Option<ParamId>,
	pub params: DT::Params,
	pub dirty_state: DirtyState,
	pub data: Option<DT::Data>,
}

#[bevy_trait_query::queryable]
pub trait OwnershipFulfillerAPI<DT: DataType>: FulfillerAPI<DT> {
	fn lose_ownership(
		&mut self,
		ownership_params: &mut DynOwnershipFulfillerParams<DT>,
		params: &[&DT::Params],
	);
	fn gain_ownership(
		&mut self,
		ownership_params: &mut DynOwnershipFulfillerParams<DT>,
		gains: &mut Vec<GainOwnershipArgs<DT>>,
	);
}

/// [`OwnershipFulfillerAPI`] for nodes that do not need [`DynOwnershipFulfillerParams`].
pub trait SimpleOwnershipFulfillerAPI<DT: DataType>: SimpleFulfillerAPI<DT> {
	fn lose_ownership(&mut self, params: &[&DT::Params]);
	fn gain_ownership(&mut self, gains: &mut Vec<GainOwnershipArgs<DT>>);
}

impl<DT: DataType, T: SimpleOwnershipFulfillerAPI<DT>> OwnershipFulfillerAPI<DT> for T {
	fn lose_ownership(&mut self, _ownership_params: &mut DynOwnershipFulfillerParams<DT>, params: &[&DT::Params]) {
		SimpleOwnershipFulfillerAPI::lose_ownership(self, params);
	}
	fn gain_ownership(&mut self, _ownership_params: &mut DynOwnershipFulfillerParams<DT>, gains: &mut Vec<GainOwnershipArgs<DT>>) {
		SimpleOwnershipFulfillerAPI::gain_ownership(self, gains);
	}
}

// ============================ Storage Transfer ============================

pub struct StorageOwnershipParams<DT: DataType>(PhantomData<DT>);

impl<DT: DataType> Default for StorageOwnershipParams<DT> {
	fn default() -> Self { Self(Default::default()) }
}

pub type DynStorageOwnershipParams<'w, 's, DT: DataType> = DynSystemParams<'w, 's, StorageOwnershipParams<DT>>;

pub struct TransferArgs<DT: DataType> {
	pub to: Entity,
	pub params: DT::Params,
}

#[bevy_trait_query::queryable]
pub trait StorageOwnershipAPI<DT: DataType> {
	fn transfer(
		&mut self,
		storage_params: &mut DynStorageOwnershipParams<DT>,
		transfers: &mut Vec<TransferArgs<DT>>,
	);
}

#[derive(SystemParam)]
pub struct DataTransferer<'w, 's, DT: DataType> {
	storage: Single<'w, 's, One<&'static mut dyn StorageOwnershipAPI<DT>>, With<IsResource>>,
	storage_params: DynStorageOwnershipParams<'w, 's, DT>,
}

impl<DT: DataType> DataTransferer<'_, '_, DT> {
	pub fn transfer(&mut self, transfers: &mut Vec<TransferArgs<DT>>) {
		let _zone = span!("simple::ownership::DataTransferer::transfer");
		self.storage.transfer(&mut self.storage_params, transfers);
	}
}
