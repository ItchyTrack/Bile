//! Data with one owner at a time. The owner is the only fulfiller that accepts requests for the data.
//!
//! Ownership only defines the take step before [`BileDataSystemSet::PropagateDirty`] via [`OwnershipSet<DT>`]
//! and the [`Take<DT>`] column recording which parameters were taken and at what tick. How a source reacts to losing
//! ownership (for example, failing outstanding requests after [`OwnershipSet<DT>`] and before `PropagateDirty`) is up to
//! the implementation.

use std::marker::PhantomData;

use crate::{BileDataSchedule, BileDataSystemSet, DataType, setup::DirtiedTick};
use bevy::prelude::*;

/// Single marker set for systems that take ownership of `DT` before `PropagateDirty`.
///
/// Systems reacting to [`Take<DT>`] order `.after(OwnershipSet::<DT>::default())`.
#[derive(SystemSet)]
pub struct OwnershipSet<DT: DataType>(PhantomData<fn() -> DT>);

impl<DT: DataType> Default for OwnershipSet<DT> {
	fn default() -> Self { Self(PhantomData) }
}
impl<DT: DataType> Copy for OwnershipSet<DT> {}
impl<DT: DataType> Clone for OwnershipSet<DT> {
	fn clone(&self) -> Self { *self }
}
impl<DT: DataType> PartialEq for OwnershipSet<DT> {
	fn eq(&self, _: &Self) -> bool { true }
}
impl<DT: DataType> Eq for OwnershipSet<DT> {}
impl<DT: DataType> std::hash::Hash for OwnershipSet<DT> {
	fn hash<H: std::hash::Hasher>(&self, _: &mut H) {}
}
impl<DT: DataType> std::fmt::Debug for OwnershipSet<DT> {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(std::any::type_name::<Self>()) }
}

/// Order [`OwnershipSet<DT>`] before [`BileDataSystemSet::PropagateDirty`]. Safe to call multiple times.
pub fn configure<DT: DataType>(app: &mut App) {
	app.configure_sets(BileDataSchedule, OwnershipSet::<DT>::default().before(BileDataSystemSet::PropagateDirty));
}

/// Parameters taken from this fulfiller, each with the tick at which ownership transferred.
#[derive(Component)]
pub struct Take<DT: DataType> {
	pub entries: Vec<(DT::Params, DirtiedTick)>,
}

impl<DT: DataType> Default for Take<DT> {
	fn default() -> Self { Self { entries: default() } }
}

impl<DT: DataType> Take<DT> {
	pub fn is_empty(&self) -> bool { self.entries.is_empty() }
}
