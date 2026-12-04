use std::{
	hash::{Hash, Hasher},
	marker::PhantomData,
	sync::{Arc, Mutex, atomic::{AtomicU64, Ordering}},
};

use bevy::prelude::*;
use bile_data::{
	DirtyState,
	async_compute::{AsyncQueryParams, DuringFuture, DuringQuery, QuerySource, mark_query_source_registered},
	dyn_system_params::{DynParam, DynSystemParams, RegisterDynParam},
};

static NEXT_ASSET_UPLOAD_ID: AtomicU64 = AtomicU64::new(0);

/// One-shot asset upload payload for [`AddAsset<A>`].
pub struct AssetUpload<A: Asset> {
	id: u64,
	asset: Arc<Mutex<Option<A>>>,
}

impl<A: Asset> Clone for AssetUpload<A> {
	fn clone(&self) -> Self {
		Self { id: self.id, asset: self.asset.clone() }
	}
}

impl<A: Asset> PartialEq for AssetUpload<A> {
	fn eq(&self, other: &Self) -> bool {
		self.id == other.id
	}
}

impl<A: Asset> Eq for AssetUpload<A> {}

impl<A: Asset> Hash for AssetUpload<A> {
	fn hash<H: Hasher>(&self, state: &mut H) {
		self.id.hash(state);
	}
}

impl<A: Asset> AssetUpload<A> {
	pub fn new(asset: A) -> Self {
		Self {
			id: NEXT_ASSET_UPLOAD_ID.fetch_add(1, Ordering::Relaxed),
			asset: Arc::new(Mutex::new(Some(asset))),
		}
	}
}

/// Custom [`QuerySource`] that adds an [`Asset`] to [`Assets<A>`] on the main thread
/// and returns its [`Handle<A>`] to a task using [`During<AddAsset<A>>`](bile_data::async_compute::During).
pub struct AddAsset<A: Asset>(PhantomData<fn() -> A>);

struct AddAssetDynParam<A: Asset>(PhantomData<fn() -> A>);

impl<A: Asset> DynParam<AsyncQueryParams> for AddAssetDynParam<A> {
	type Param = ResMut<'static, Assets<A>>;
}

impl<A: Asset> QuerySource for AddAsset<A> {
	type Params = AssetUpload<A>;
	type Output = Handle<A>;

	fn register_and_spawn_slot(app: &mut App) -> Entity {
		if mark_query_source_registered::<AddAsset<A>>(app) {
			app.register_dyn_param::<AsyncQueryParams, AddAssetDynParam<A>>();
		}
		Entity::PLACEHOLDER
	}

	fn acquire(
		dyn_params: &mut DynSystemParams<AsyncQueryParams>,
		_slot: Entity,
		params: &Self::Params,
		_allowed_tick: DirtyState,
	) -> Option<(Self::Output, DirtyState)> {
		let asset = params.asset.lock().unwrap().take()?;
		let mut assets = dyn_params.get::<AddAssetDynParam<A>>();
		Some((assets.add(asset), DirtyState::UpToDate))
	}

	fn release(
		_dyn_params: &mut DynSystemParams<AsyncQueryParams>,
		_slot: Entity,
		_params: &Self::Params,
		_allowed_tick: DirtyState,
	) {}

	fn drain_dirtied(_dyn_params: &mut DynSystemParams<AsyncQueryParams>, _slot: Entity) -> Vec<(Self::Params, u64)> {
		Vec::new()
	}

	fn drain_completed(
		_dyn_params: &mut DynSystemParams<AsyncQueryParams>,
		_slot: Entity,
	) -> Vec<(Self::Params, DirtyState, Self::Output)> {
		Vec::new()
	}
}

pub trait AddAssetQueryExt<A: Asset> {
	fn add(&self, asset: A) -> DuringFuture<AddAsset<A>>;
}

impl<A: Asset> AddAssetQueryExt<A> for DuringQuery<AddAsset<A>> {
	fn add(&self, asset: A) -> DuringFuture<AddAsset<A>> {
		self.query(AssetUpload::new(asset))
	}
}
