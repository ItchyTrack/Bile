use bevy::{ecs::component::ComponentId, prelude::*};
use bile_math::NonZeroRegion;
use bile_scene::NodeBounds;
use bile_tiles::{TileInstances, TileKey};
use smallvec::SmallVec;

use crate::lod_bands::{for_each_tile_in_bands, has_duplicate_bands, run_over_diff, LodBand};
use crate::tile_lifecycle::{TileLifecycle, TileResolution};
use crate::TileClassKey;

#[derive(Debug)]
pub struct RegionLoader {
	tile_size: u32,
	bands: Vec<LodBand>,
	new_bands: Option<Vec<LodBand>>,
	pub(crate) tiles: TileLifecycle,
	acquire: Vec<TileClassKey>,
	release: Vec<TileClassKey>,
}

impl RegionLoader {
	pub fn new(tile_size: u32) -> Self {
		assert!(tile_size > 0, "tile_size must be nonzero");
		Self { tile_size, bands: Vec::new(), new_bands: None, tiles: default(), acquire: Vec::new(), release: Vec::new() }
	}

	pub fn tile_size(&self) -> u32 { self.tile_size }
	pub fn lod_tile_size(&self, lod: u8) -> u32 { self.tile_size << lod }

	pub fn regions(&self) -> &[LodBand] { &self.bands }
	pub fn pending_regions(&self) -> Option<&[LodBand]> { self.new_bands.as_deref() }
	pub fn has_pending_regions(&self) -> bool { self.new_bands.is_some() }

	pub fn set_regions(&mut self, bands: Vec<LodBand>) {
		assert!(!has_duplicate_bands(&bands), "a RegionLoader can have at most one band per class and lod");
		if self.new_bands.as_ref().unwrap_or(&self.bands) == &bands {
			return;
		}
		self.new_bands = Some(bands);
	}

	pub fn update(&mut self, tile_instances: &mut TileInstances, node_bounds: &NodeBounds) {
		let Some(new_bands) = self.new_bands.take() else { return };
		let mut added = Vec::new();
		let mut removed = Vec::new();
		run_over_diff(&self.bands, &new_bands, self.tile_size, node_bounds, |key, is_added| {
			if is_added { added.push(key); } else { removed.push(key); }
		});
		self.bands = new_bands;
		self.apply_delta(tile_instances, &added, &removed);
	}

	pub fn tile_class_ready(&mut self, tile_instances: &mut TileInstances, tile_key: TileKey, class: ComponentId, tile_entity: Entity) {
		self.tile_classes_ready(tile_instances, &[(tile_key, class, tile_entity)]);
	}

	pub fn tile_classes_ready(&mut self, tile_instances: &mut TileInstances, ready: &[(TileKey, ComponentId, Entity)]) {
		if ready.is_empty() {
			return;
		}
		let resolved: SmallVec<[(TileClassKey, Entity); 16]> = ready.iter()
			.map(|&(tile_key, class, tile_entity)| (TileClassKey { tile_key, class }, tile_entity))
			.collect();
		self.tiles.resolve(&resolved, |key| {
			tile_instances.remove_class(key.tile_key, key.class);
		});
	}

	pub fn region_updated(&mut self, tile_instances: &mut TileInstances, node_bounds: &NodeBounds, region: NonZeroRegion) {
		self.regions_updated(tile_instances, node_bounds, &[region]);
	}

	pub fn regions_updated(&mut self, tile_instances: &mut TileInstances, node_bounds: &NodeBounds, regions: &[NonZeroRegion]) {
		if regions.is_empty() {
			return;
		}
		self.update(tile_instances, node_bounds);
		let mut added = Vec::new();
		for &region in regions {
			for_each_tile_in_bands(&self.bands, self.tile_size, region, node_bounds, |key| {
				if !self.tiles.contains_desired(key) {
					added.push(key);
				}
			});
		}
		if regions.len() > 1 && added.len() > 1 {
			added.sort_by_key(|key| {
				let min = key.tile_key.region.min();
				(key.tile_key.lod, min.x, min.y, min.z, key.class.index())
			});
			added.dedup();
		}
		let mut removed = Vec::new();
		self.tiles.desired_in_areas(regions, &mut removed);
		removed.retain(|key| !node_bounds.overlapping(key.tile_key.region));
		self.apply_delta(tile_instances, &added, &removed);
	}

	pub fn clear(&mut self, tile_instances: &mut TileInstances) {
		for (key, _) in self.tiles.entries() {
			tile_instances.remove_class(key.tile_key, key.class);
		}
		self.tiles.clear();
		self.bands.clear();
		self.new_bands = None;
	}

	pub(crate) fn drain_marker_updates(&mut self) -> impl Iterator<Item = (Entity, bool)> + '_ {
		self.tiles.drain_marker_updates()
	}

	pub fn loaded_tiles(&self) -> impl Iterator<Item = (TileClassKey, Entity)> + '_ {
		self.tiles.entries().filter_map(|(key, resolution)| match resolution {
			TileResolution::Loaded(entity) => Some((key, entity)),
			TileResolution::Requested => None,
		})
	}
	pub fn pending_tiles(&self) -> impl Iterator<Item = TileClassKey> + '_ {
		self.tiles.entries().filter_map(|(key, resolution)| resolution.is_requested().then_some(key))
	}
	pub fn is_loaded(&self, key: TileClassKey) -> bool {
		matches!(self.tiles.resolution(key), Some(TileResolution::Loaded(_)))
	}
	pub fn is_desired(&self, key: TileClassKey) -> bool { self.tiles.contains_desired(key) }
	pub fn desired_count(&self) -> usize { self.tiles.desired_len() }

	fn apply_delta(&mut self, tile_instances: &mut TileInstances, added: &[TileClassKey], removed: &[TileClassKey]) {
		if added.is_empty() && removed.is_empty() {
			return;
		}
		self.tiles.apply_delta(added, removed, &mut self.acquire, &mut self.release);
		for key in self.release.drain(..) {
			tile_instances.remove_class(key.tile_key, key.class);
		}
		for key in self.acquire.drain(..) {
			tile_instances.add_class(key.tile_key, key.class);
		}
	}
}
