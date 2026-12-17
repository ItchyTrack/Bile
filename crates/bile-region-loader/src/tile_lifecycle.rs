use std::collections::hash_map::Entry;

use bevy::prelude::*;
use bile_math::NonZeroRegion;
use bile_tiles::TileIndex;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::{coverage::Coverage, TileClassKey};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TileResolution {
	Requested,
	Loaded(Entity),
}

impl TileResolution {
	pub(crate) fn is_requested(&self) -> bool { matches!(self, Self::Requested) }
}

#[derive(Debug, Default)]
pub(crate) struct TileLifecycle {
	desired: FxHashSet<TileClassKey>,
	desired_index: TileIndex<TileClassKey>,
	entries: FxHashMap<TileClassKey, TileResolution>,
	loaded_entity_counts: FxHashMap<Entity, u32>,
	marker_updates: FxHashMap<Entity, bool>,
	coverage: Coverage,
}

impl TileLifecycle {
	/// Applies one complete desired-set change using caller-owned output buffers. Releases are
	/// finalized only after every added key is registered, so an early addition cannot release a
	/// key added later in the same batch.
	pub(crate) fn apply_delta(
		&mut self,
		added: &[TileClassKey],
		removed: &[TileClassKey],
		acquire: &mut Vec<TileClassKey>,
		release: &mut Vec<TileClassKey>,
	) {
		acquire.clear();
		release.clear();

		for &key in added {
			if !self.desired.insert(key) {
				panic!("Dont add already desired tiles.");
			}
			if let Entry::Vacant(entry) = self.entries.entry(key) {
				entry.insert(TileResolution::Requested);
				acquire.push(key);
			}
		}
		if !added.is_empty() {
			self.desired_index.insert_batch(added.iter().copied());
		}

		// Establish all pending coverage before resolved reactivations satisfy dependencies. This
		// makes the entire added slice visible to coverage before it can emit a release candidate.
		if !added.is_empty() {
			self.coverage.set_wanted(added);
			let mut reactivated = SmallVec::<[TileClassKey; 16]>::new();
			for &key in added {
				if !self.entries[&key].is_requested() {
					reactivated.push(key);
				}
			}
			if !reactivated.is_empty() {
				self.coverage.set_resolved(&reactivated, |released| release.push(released));
			}
		}

		let mut removed_desired = SmallVec::<[TileClassKey; 16]>::new();
		let mut unwanted = SmallVec::<[TileClassKey; 16]>::new();
		for &key in removed {
			if !self.desired.remove(&key) {
				continue;
			}
			removed_desired.push(key);
			if self.entries.contains_key(&key) {
				unwanted.push(key);
			}
		}
		if !removed_desired.is_empty() {
			self.desired_index.remove_batch(removed_desired);
		}
		if !unwanted.is_empty() {
			self.coverage.set_unwanted(&unwanted, |released| release.push(released));
		}

		self.remove_releasable(release);
	}

	pub(crate) fn resolve(
		&mut self,
		resolved: &[(TileClassKey, Entity)],
		mut on_release: impl FnMut(TileClassKey),
	) {
		let mut newly_resolved = SmallVec::<[TileClassKey; 16]>::new();
		for &(key, tile_entity) in resolved {
			let Some(resolution) = self.entries.get_mut(&key) else { continue };
			if !resolution.is_requested() {
				continue;
			}
			*resolution = TileResolution::Loaded(tile_entity);
			Self::update_loaded_entity(&mut self.loaded_entity_counts, &mut self.marker_updates, tile_entity, true);
			newly_resolved.push(key);
		}
		if newly_resolved.is_empty() {
			return;
		}

		let desired = &self.desired;
		let entries = &mut self.entries;
		let loaded_entity_counts = &mut self.loaded_entity_counts;
		let marker_updates = &mut self.marker_updates;
		let mut release = |candidate: TileClassKey| {
			if !desired.contains(&candidate) {
				if let Some(removed) = entries.remove(&candidate) {
					if let TileResolution::Loaded(entity) = removed {
						Self::update_loaded_entity(loaded_entity_counts, marker_updates, entity, false);
					}
					on_release(candidate);
				}
			}
		};
		self.coverage.set_resolved(&newly_resolved, &mut release);
		let mut unwanted = SmallVec::<[TileClassKey; 8]>::new();
		for &key in &newly_resolved {
			if !desired.contains(&key) {
				unwanted.push(key);
			}
		}
		if !unwanted.is_empty() {
			self.coverage.set_unwanted(&unwanted, &mut release);
		}
	}

	pub(crate) fn contains_desired(&self, key: TileClassKey) -> bool { self.desired.contains(&key) }
	pub(crate) fn desired_len(&self) -> usize { self.desired.len() }
	pub(crate) fn entries(&self) -> impl Iterator<Item = (TileClassKey, TileResolution)> + '_ {
		self.entries.iter().map(|(&key, &resolution)| (key, resolution))
	}
	pub(crate) fn resolution(&self, key: TileClassKey) -> Option<TileResolution> { self.entries.get(&key).copied() }

	pub(crate) fn desired_in_area(&self, region: NonZeroRegion, out: &mut Vec<TileClassKey>) {
		out.clear();
		self.desired_index.for_each_overlapping(region, |key| out.push(key));
	}

	pub(crate) fn clear(&mut self) {
		for (entity, _) in self.loaded_entity_counts.drain() {
			self.marker_updates.insert(entity, false);
		}
		self.desired.clear();
		self.desired_index = default();
		self.entries.clear();
		self.coverage = default();
	}

	pub(crate) fn drain_marker_updates(&mut self) -> impl Iterator<Item = (Entity, bool)> + '_ {
		self.marker_updates.drain()
	}

	fn remove_releasable(&mut self, tile_keys: &mut Vec<TileClassKey>) {
		tile_keys.sort_by_key(|key| {
			let min = key.tile_key.region.min();
			(key.tile_key.lod, min.x, min.y, min.z, key.class.index())
		});
		tile_keys.dedup();
		tile_keys.retain(|key| {
			if self.desired.contains(key) {
				return false;
			}
			let Some(removed) = self.entries.remove(key) else {
				return false;
			};
			if let TileResolution::Loaded(entity) = removed {
				Self::update_loaded_entity(&mut self.loaded_entity_counts, &mut self.marker_updates, entity, false);
			}
			true
		});
	}

	fn update_loaded_entity(
		counts: &mut FxHashMap<Entity, u32>,
		marker_updates: &mut FxHashMap<Entity, bool>,
		entity: Entity,
		loaded: bool,
	) {
		if loaded {
			let count = counts.entry(entity).or_insert(0);
			*count += 1;
			if *count == 1 {
				marker_updates.insert(entity, true);
			}
		} else {
			let Entry::Occupied(mut entry) = counts.entry(entity) else { return };
			if *entry.get() <= 1 {
				entry.remove();
				marker_updates.insert(entity, false);
			} else {
				*entry.get_mut() -= 1;
			}
		}
	}
}
