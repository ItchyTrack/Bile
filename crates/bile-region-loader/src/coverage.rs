use std::collections::hash_map::Entry;

use bile_tiles::TileKeySet;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::TileClassKey;

/// Tracks pending coverage and the loaded tiles retained until that coverage resolves.
#[derive(Debug, Default)]
pub(crate) struct Coverage {
	pending: TileKeySet<TileClassKey>,
	replacements_by_source: FxHashMap<TileClassKey, FxHashSet<TileClassKey>>,
	sources_by_replacement: FxHashMap<TileClassKey, FxHashSet<TileClassKey>>,
	satisfied_queue: Vec<TileClassKey>,
}

impl Coverage {
	/// Registers coverage that is now wanted. If the tile was previously being retained, reverse
	/// that handoff so its former replacements can be removed once this tile is available again.
	pub(crate) fn set_wanted(&mut self, key: TileClassKey) {
		if self.pending.contains(key) {
			return;
		}
		self.pending.insert(key);

		if let Some(replacements) = self.detach_source(key) {
			for replacement in replacements {
				add_dependency(&mut self.replacements_by_source, &mut self.sources_by_replacement, replacement, key);
			}
		}
		if !self.replacements_by_source.is_empty() {
			self.satisfied_queue.clear();
			self.satisfied_queue.extend(
				self.replacements_by_source
					.keys()
					.copied()
					.filter(|source| source.tile_key.region.intersects(key.tile_key.region)),
			);
			while let Some(source) = self.satisfied_queue.pop() {
				add_dependency(&mut self.replacements_by_source, &mut self.sources_by_replacement, source, key);
			}
		}
	}

	/// Marks wanted coverage as resolved (visible or empty) and passes retained tiles that it now safely replaces.
	pub(crate) fn set_resolved(&mut self, tile_key: TileClassKey, on_removable: impl FnMut(TileClassKey)) {
		self.pending.remove(tile_key);
		self.apply_satisfied(tile_key, on_removable);
	}

	/// Removes a tile from the wanted set and passes tiles whose requests or coverage can now be
	/// removed without opening a hole.
	pub(crate) fn set_unwanted(&mut self, tile_key: TileClassKey, mut on_removable: impl FnMut(TileClassKey)) {
		if self.pending.remove(tile_key) {
			self.apply_satisfied(tile_key, &mut on_removable);
			if !self.replacements_by_source.contains_key(&tile_key) {
				on_removable(tile_key);
			}
			return;
		}

		if self.replacements_by_source.contains_key(&tile_key) {
			return;
		}

		let mut has_replacement = false;
		let replacements_by_source = &mut self.replacements_by_source;
		let sources_by_replacement = &mut self.sources_by_replacement;
		self.pending.for_each_overlapping(tile_key.tile_key.region, |candidate| {
			if candidate != tile_key {
				has_replacement = true;
				add_dependency(replacements_by_source, sources_by_replacement, tile_key, candidate);
			}
		});
		if !has_replacement {
			on_removable(tile_key);
		}
	}

	fn apply_satisfied(&mut self, key: TileClassKey, mut on_removable: impl FnMut(TileClassKey)) {
		if !self.sources_by_replacement.contains_key(&key) {
			return;
		}
		self.satisfied_queue.clear();
		self.satisfied_queue.push(key);

		while let Some(replacement) = self.satisfied_queue.pop() {
			let Some(sources) = self.sources_by_replacement.remove(&replacement) else { continue };
			for source in sources {
				let Entry::Occupied(mut entry) = self.replacements_by_source.entry(source) else { continue };
				entry.get_mut().remove(&replacement);
				if entry.get().is_empty() {
					entry.remove();
					self.satisfied_queue.push(source);
					if !self.pending.contains(source) {
						on_removable(source);
					}
				}
			}
		}
	}

	fn detach_source(&mut self, source: TileClassKey) -> Option<FxHashSet<TileClassKey>> {
		let replacements = self.replacements_by_source.remove(&source)?;
		for replacement in &replacements {
			let Some(sources) = self.sources_by_replacement.get_mut(replacement) else { continue };
			sources.remove(&source);
			if sources.is_empty() {
				self.sources_by_replacement.remove(replacement);
			}
		}
		Some(replacements)
	}
}

fn add_dependency(
	replacements_by_source: &mut FxHashMap<TileClassKey, FxHashSet<TileClassKey>>,
	sources_by_replacement: &mut FxHashMap<TileClassKey, FxHashSet<TileClassKey>>,
	source: TileClassKey,
	replacement: TileClassKey,
) {
	if source == replacement {
		return;
	}
	if replacements_by_source.entry(source).or_default().insert(replacement) {
		sources_by_replacement.entry(replacement).or_default().insert(source);
	}
}
