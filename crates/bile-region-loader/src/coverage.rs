use std::collections::hash_map::Entry;

use bile_tiles::TileKeySet;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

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
	/// Registers coverage that is now wanted. If any tile was previously being retained, reverse
	/// that handoff so its former replacements can be removed once this tile is available again.
	pub(crate) fn set_wanted(&mut self, keys: &[TileClassKey]) {
		if keys.is_empty() {
			return;
		}
		let mut newly_pending = SmallVec::<[TileClassKey; 16]>::new();
		self.pending.insert_batch_into(keys.iter().copied(), &mut newly_pending);
		if newly_pending.is_empty() {
			return;
		}

		for &key in &newly_pending {
			if let Some(replacements) = self.detach_source(key) {
				for replacement in replacements {
					add_dependency(&mut self.replacements_by_source, &mut self.sources_by_replacement, replacement, key);
				}
			}
		}
		if !self.replacements_by_source.is_empty() {
			self.satisfied_queue.clear();
			self.satisfied_queue.extend(self.replacements_by_source.keys().copied());
			for source in self.satisfied_queue.drain(..) {
				for &key in &newly_pending {
					if source.tile_key.region.intersects(key.tile_key.region) {
						add_dependency(&mut self.replacements_by_source, &mut self.sources_by_replacement, source, key);
					}
				}
			}
		}
	}

	/// Marks wanted coverage as resolved (visible or empty) and passes retained tiles that it now safely replaces.
	pub(crate) fn set_resolved(&mut self, keys: &[TileClassKey], on_removable: impl FnMut(TileClassKey)) {
		if keys.is_empty() {
			return;
		}
		self.pending.remove_batch(keys.iter().copied());
		self.apply_satisfied(keys.iter().copied(), on_removable);
	}

	/// Removes tiles from the wanted set and passes tiles whose requests or coverage can now be
	/// removed without opening a hole.
	pub(crate) fn set_unwanted(&mut self, keys: &[TileClassKey], mut on_removable: impl FnMut(TileClassKey)) {
		if keys.is_empty() {
			return;
		}
		let mut removed_pending = SmallVec::<[TileClassKey; 16]>::new();
		let mut non_pending = SmallVec::<[TileClassKey; 16]>::new();
		for &key in keys {
			if self.pending.contains(key) {
				removed_pending.push(key);
			} else {
				non_pending.push(key);
			}
		}
		if !removed_pending.is_empty() {
			self.pending.remove_batch(removed_pending.iter().copied());
			self.apply_satisfied(removed_pending.iter().copied(), &mut on_removable);
			for &key in &removed_pending {
				if !self.replacements_by_source.contains_key(&key) {
					on_removable(key);
				}
			}
		}

		for &key in &non_pending {
			if self.replacements_by_source.contains_key(&key) {
				continue;
			}
			let mut has_replacement = false;
			let replacements_by_source = &mut self.replacements_by_source;
			let sources_by_replacement = &mut self.sources_by_replacement;
			self.pending.for_each_overlapping(key.tile_key.region, |candidate| {
				if candidate != key {
					has_replacement = true;
					add_dependency(replacements_by_source, sources_by_replacement, key, candidate);
				}
			});
			if !has_replacement {
				on_removable(key);
			}
		}
	}

	fn apply_satisfied(&mut self, keys: impl IntoIterator<Item = TileClassKey>, mut on_removable: impl FnMut(TileClassKey)) {
		self.satisfied_queue.clear();
		for key in keys {
			if self.sources_by_replacement.contains_key(&key) {
				self.satisfied_queue.push(key);
			}
		}
		if self.satisfied_queue.is_empty() {
			return;
		}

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
