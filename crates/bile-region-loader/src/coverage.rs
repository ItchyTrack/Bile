use std::collections::hash_map::Entry;

use bile_tiles::{TileKeyMap, TileKeySet};
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::TileClassKey;

/// Tracks pending coverage and the loaded tiles retained until that coverage resolves.
#[derive(Debug, Default)]
pub(crate) struct Coverage {
	pending: TileKeySet<TileClassKey>,
	replacements_by_source: TileKeyMap<FxHashSet<TileClassKey>, TileClassKey>,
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
			for &key in &newly_pending {
				self.replacements_by_source.for_each_overlapping(key.tile_key.region, |source| {
					self.satisfied_queue.push(source);
				});
				while let Some(source) = self.satisfied_queue.pop() {
					add_dependency(&mut self.replacements_by_source, &mut self.sources_by_replacement, source, key);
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
				if !self.replacements_by_source.contains(key) {
					on_removable(key);
				}
			}
		}

		if self.pending.is_empty() {
			for &key in &non_pending {
				if !self.replacements_by_source.contains(key) {
					on_removable(key);
				}
			}
			return;
		}

		for &key in &non_pending {
			if self.replacements_by_source.contains(key) {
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
				let empty = if let Some(set) = self.replacements_by_source.get_mut(source) {
					set.remove(&replacement);
					set.is_empty()
				} else {
					continue;
				};
				if empty {
					self.replacements_by_source.remove(source);
					self.satisfied_queue.push(source);
					if !self.pending.contains(source) {
						on_removable(source);
					}
				}
			}
		}
	}

	fn detach_source(&mut self, source: TileClassKey) -> Option<FxHashSet<TileClassKey>> {
		let replacements = self.replacements_by_source.remove(source)?;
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
	replacements_by_source: &mut TileKeyMap<FxHashSet<TileClassKey>, TileClassKey>,
	sources_by_replacement: &mut FxHashMap<TileClassKey, FxHashSet<TileClassKey>>,
	source: TileClassKey,
	replacement: TileClassKey,
) {
	if source == replacement {
		return;
	}
	let inserted = match replacements_by_source.get_mut(source) {
		Some(set) => set.insert(replacement),
		None => {
			let mut set = FxHashSet::default();
			set.insert(replacement);
			replacements_by_source.insert(source, set);
			true
		}
	};
	if inserted {
		sources_by_replacement.entry(replacement).or_default().insert(source);
	}
}
