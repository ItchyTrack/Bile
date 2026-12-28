use std::fmt::Debug;
use std::hash::Hash;

use bevy::math::I64Vec3;
use bevy::prelude::*;
use bile_math::NonZeroRegion;
use rustc_hash::{FxHashMap, FxHashSet};
use small_map::FxSmallSet;
use smallvec::SmallVec;

use crate::TileKey;

pub trait TileIndexKey: Debug + Copy + Eq + Hash {
	fn region(self) -> NonZeroRegion;
}

/// Coarsest key level. Bins at this level are `2^30` wide, the largest size that fits in an `i32`.
const MAX_KEY_LOD: u8 = (i32::BITS - 2) as u8;
const NO_NODE: u32 = u32::MAX;
const NO_BUCKET: u32 = u32::MAX;

#[derive(Debug, Clone, Copy)]
struct Node {
	children: [u32; 8],
	bucket: u32,
	child_mask: u8,
}

impl Node {
	const EMPTY: Self = Self {
		children: [NO_NODE; 8],
		bucket: NO_BUCKET,
		child_mask: 0,
	};
}

/// Spatial index over keys of any size, backed by a flat arena octree.
///
/// Keys are placed in the overlapping `2^lod`-sized nodes matching their size (`bin_lod`), while the
/// single root `(root_pos, root_lod)` expands and shrinks tightly around the occupied space.
#[derive(Debug, Clone)]
pub struct TileIndex<K: TileIndexKey> {
	nodes: Vec<Node>,
	free_nodes: Vec<u32>,
	buckets: Vec<SmallVec<[K; 2]>>,
	free_buckets: Vec<u32>,
	root: u32,
	root_pos: I64Vec3,
	root_lod: u8,
}

impl<K: TileIndexKey> Default for TileIndex<K> {
	fn default() -> Self {
		Self {
			nodes: Vec::new(),
			free_nodes: Vec::new(),
			buckets: Vec::new(),
			free_buckets: Vec::new(),
			root: NO_NODE,
			root_pos: I64Vec3::ZERO,
			root_lod: 0,
		}
	}
}

impl<K: TileIndexKey> TileIndex<K> {
	pub fn insert(&mut self, key: K) {
		let key_region = key.region();
		let key_lod = bin_lod(key_region.size());
		let key_min = key_region.min().as_i64vec3();
		let key_max = key_region.max().as_i64vec3();
		self.ensure_covers(key_min, key_max, key_lod);
		self.insert_into(self.root, self.root_pos, self.root_lod, key, key_lod, key_min, key_max);
	}

	pub fn insert_batch(&mut self, keys: impl IntoIterator<Item = K>) {
		for key in keys {
			self.insert(key);
		}
	}

	pub fn remove(&mut self, key: K) {
		self.remove_no_shrink(key);
		self.shrink_root();
	}

	pub fn remove_batch(&mut self, keys: impl IntoIterator<Item = K>) {
		for key in keys {
			self.remove_no_shrink(key);
		}
		self.shrink_root();
	}

	pub fn for_each_overlapping(&self, region: NonZeroRegion, mut f: impl FnMut(K)) {
		if self.root == NO_NODE {
			return;
		}
		let r_min = region.min().as_i64vec3();
		let r_max = region.max().as_i64vec3();
		let root_end = self.root_pos + I64Vec3::splat(1i64 << self.root_lod);
		if r_max.cmplt(self.root_pos).any() || r_min.cmpge(root_end).any() {
			return;
		}
		self.visit_overlapping(self.root, self.root_pos, self.root_lod, region, r_min, r_max, &mut f);
	}

	pub fn for_each_overlapping_any(&self, regions: &[NonZeroRegion], mut f: impl FnMut(K)) {
		match regions {
			[] => {}
			[region] => self.for_each_overlapping(*region, f),
			_ => {
				if self.root == NO_NODE {
					return;
				}
				let mut seen = FxSmallSet::<8, K>::default();
				for &region in regions {
					self.for_each_overlapping(region, |key| {
						if seen.insert(key) {
							f(key);
						}
					});
				}
			}
		}
	}

	pub fn keys_covering_point(&self, point: IVec3) -> Vec<K> {
		let mut out = Vec::new();
		if self.root == NO_NODE {
			return out;
		}
		let pt = point.as_i64vec3();
		let mut node_pos = self.root_pos;
		let mut node_size = 1i64 << self.root_lod;
		if pt.cmplt(node_pos).any() || pt.cmpge(node_pos + I64Vec3::splat(node_size)).any() {
			return out;
		}
		let mut node_idx = self.root;
		loop {
			let node = &self.nodes[node_idx as usize];
			if node.bucket != NO_BUCKET {
				out.extend(self.buckets[node.bucket as usize].iter().copied().filter(|key| key.region().contains(point)));
			}
			if node.child_mask == 0 {
				break;
			}
			node_size >>= 1;
			let mid = node_pos + I64Vec3::splat(node_size);
			let x = usize::from(pt.x >= mid.x);
			let y = usize::from(pt.y >= mid.y);
			let z = usize::from(pt.z >= mid.z);
			let slot = x | (y << 1) | (z << 2);
			if node.child_mask & (1 << slot) == 0 {
				break;
			}
			node_pos += I64Vec3::new(x as i64, y as i64, z as i64) * node_size;
			node_idx = node.children[slot];
		}
		out
	}

	pub fn is_empty(&self) -> bool {
		self.root == NO_NODE
	}

	fn alloc_node(&mut self) -> u32 {
		if let Some(idx) = self.free_nodes.pop() {
			self.nodes[idx as usize] = Node::EMPTY;
			idx
		} else {
			let idx = self.nodes.len() as u32;
			self.nodes.push(Node::EMPTY);
			idx
		}
	}

	fn free_node(&mut self, idx: u32) {
		self.nodes[idx as usize] = Node::EMPTY;
		self.free_nodes.push(idx);
	}

	fn alloc_bucket(&mut self) -> u32 {
		if let Some(idx) = self.free_buckets.pop() {
			idx
		} else {
			let idx = self.buckets.len() as u32;
			self.buckets.push(SmallVec::new());
			idx
		}
	}

	fn free_bucket(&mut self, idx: u32) {
		self.buckets[idx as usize].clear();
		self.free_buckets.push(idx);
	}

	fn root_covers(&self, min: I64Vec3, max: I64Vec3) -> bool {
		let end = self.root_pos + I64Vec3::splat(1i64 << self.root_lod);
		min.cmpge(self.root_pos).all() && max.cmplt(end).all()
	}

	fn ensure_covers(&mut self, min: I64Vec3, max: I64Vec3, key_lod: u8) {
		if self.root == NO_NODE {
			let align = !((1i64 << key_lod) - 1);
			self.root_pos = I64Vec3::new(min.x & align, min.y & align, min.z & align);
			self.root_lod = key_lod;
			self.root = self.alloc_node();
		}
		while self.root_lod < key_lod || !self.root_covers(min, max) {
			self.promote_one(min);
		}
	}

	fn promote_one(&mut self, target_min: I64Vec3) {
		let old_root = self.root;
		let old_lod = self.root_lod;
		let old_size = 1i64 << old_lod;
		let mut new_pos = self.root_pos;
		let mut old_slot = 0usize;
		if target_min.x < new_pos.x {
			new_pos.x -= old_size;
			old_slot |= 1;
		}
		if target_min.y < new_pos.y {
			new_pos.y -= old_size;
			old_slot |= 2;
		}
		if target_min.z < new_pos.z {
			new_pos.z -= old_size;
			old_slot |= 4;
		}
		let new_root = self.alloc_node();
		let node = &mut self.nodes[new_root as usize];
		node.child_mask = 1u8 << old_slot;
		node.children[old_slot] = old_root;
		self.root = new_root;
		self.root_pos = new_pos;
		self.root_lod = old_lod + 1;
	}

	fn reset_empty(&mut self) {
		self.nodes.clear();
		self.free_nodes.clear();
		self.buckets.clear();
		self.free_buckets.clear();
		self.root = NO_NODE;
		self.root_pos = I64Vec3::ZERO;
		self.root_lod = 0;
	}

	fn shrink_root(&mut self) {
		while self.root != NO_NODE {
			let node = self.nodes[self.root as usize];
			if node.bucket != NO_BUCKET {
				break;
			}
			let count = node.child_mask.count_ones();
			if count == 0 {
				self.reset_empty();
				break;
			}
			if count > 1 {
				break;
			}
			let slot = node.child_mask.trailing_zeros() as usize;
			let child = node.children[slot];
			self.free_node(self.root);
			self.root = child;
			self.root_lod -= 1;
			let half = 1i64 << self.root_lod;
			self.root_pos += I64Vec3::new((slot & 1) as i64, ((slot >> 1) & 1) as i64, ((slot >> 2) & 1) as i64) * half;
		}
	}

	fn get_or_create_child(&mut self, parent_idx: u32, slot: usize) -> u32 {
		let parent = &self.nodes[parent_idx as usize];
		if parent.child_mask & (1u8 << slot) != 0 {
			return parent.children[slot];
		}
		let child_idx = self.alloc_node();
		let parent = &mut self.nodes[parent_idx as usize];
		parent.child_mask |= 1u8 << slot;
		parent.children[slot] = child_idx;
		child_idx
	}

	fn insert_into(
		&mut self,
		node_idx: u32,
		node_pos: I64Vec3,
		node_lod: u8,
		key: K,
		key_lod: u8,
		key_min: I64Vec3,
		key_max: I64Vec3,
	) {
		if node_lod == key_lod {
			let mut bucket_idx = self.nodes[node_idx as usize].bucket;
			if bucket_idx == NO_BUCKET {
				bucket_idx = self.alloc_bucket();
				self.nodes[node_idx as usize].bucket = bucket_idx;
			}
			let bucket = &mut self.buckets[bucket_idx as usize];
			if !bucket.contains(&key) {
				bucket.push(key);
			}
			return;
		}

		let child_lod = node_lod - 1;
		let child_size = 1i64 << child_lod;
		let ([x0, y0, z0], [x1, y1, z1]) = child_slot_bounds(node_pos, child_size, key_min, key_max);
		for z in z0..=z1 {
			for y in y0..=y1 {
				for x in x0..=x1 {
					let slot = x | (y << 1) | (z << 2);
					let child_pos = node_pos + I64Vec3::new(x as i64, y as i64, z as i64) * child_size;
					let child_idx = self.get_or_create_child(node_idx, slot);
					self.insert_into(child_idx, child_pos, child_lod, key, key_lod, key_min, key_max);
				}
			}
		}
	}

	fn remove_no_shrink(&mut self, key: K) {
		if self.root == NO_NODE {
			return;
		}
		let key_region = key.region();
		let key_lod = bin_lod(key_region.size());
		if key_lod > self.root_lod {
			return;
		}
		let key_min = key_region.min().as_i64vec3();
		let key_max = key_region.max().as_i64vec3();
		if !self.root_covers(key_min, key_max) {
			return;
		}
		if self.remove_from(self.root, self.root_pos, self.root_lod, key, key_lod, key_min, key_max) {
			self.reset_empty();
		}
	}

	fn remove_from(
		&mut self,
		node_idx: u32,
		node_pos: I64Vec3,
		node_lod: u8,
		key: K,
		key_lod: u8,
		key_min: I64Vec3,
		key_max: I64Vec3,
	) -> bool {
		if node_lod == key_lod {
			let bucket_idx = self.nodes[node_idx as usize].bucket;
			if bucket_idx != NO_BUCKET {
				let bucket = &mut self.buckets[bucket_idx as usize];
				if let Some(pos) = bucket.iter().position(|existing| *existing == key) {
					bucket.swap_remove(pos);
					if bucket.is_empty() {
						self.free_bucket(bucket_idx);
						self.nodes[node_idx as usize].bucket = NO_BUCKET;
					}
				}
			}
			let node = &self.nodes[node_idx as usize];
			return node.bucket == NO_BUCKET && node.child_mask == 0;
		}

		let child_lod = node_lod - 1;
		let child_size = 1i64 << child_lod;
		let ([x0, y0, z0], [x1, y1, z1]) = child_slot_bounds(node_pos, child_size, key_min, key_max);
		for z in z0..=z1 {
			for y in y0..=y1 {
				for x in x0..=x1 {
					let slot = x | (y << 1) | (z << 2);
					let node = &self.nodes[node_idx as usize];
					if node.child_mask & (1u8 << slot) == 0 {
						continue;
					}
					let child_idx = node.children[slot];
					let child_pos = node_pos + I64Vec3::new(x as i64, y as i64, z as i64) * child_size;
					if self.remove_from(child_idx, child_pos, child_lod, key, key_lod, key_min, key_max) {
						self.free_node(child_idx);
						let node = &mut self.nodes[node_idx as usize];
						node.child_mask &= !(1u8 << slot);
						node.children[slot] = NO_NODE;
					}
				}
			}
		}
		let node = &self.nodes[node_idx as usize];
		node.bucket == NO_BUCKET && node.child_mask == 0
	}

	fn visit_overlapping(
		&self,
		node_idx: u32,
		node_pos: I64Vec3,
		node_lod: u8,
		region: NonZeroRegion,
		r_min: I64Vec3,
		r_max: I64Vec3,
		f: &mut impl FnMut(K),
	) {
		let node = &self.nodes[node_idx as usize];
		let node_size = 1i64 << node_lod;
		if node.bucket != NO_BUCKET {
			let node_end = node_pos + I64Vec3::splat(node_size);
			for &key in &self.buckets[node.bucket as usize] {
				let key_region = key.region();
				if region.intersects(key_region) {
					let p = key_region.min().max(region.min()).as_i64vec3();
					if p.cmpge(node_pos).all() && p.cmplt(node_end).all() {
						f(key);
					}
				}
			}
		}
		if node.child_mask == 0 {
			return;
		}
		let child_lod = node_lod - 1;
		let child_size = node_size >> 1;
		let ([x0, y0, z0], [x1, y1, z1]) = child_slot_bounds(node_pos, child_size, r_min, r_max);
		for z in z0..=z1 {
			for y in y0..=y1 {
				for x in x0..=x1 {
					let slot = x | (y << 1) | (z << 2);
					if node.child_mask & (1u8 << slot) == 0 {
						continue;
					}
					let child_pos = node_pos + I64Vec3::new(x as i64, y as i64, z as i64) * child_size;
					self.visit_overlapping(node.children[slot], child_pos, child_lod, region, r_min, r_max, f);
				}
			}
		}
	}
}

#[inline]
fn child_slot_bounds(
	node_pos: I64Vec3,
	child_size: i64,
	min: I64Vec3,
	max: I64Vec3,
) -> ([usize; 3], [usize; 3]) {
	let mid = node_pos + I64Vec3::splat(child_size);
	(
		[
			usize::from(min.x >= mid.x),
			usize::from(min.y >= mid.y),
			usize::from(min.z >= mid.z),
		],
		[
			usize::from(max.x >= mid.x),
			usize::from(max.y >= mid.y),
			usize::from(max.z >= mid.z),
		],
	)
}

fn bin_lod(size: UVec3) -> u8 {
	let max_size = size.max_element().max(1);
	(u32::BITS - (max_size - 1).leading_zeros()).min(MAX_KEY_LOD as u32) as u8
}

impl TileIndexKey for NonZeroRegion {
	fn region(self) -> NonZeroRegion {
		self
	}
}

impl TileIndexKey for TileKey {
	fn region(self) -> NonZeroRegion {
		self.region
	}
}

#[derive(Debug, Clone)]
pub struct TileKeyMap<V, K: TileIndexKey = TileKey> {
	map: FxHashMap<K, V>,
	index: TileIndex<K>,
}

impl<V, K: TileIndexKey> Default for TileKeyMap<V, K> {
	fn default() -> Self {
		Self {
			map: FxHashMap::default(),
			index: TileIndex::default(),
		}
	}
}

impl<V, K: TileIndexKey> TileKeyMap<V, K> {
	pub fn insert(&mut self, tile_key: K, value: V) -> Option<V> {
		let out = self.map.insert(tile_key, value);
		if out.is_none() {
			self.index.insert(tile_key);
		}
		out
	}
	pub fn insert_batch(&mut self, entries: impl IntoIterator<Item = (K, V)>) {
		let mut added = SmallVec::<[K; 16]>::new();
		for (tile_key, value) in entries {
			if self.map.insert(tile_key, value).is_none() {
				added.push(tile_key);
			}
		}
		if !added.is_empty() {
			self.index.insert_batch(added);
		}
	}
	pub fn remove(&mut self, tile_key: K) -> Option<V> {
		let out = self.map.remove(&tile_key);
		if out.is_some() {
			self.index.remove(tile_key);
		}
		out
	}
	pub fn remove_batch(&mut self, tile_keys: impl IntoIterator<Item = K>) {
		let mut removed = SmallVec::<[K; 16]>::new();
		for tile_key in tile_keys {
			if self.map.remove(&tile_key).is_some() {
				removed.push(tile_key);
			}
		}
		if !removed.is_empty() {
			self.index.remove_batch(removed);
		}
	}
	pub fn get(&self, tile_key: K) -> Option<&V> {
		self.map.get(&tile_key)
	}
	pub fn get_mut(&mut self, tile_key: K) -> Option<&mut V> {
		self.map.get_mut(&tile_key)
	}
	pub fn contains(&self, tile_key: K) -> bool {
		self.map.contains_key(&tile_key)
	}
	pub fn len(&self) -> usize {
		self.map.len()
	}
	pub fn is_empty(&self) -> bool {
		self.map.is_empty()
	}
	pub fn iter(&self) -> impl Iterator<Item = (K, &V)> {
		self.map.iter().map(|(&tile_key, value)| (tile_key, value))
	}
	pub fn for_each_overlapping(&self, region: NonZeroRegion, f: impl FnMut(K)) {
		self.index.for_each_overlapping(region, f);
	}
	pub fn for_each_overlapping_any(&self, regions: &[NonZeroRegion], f: impl FnMut(K)) {
		self.index.for_each_overlapping_any(regions, f);
	}
	pub fn keys_covering_point(&self, point: IVec3) -> Vec<K> {
		self.index.keys_covering_point(point)
	}
}

#[derive(Debug, Clone)]
pub struct TileKeySet<K: TileIndexKey = TileKey> {
	map: FxHashSet<K>,
	index: TileIndex<K>,
}

impl<K: TileIndexKey> Default for TileKeySet<K> {
	fn default() -> Self {
		Self {
			map: FxHashSet::default(),
			index: TileIndex::default(),
		}
	}
}

impl<K: TileIndexKey> TileKeySet<K> {
	pub fn insert(&mut self, tile_key: K) -> bool {
		let out = self.map.insert(tile_key);
		if out {
			self.index.insert(tile_key);
		}
		out
	}
	pub fn insert_batch(&mut self, tile_keys: impl IntoIterator<Item = K>) {
		let mut added = SmallVec::<[K; 16]>::new();
		self.insert_batch_into(tile_keys, &mut added);
	}
	pub fn insert_batch_into(&mut self, tile_keys: impl IntoIterator<Item = K>, added: &mut SmallVec<[K; 16]>) {
		let start = added.len();
		for tile_key in tile_keys {
			if self.map.insert(tile_key) {
				added.push(tile_key);
			}
		}
		if added.len() > start {
			self.index.insert_batch(added[start..].iter().copied());
		}
	}
	pub fn remove(&mut self, tile_key: K) -> bool {
		let out = self.map.remove(&tile_key);
		if out {
			self.index.remove(tile_key);
		}
		out
	}
	pub fn remove_batch(&mut self, tile_keys: impl IntoIterator<Item = K>) {
		let mut removed = SmallVec::<[K; 16]>::new();
		self.remove_batch_into(tile_keys, &mut removed);
	}
	pub fn remove_batch_into(&mut self, tile_keys: impl IntoIterator<Item = K>, removed: &mut SmallVec<[K; 16]>) {
		let start = removed.len();
		for tile_key in tile_keys {
			if self.map.remove(&tile_key) {
				removed.push(tile_key);
			}
		}
		if removed.len() > start {
			self.index.remove_batch(removed[start..].iter().copied());
		}
	}
	pub fn contains(&self, tile_key: K) -> bool {
		self.map.contains(&tile_key)
	}
	pub fn len(&self) -> usize {
		self.map.len()
	}
	pub fn is_empty(&self) -> bool {
		self.map.is_empty()
	}
	pub fn iter(&self) -> impl Iterator<Item = K> + '_ {
		self.map.iter().copied()
	}
	pub fn for_each_overlapping(&self, region: NonZeroRegion, f: impl FnMut(K)) {
		self.index.for_each_overlapping(region, f);
	}
	pub fn for_each_overlapping_any(&self, regions: &[NonZeroRegion], f: impl FnMut(K)) {
		self.index.for_each_overlapping_any(regions, f);
	}
	pub fn keys_covering_point(&self, point: IVec3) -> Vec<K> {
		self.index.keys_covering_point(point)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
	struct TestKey {
		id: u32,
		min: [i32; 3],
		size: [u32; 3],
	}

	impl TestKey {
		fn new(id: u32, min: IVec3, size: UVec3) -> Self {
			Self { id, min: min.to_array(), size: size.to_array() }
		}
	}

	impl TileIndexKey for TestKey {
		fn region(self) -> NonZeroRegion {
			NonZeroRegion::new(IVec3::from_array(self.min), UVec3::from_array(self.size)).unwrap()
		}
	}

	struct Rng(u64);

	impl Rng {
		fn next(&mut self) -> u64 {
			self.0 ^= self.0 << 13;
			self.0 ^= self.0 >> 7;
			self.0 ^= self.0 << 17;
			self.0
		}

		fn below(&mut self, limit: u32) -> u32 {
			(self.next() % limit as u64) as u32
		}

		fn position(&mut self, extent: i32) -> IVec3 {
			IVec3::new(self.below(extent as u32 * 2) as i32, self.below(extent as u32 * 2) as i32, self.below(extent as u32 * 2) as i32) - extent
		}

		/// A mix of aligned power-of-two cubes, as the region loader produces, and arbitrary boxes.
		fn region(&mut self, extent: i32) -> (IVec3, UVec3) {
			if self.below(2) == 0 {
				let size = 1u32 << self.below(11);
				(self.position(extent).div_euclid(IVec3::splat(size as i32)) * size as i32, UVec3::splat(size))
			} else {
				(self.position(extent), UVec3::new(self.below(700) + 1, self.below(700) + 1, self.below(700) + 1))
			}
		}
	}

	fn overlapping(index: &TileIndex<TestKey>, region: NonZeroRegion) -> Vec<TestKey> {
		let mut out = Vec::new();
		index.for_each_overlapping(region, |key| out.push(key));
		out.sort();
		out
	}

	fn assert_matches_brute_force(index: &TileIndex<TestKey>, keys: &[TestKey], rng: &mut Rng) {
		for _ in 0..300 {
			let (min, size) = rng.region(2500);
			let region = NonZeroRegion::new(min, size).unwrap();
			let mut expected: Vec<_> = keys.iter().copied().filter(|key| region.intersects(key.region())).collect();
			expected.sort();
			assert_eq!(overlapping(index, region), expected, "overlap query over {region:?}");

			let point = rng.position(2500);
			let mut expected: Vec<_> = keys.iter().copied().filter(|key| key.region().contains(point)).collect();
			expected.sort();
			let mut covering = index.keys_covering_point(point);
			covering.sort();
			assert_eq!(covering, expected, "point query at {point}");
		}
	}

	#[test]
	fn queries_match_brute_force_through_inserts_and_removes() {
		let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
		let mut index = TileIndex::default();
		let mut keys = Vec::new();
		for id in 0..600 {
			let (min, size) = rng.region(2000);
			let key = TestKey::new(id, min, size);
			index.insert(key);
			keys.push(key);
		}
		assert_matches_brute_force(&index, &keys, &mut rng);

		for key in keys.split_off(200) {
			index.remove(key);
		}
		assert_matches_brute_force(&index, &keys, &mut rng);

		for key in keys.drain(..) {
			index.remove(key);
		}
		assert!(index.is_empty());
		assert!(index.nodes.is_empty());
		assert!(index.buckets.is_empty());
	}

	#[test]
	fn root_shrinks_after_removing_far_keys() {
		let mut index = TileIndex::default();
		let local_a = TestKey::new(0, IVec3::ZERO, UVec3::splat(16));
		let local_b = TestKey::new(1, IVec3::splat(16), UVec3::splat(16));
		let far = TestKey::new(2, IVec3::splat(1 << 20), UVec3::splat(16));
		index.insert(local_a);
		index.insert(local_b);
		index.insert(far);
		assert!(index.root_lod >= 20);

		index.remove(far);
		assert!(index.root_lod <= 5);
		assert_eq!(overlapping(&index, local_a.region()), [local_a]);
		assert_eq!(overlapping(&index, local_b.region()), [local_b]);

		index.remove_batch([local_a, local_b]);
		assert!(index.is_empty());
		assert!(index.nodes.is_empty());
	}

	#[test]
	fn repeated_inserts_and_removes_are_ignored() {
		let mut index = TileIndex::default();
		let key = TestKey::new(0, IVec3::new(-7, 3, 100), UVec3::new(40, 9, 9));
		let absent = TestKey::new(1, IVec3::new(-7, 3, 100), UVec3::new(40, 9, 9));
		index.insert(key);
		index.insert(key);
		index.remove(absent);
		assert_eq!(overlapping(&index, key.region()), [key]);
		index.remove(key);
		index.remove(key);
		assert!(index.is_empty());
	}

	#[test]
	fn huge_regions_only_visit_occupied_space() {
		let mut index = TileIndex::default();
		let near = TestKey::new(0, IVec3::splat(-128), UVec3::splat(64));
		let far = TestKey::new(1, IVec3::splat(1 << 29), UVec3::splat(4096));
		let huge = TestKey::new(2, IVec3::splat(-(1 << 30)), UVec3::splat(1 << 30));
		index.insert(near);
		index.insert(far);
		index.insert(huge);

		// Scanning every 64-unit bin of these regions would never finish.
		let world = NonZeroRegion::new(IVec3::splat(-(1 << 30)), UVec3::splat((1 << 31) - 1)).unwrap();
		assert_eq!(overlapping(&index, world), [near, far, huge]);
		let quadrant = NonZeroRegion::new(IVec3::splat(-(1 << 30)), UVec3::splat(1 << 30)).unwrap();
		assert_eq!(overlapping(&index, quadrant), [near, huge]);
		let mut covering = index.keys_covering_point(IVec3::splat(-100));
		covering.sort();
		assert_eq!(covering, [near, huge]);

		for key in [near, far, huge] {
			index.remove(key);
		}
		assert!(index.is_empty());
	}

	#[test]
	fn batch_insert_remove_and_multi_region_queries_match_brute_force() {
		let mut rng = Rng(0x517C_C1B7_2722_0A95);
		let mut index = TileIndex::default();
		let mut keys = Vec::new();
		for id in 0..600 {
			let (min, size) = rng.region(2000);
			keys.push(TestKey::new(id, min, size));
		}
		index.insert_batch(keys.iter().copied());
		assert_matches_brute_force(&index, &keys, &mut rng);

		let regions: Vec<_> = (0..12).map(|_| {
			let (min, size) = rng.region(400);
			NonZeroRegion::new(min, size).unwrap()
		}).collect();
		let mut got = Vec::new();
		index.for_each_overlapping_any(&regions, |key| got.push(key));
		got.sort_by_key(|key| key.id);
		let mut expected: Vec<_> = keys.iter()
			.copied()
			.filter(|key| regions.iter().any(|region| region.intersects(key.region())))
			.collect();
		expected.sort_by_key(|key| key.id);
		assert_eq!(got, expected);

		let removed = keys.split_off(200);
		index.remove_batch(removed);
		assert_matches_brute_force(&index, &keys, &mut rng);

		index.remove_batch(keys.drain(..));
		assert!(index.is_empty());
		assert!(index.nodes.is_empty());
		assert!(index.buckets.is_empty());
	}
}
