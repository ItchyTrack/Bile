use std::{hash::Hash, num::NonZeroU64};

use rustc_hash::FxHashMap;

use crate::id::{ArenaId, IdAllocator, IdMap};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ParamId(NonZeroU64);

impl ArenaId for ParamId {
	#[inline]
	fn from_parts(index: u32, generation: u32) -> Self {
		let gen_bits = generation.max(1) as u64;
		Self(NonZeroU64::new((gen_bits << 32) | (index as u64)).expect("generation is non-zero"))
	}

	#[inline]
	fn index(self) -> usize {
		(self.0.get() as u32) as usize
	}

	#[inline]
	fn generation(self) -> u32 {
		(self.0.get() >> 32) as u32
	}
}

/// Bidirectional allocator mapping parameter values `P` to stable [`ParamId`] handles.
pub struct ParamIdAllocator<P> {
	allocator: IdAllocator<ParamId>,
	params: IdMap<ParamId, P>,
	by_params: FxHashMap<P, ParamId>,
}

impl<P> Default for ParamIdAllocator<P> {
	fn default() -> Self {
		Self {
			allocator: IdAllocator::default(),
			params: IdMap::default(),
			by_params: FxHashMap::default(),
		}
	}
}

impl<P: Clone + Eq + Hash> ParamIdAllocator<P> {
	#[inline]
	pub fn len(&self) -> usize {
		self.params.len()
	}

	#[inline]
	pub fn is_empty(&self) -> bool {
		self.params.is_empty()
	}

	#[inline]
	pub fn id(&self, params: &P) -> Option<ParamId> {
		self.by_params.get(params).copied()
	}

	#[inline]
	pub fn get(&self, id: ParamId) -> Option<&P> {
		self.params.get(id)
	}

	pub fn allocate(&mut self, params: &P) -> (ParamId, bool) {
		if let Some(&id) = self.by_params.get(params) {
			return (id, false);
		}
		let id = self.allocator.alloc();
		self.params.insert(id, params.clone());
		self.by_params.insert(params.clone(), id);
		(id, true)
	}

	pub fn allocate_owned(&mut self, params: P) -> (ParamId, bool) {
		if let Some(&id) = self.by_params.get(&params) {
			return (id, false);
		}
		let id = self.allocator.alloc();
		self.params.insert(id, params.clone());
		self.by_params.insert(params, id);
		(id, true)
	}

	pub fn remove(&mut self, id: ParamId) -> Option<P> {
		let params = self.params.remove(id)?;
		self.allocator.free(id);
		self.by_params.remove(&params);
		Some(params)
	}

	pub fn iter(&self) -> impl Iterator<Item = (ParamId, &P)> {
		self.params.iter()
	}
}
