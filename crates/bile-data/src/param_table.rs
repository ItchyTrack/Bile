use std::{hash::Hash, marker::PhantomData, num::NonZeroU64};

use rustc_hash::FxHashMap;

pub trait ArenaId: Copy + Eq {
	fn from_parts(index: u32, generation: u32) -> Self;
	fn index(self) -> usize;
	fn generation(self) -> u32;
}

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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct EntryId(NonZeroU64);

impl ArenaId for EntryId {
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

impl EntryId {
	#[inline]
	pub(crate) fn to_raw(self) -> u64 {
		self.0.get()
	}

	#[inline]
	pub(crate) fn from_raw(raw: u64) -> Option<Self> {
		NonZeroU64::new(raw).map(Self)
	}
}

struct Slot<T> {
	generation: u32,
	value: Option<T>,
}

pub struct SlotArena<Id: ArenaId, T> {
	slots: Vec<Slot<T>>,
	free: Vec<u32>,
	len: usize,
	_marker: PhantomData<fn() -> Id>,
}

impl<Id: ArenaId, T> Default for SlotArena<Id, T> {
	fn default() -> Self {
		Self {
			slots: Vec::new(),
			free: Vec::new(),
			len: 0,
			_marker: PhantomData,
		}
	}
}

impl<Id: ArenaId, T> SlotArena<Id, T> {
	#[inline]
	pub fn len(&self) -> usize {
		self.len
	}

	#[inline]
	pub fn is_empty(&self) -> bool {
		self.len == 0
	}

	pub fn insert(&mut self, value: T) -> Id {
		self.len += 1;
		if let Some(index) = self.free.pop() {
			let slot = &mut self.slots[index as usize];
			slot.value = Some(value);
			Id::from_parts(index, slot.generation)
		} else {
			let index = u32::try_from(self.slots.len()).expect("slot arena exceeded u32::MAX");
			let generation = 1;
			self.slots.push(Slot {
				generation,
				value: Some(value),
			});
			Id::from_parts(index, generation)
		}
	}

	#[inline]
	pub fn get(&self, id: Id) -> Option<&T> {
		let slot = self.slots.get(id.index())?;
		(slot.generation == id.generation()).then_some(slot.value.as_ref())?
	}

	#[inline]
	pub fn get_mut(&mut self, id: Id) -> Option<&mut T> {
		let slot = self.slots.get_mut(id.index())?;
		(slot.generation == id.generation()).then_some(slot.value.as_mut())?
	}

	#[inline]
	pub fn contains(&self, id: Id) -> bool {
		self.get(id).is_some()
	}

	pub fn remove(&mut self, id: Id) -> Option<T> {
		let idx = id.index();
		let slot = self.slots.get_mut(idx)?;
		if slot.generation != id.generation() {
			return None;
		}
		let value = slot.value.take()?;
		let next_gen = slot.generation.wrapping_add(1);
		slot.generation = if next_gen == 0 { 1 } else { next_gen };
		self.free.push(idx as u32);
		self.len -= 1;
		Some(value)
	}

	pub fn iter(&self) -> impl Iterator<Item = (Id, &T)> {
		self.slots.iter().enumerate().filter_map(|(index, slot)| {
			let value = slot.value.as_ref()?;
			Some((Id::from_parts(index as u32, slot.generation), value))
		})
	}

	pub fn iter_mut(&mut self) -> impl Iterator<Item = (Id, &mut T)> {
		self.slots.iter_mut().enumerate().filter_map(|(index, slot)| {
			let value = slot.value.as_mut()?;
			Some((Id::from_parts(index as u32, slot.generation), value))
		})
	}
}

pub struct ParamTable<P, V> {
	arena: SlotArena<ParamId, (P, V)>,
	by_params: FxHashMap<P, ParamId>,
}

impl<P, V> Default for ParamTable<P, V> {
	fn default() -> Self {
		Self {
			arena: SlotArena::default(),
			by_params: FxHashMap::default(),
		}
	}
}

impl<P: Clone + Eq + Hash, V> ParamTable<P, V> {
	#[inline]
	pub fn len(&self) -> usize {
		self.arena.len()
	}

	#[inline]
	pub fn is_empty(&self) -> bool {
		self.arena.is_empty()
	}

	#[inline]
	pub fn id(&self, params: &P) -> Option<ParamId> {
		self.by_params.get(params).copied()
	}

	#[inline]
	pub fn params(&self, id: ParamId) -> Option<&P> {
		self.arena.get(id).map(|(params, _)| params)
	}

	#[inline]
	pub fn get(&self, id: ParamId) -> Option<&V> {
		self.arena.get(id).map(|(_, value)| value)
	}

	#[inline]
	pub fn get_mut(&mut self, id: ParamId) -> Option<&mut V> {
		self.arena.get_mut(id).map(|(_, value)| value)
	}

	#[inline]
	pub fn get_entry(&self, id: ParamId) -> Option<(&P, &V)> {
		self.arena.get(id).map(|(params, value)| (params, value))
	}

	#[inline]
	pub fn get_entry_mut(&mut self, id: ParamId) -> Option<(&P, &mut V)> {
		self.arena.get_mut(id).map(|(params, value)| (&*params, value))
	}

	#[inline]
	pub fn get_by_params(&self, params: &P) -> Option<(ParamId, &V)> {
		let id = *self.by_params.get(params)?;
		Some((id, &self.arena.get(id).expect("ParamTable out of sync").1))
	}

	#[inline]
	pub fn get_by_params_mut(&mut self, params: &P) -> Option<(ParamId, &mut V)> {
		let id = *self.by_params.get(params)?;
		Some((id, &mut self.arena.get_mut(id).expect("ParamTable out of sync").1))
	}

	pub fn get_or_insert(&mut self, params: &P, init: impl FnOnce() -> V) -> (ParamId, &mut V) {
		if let Some(&id) = self.by_params.get(params) {
			return (id, &mut self.arena.get_mut(id).expect("ParamTable out of sync").1);
		}
		let id = self.arena.insert((params.clone(), init()));
		self.by_params.insert(params.clone(), id);
		(id, &mut self.arena.get_mut(id).expect("just inserted").1)
	}

	pub fn get_or_insert_owned(&mut self, params: P, init: impl FnOnce() -> V) -> (ParamId, &mut V) {
		if let Some(&id) = self.by_params.get(&params) {
			return (id, &mut self.arena.get_mut(id).expect("ParamTable out of sync").1);
		}
		let id = self.arena.insert((params.clone(), init()));
		self.by_params.insert(params, id);
		(id, &mut self.arena.get_mut(id).expect("just inserted").1)
	}

	pub fn remove(&mut self, id: ParamId) -> Option<(P, V)> {
		let (params, value) = self.arena.remove(id)?;
		self.by_params.remove(&params);
		Some((params, value))
	}

	pub fn iter(&self) -> impl Iterator<Item = (ParamId, &P, &V)> {
		self.arena.iter().map(|(id, (params, value))| (id, params, value))
	}

	pub fn iter_mut(&mut self) -> impl Iterator<Item = (ParamId, &P, &mut V)> {
		self.arena.iter_mut().map(|(id, (params, value))| (id, &*params, value))
	}
}
