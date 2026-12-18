use std::{marker::PhantomData, mem::MaybeUninit, num::NonZeroU64, ops::{Index, IndexMut}};

pub trait ArenaId: Copy + Eq {
	fn from_parts(index: u32, generation: u32) -> Self;
	fn index(self) -> usize;
	fn generation(self) -> u32;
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

/// Allocates and recycles generational [`ArenaId`] handles without owning associated values.
///
/// Liveness is encoded in generation parity: odd generations are alive and even generations are
/// free, keeping per-slot overhead at 4 bytes with `2^31` recycles per slot.
pub struct IdAllocator<Id: ArenaId> {
	generations: Vec<u32>,
	free: Vec<u32>,
	len: usize,
	_marker: PhantomData<fn() -> Id>,
}

impl<Id: ArenaId> Default for IdAllocator<Id> {
	fn default() -> Self {
		Self {
			generations: Vec::new(),
			free: Vec::new(),
			len: 0,
			_marker: PhantomData,
		}
	}
}

impl<Id: ArenaId> IdAllocator<Id> {
	#[inline]
	pub fn len(&self) -> usize {
		self.len
	}

	#[inline]
	pub fn is_empty(&self) -> bool {
		self.len == 0
	}

	pub fn alloc(&mut self) -> Id {
		self.len += 1;
		if let Some(index) = self.free.pop() {
			let slot_gen = &mut self.generations[index as usize];
			debug_assert_eq!(*slot_gen & 1, 0);
			let next_gen = slot_gen.wrapping_add(1);
			*slot_gen = next_gen;
			Id::from_parts(index, next_gen)
		} else {
			let index = u32::try_from(self.generations.len()).expect("id allocator exceeded u32::MAX");
			let generation = 1;
			self.generations.push(generation);
			Id::from_parts(index, generation)
		}
	}

	pub fn free(&mut self, id: Id) -> bool {
		let id_gen = id.generation();
		if (id_gen & 1) == 0 {
			return false;
		}
		let idx = id.index();
		let Some(slot_gen) = self.generations.get_mut(idx) else {
			return false;
		};
		if *slot_gen != id_gen {
			return false;
		}
		*slot_gen = id_gen.wrapping_add(1);
		self.free.push(idx as u32);
		self.len -= 1;
		true
	}

	#[inline]
	pub fn is_alive(&self, id: Id) -> bool {
		let id_gen = id.generation();
		(id_gen & 1) == 1 && self.generations.get(id.index()).is_some_and(|&slot_gen| slot_gen == id_gen)
	}
}

/// Generation-checked dense map keyed by an [`ArenaId`].
///
/// Uses a Struct-of-Arrays layout (`generations` + `MaybeUninit<T>`) with `0` as the empty-slot
/// sentinel, avoiding `Option<T>` discriminant and padding overhead.
pub struct IdMap<Id: ArenaId, T> {
	generations: Vec<u32>,
	values: Vec<MaybeUninit<T>>,
	len: usize,
	_marker: PhantomData<fn() -> Id>,
}

impl<Id: ArenaId, T> Default for IdMap<Id, T> {
	fn default() -> Self {
		Self {
			generations: Vec::new(),
			values: Vec::new(),
			len: 0,
			_marker: PhantomData,
		}
	}
}

impl<Id: ArenaId, T> Drop for IdMap<Id, T> {
	fn drop(&mut self) {
		self.clear();
	}
}

impl<Id: ArenaId, T> IdMap<Id, T> {
	#[inline]
	pub fn len(&self) -> usize {
		self.len
	}

	#[inline]
	pub fn is_empty(&self) -> bool {
		self.len == 0
	}

	pub fn insert(&mut self, id: Id, value: T) -> Option<T> {
		let id_gen = id.generation();
		assert_ne!(id_gen, 0, "ArenaId generation must be non-zero");
		let idx = id.index();
		if idx >= self.generations.len() {
			let new_len = idx + 1;
			self.generations.resize(new_len, 0);
			self.values.resize_with(new_len, MaybeUninit::uninit);
		}
		let slot_gen = &mut self.generations[idx];
		let slot_val = &mut self.values[idx];
		if *slot_gen == id_gen {
			// SAFETY: `*slot_gen == id_gen != 0`, so `slot_val` is initialized.
			let prev = unsafe { std::mem::replace(slot_val, MaybeUninit::new(value)).assume_init() };
			Some(prev)
		} else if *slot_gen != 0 {
			// Clear generation before dropping so unwinding on panic cannot double-drop.
			*slot_gen = 0;
			self.len -= 1;
			// SAFETY: `*slot_gen` was non-zero, so `slot_val` is initialized.
			unsafe { slot_val.assume_init_drop() };
			*slot_gen = id_gen;
			*slot_val = MaybeUninit::new(value);
			self.len += 1;
			None
		} else {
			*slot_gen = id_gen;
			*slot_val = MaybeUninit::new(value);
			self.len += 1;
			None
		}
	}

	pub fn get_or_insert_with(&mut self, id: Id, init: impl FnOnce() -> T) -> &mut T {
		let id_gen = id.generation();
		assert_ne!(id_gen, 0, "ArenaId generation must be non-zero");
		let idx = id.index();
		if idx >= self.generations.len() {
			let new_len = idx + 1;
			self.generations.resize(new_len, 0);
			self.values.resize_with(new_len, MaybeUninit::uninit);
		}
		if self.generations[idx] != id_gen {
			let value = init();
			let slot_gen = &mut self.generations[idx];
			let slot_val = &mut self.values[idx];
			if *slot_gen != 0 {
				*slot_gen = 0;
				self.len -= 1;
				// SAFETY: `*slot_gen` was non-zero, so `slot_val` is initialized.
				unsafe { slot_val.assume_init_drop() };
			}
			*slot_gen = id_gen;
			*slot_val = MaybeUninit::new(value);
			self.len += 1;
		}
		// SAFETY: `self.generations[idx] == id_gen != 0`, so `self.values[idx]` is initialized.
		unsafe { self.values[idx].assume_init_mut() }
	}

	#[inline]
	pub fn get_or_default(&mut self, id: Id) -> &mut T
	where
		T: Default,
	{
		self.get_or_insert_with(id, T::default)
	}

	#[inline]
	pub fn get(&self, id: Id) -> Option<&T> {
		let id_gen = id.generation();
		if id_gen == 0 {
			return None;
		}
		let idx = id.index();
		let &slot_gen = self.generations.get(idx)?;
		if slot_gen != id_gen {
			return None;
		}
		// SAFETY: `slot_gen == id_gen != 0`, so `values[idx]` is initialized.
		Some(unsafe { self.values.get(idx)?.assume_init_ref() })
	}

	#[inline]
	pub fn get_mut(&mut self, id: Id) -> Option<&mut T> {
		let id_gen = id.generation();
		if id_gen == 0 {
			return None;
		}
		let idx = id.index();
		let &slot_gen = self.generations.get(idx)?;
		if slot_gen != id_gen {
			return None;
		}
		// SAFETY: `slot_gen == id_gen != 0`, so `values[idx]` is initialized.
		Some(unsafe { self.values.get_mut(idx)?.assume_init_mut() })
	}

	#[inline]
	pub fn contains(&self, id: Id) -> bool {
		self.get(id).is_some()
	}

	pub fn remove(&mut self, id: Id) -> Option<T> {
		let id_gen = id.generation();
		if id_gen == 0 {
			return None;
		}
		let idx = id.index();
		let slot_gen = self.generations.get_mut(idx)?;
		if *slot_gen != id_gen {
			return None;
		}
		*slot_gen = 0;
		self.len -= 1;
		// SAFETY: `slot_gen` was `id_gen != 0`, so `values[idx]` is initialized and now marked empty.
		Some(unsafe { self.values.get_mut(idx)?.assume_init_read() })
	}

	pub fn clear(&mut self) {
		if std::mem::needs_drop::<T>() && self.len > 0 {
			for (slot_gen, slot_val) in self.generations.iter_mut().zip(self.values.iter_mut()) {
				if *slot_gen != 0 {
					*slot_gen = 0;
					self.len -= 1;
					// SAFETY: `slot_gen` was non-zero, so `slot_val` is initialized; zeroing
					// `*slot_gen` first prevents double-drop if `T::drop` panics.
					unsafe { slot_val.assume_init_drop() };
				}
			}
		}
		self.generations.clear();
		self.values.clear();
		self.len = 0;
	}

	pub fn iter(&self) -> impl Iterator<Item = (Id, &T)> {
		self.generations.iter().zip(self.values.iter()).enumerate().filter_map(|(index, (&slot_gen, slot_val))| {
			if slot_gen == 0 {
				return None;
			}
			// SAFETY: `slot_gen != 0`, so `slot_val` is initialized.
			let value = unsafe { slot_val.assume_init_ref() };
			Some((Id::from_parts(index as u32, slot_gen), value))
		})
	}

	pub fn iter_mut(&mut self) -> impl Iterator<Item = (Id, &mut T)> {
		self.generations.iter().zip(self.values.iter_mut()).enumerate().filter_map(|(index, (&slot_gen, slot_val))| {
			if slot_gen == 0 {
				return None;
			}
			// SAFETY: `slot_gen != 0`, so `slot_val` is initialized.
			let value = unsafe { slot_val.assume_init_mut() };
			Some((Id::from_parts(index as u32, slot_gen), value))
		})
	}

	pub fn drain(&mut self) -> impl Iterator<Item = (Id, T)> {
		Drain { map: self, index: 0 }
	}
}

struct Drain<'a, Id: ArenaId, T> {
	map: &'a mut IdMap<Id, T>,
	index: usize,
}

impl<Id: ArenaId, T> Iterator for Drain<'_, Id, T> {
	type Item = (Id, T);

	fn next(&mut self) -> Option<Self::Item> {
		while self.index < self.map.generations.len() {
			let idx = self.index;
			self.index += 1;
			let slot_gen = self.map.generations[idx];
			if slot_gen != 0 {
				self.map.generations[idx] = 0;
				self.map.len -= 1;
				// SAFETY: `slot_gen != 0`, so `values[idx]` is initialized and now marked empty.
				let value = unsafe { self.map.values[idx].assume_init_read() };
				return Some((Id::from_parts(idx as u32, slot_gen), value));
			}
		}
		None
	}
}

impl<Id: ArenaId, T> Drop for Drain<'_, Id, T> {
	fn drop(&mut self) {
		self.map.clear();
	}
}

impl<Id: ArenaId, T> Index<Id> for IdMap<Id, T> {
	type Output = T;

	#[inline]
	fn index(&self, id: Id) -> &Self::Output {
		self.get(id).expect("no entry found for Id")
	}
}

impl<Id: ArenaId, T> IndexMut<Id> for IdMap<Id, T> {
	#[inline]
	fn index_mut(&mut self, id: Id) -> &mut Self::Output {
		self.get_mut(id).expect("no entry found for Id")
	}
}
