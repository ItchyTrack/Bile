//! Defines column types that are used in different parts of bile APIs to increase preformace.
use bevy::ecs::entity::{Entity, EntityHashMap};
use rustc_hash::FxHashMap;

/// Used to pass values from storage to requesters and fulfillers.
///
/// Internally this stores values once per set of entities to reduce value copies.
///
/// # Example
/// ```
/// # use bevy::ecs::world::World;
/// # use bile_data::column::FanoutColumn;
/// #
/// # let mut world = World::new();
/// let a = world.spawn_empty().id();
/// let b = world.spawn_empty().id();
///
/// let mut column = FanoutColumn::new();
/// column.push(&mut [a, b], vec![1, 2]);
/// column.push(&mut [b, a], vec![3]);
/// column.push(&mut [a], vec![4]);
///
/// let a_values: Vec<_> = column.read(a).copied().collect();
/// let b_values: Vec<_> = column.read(b).copied().collect();
///
/// assert_eq!(a_values, vec![1, 2, 3, 4]);
/// assert_eq!(b_values, vec![1, 2, 3]);
///
/// column.clear();
/// assert_eq!(column.read(a).count(), 0);
/// ```
#[derive(Debug)]
pub struct FanoutColumn<Value> {
	value_buckets: Vec<Vec<Value>>,
	buckets_used: usize,
	entities_to_bucket: FxHashMap<Box<[Entity]>, usize>,
	entity_to_buckets: EntityHashMap<Vec<usize>>,
}

impl<Value> FanoutColumn<Value> {
	/// Makes a new [`FanoutColumn`].
	pub fn new() -> Self {
		Self {
			value_buckets: Default::default(),
			buckets_used: Default::default(),
			entities_to_bucket: Default::default(),
			entity_to_buckets: Default::default(),
		}
	}

	/// Clears all the data while leaving most alocations to be reused.
	pub fn clear(&mut self) {
		for bucket in self.value_buckets[..self.buckets_used].iter_mut() {
			bucket.clear();
		}
		self.buckets_used = 0;
		self.entities_to_bucket.clear();
		self.entity_to_buckets.clear();
	}

	/// Pushes `values` to all of `entities`.
	///
	/// `entities` will be reoreded.
	pub fn push(&mut self, entities: &mut [Entity], values: Vec<Value>) {
		entities.sort_unstable();
		let entities = entities.partition_dedup().0;
		if let Some(&bucket_index) = self.entities_to_bucket.get(entities) {
			self.value_buckets[bucket_index].extend(values);
			return;
		}
		if let Some(bucket) = self.value_buckets.get_mut(self.buckets_used) {
			bucket.extend(values);
		} else {
			self.value_buckets.push(values);
		}
		entities.iter().for_each(|&entity| {
			self.entity_to_buckets.entry(entity).or_default().push(self.buckets_used);
		});
		self.entities_to_bucket.insert(entities.into(), self.buckets_used);
		self.buckets_used += 1;
	}

	/// Reads all of values pushed to `entity`
	pub fn read(&self, entity: Entity) -> impl Iterator<Item = &Value> {
		self.entity_to_buckets.get(&entity).into_iter().flatten()
			.flat_map(|&bucket_index| self.value_buckets[bucket_index].iter())
	}
}

impl<Value> Default for FanoutColumn<Value> {
	fn default() -> Self {
		Self::new()
	}
}
