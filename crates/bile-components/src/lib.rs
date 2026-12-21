use std::marker::PhantomData;

use bevy::{
	ecs::component::{ComponentId, ComponentIdFor},
	prelude::*,
};
use bevy_trait_query::RegisterExt;
use bile_data::{
	BileDataSchedule, BileDataSystemSet, DataType, DirtyState, IdMap, ParamId,
	dyn_system_params::{DynParam, RegisterDynParam},
	simple::api::{CancelArgs, DirtyDataArgs, DynStorageFulfillerParams, DynStorageRequesterParams, StorageFulfillerAPI, StorageFulfillerParams, StoragePassDataArgs, StorageRequestArgs, StorageRequesterAPI, StorageRequesterParams},
	simple::diff as diff_api,
	simple::storage::{Fulfillers, Fulfilling, MissBatch, Requesters, StorageRequests},
};
use rustc_hash::{FxHashMap, FxHashSet};
use small_map::FxSmallMap;
use smallvec::SmallVec;

pub trait ComponentData: DataType<Data = Option<Self::Component>> {
	type Component: Component + Clone;
}

#[derive(Debug, Clone, Copy, Message)]
pub struct ComponentResolved {
	pub entity: Entity,
	pub component: ComponentId,
}

#[derive(Resource, Default)]
struct ComponentDataRegistry {
	wants_by_component: FxHashMap<ComponentId, Vec<(ComponentId, fn(&mut EntityWorldMut))>>,
}

#[derive(Component)]
pub struct Want<DT: ComponentData> {
	params: DT::Params,
	count: u32,
	resolved: bool,
}

impl<DT: ComponentData> Want<DT> {
	pub fn new(params: DT::Params) -> Self { Self { params, count: 1, resolved: false } }
	pub fn increment(&mut self) { self.count += 1; }
	pub fn params(&self) -> &DT::Params { &self.params }
	pub fn is_resolved(&self) -> bool { self.resolved }
}

// ============================ Wanting ============================

fn has_other_want(entity: &mut EntityWorldMut, component: ComponentId, want: ComponentId) -> bool {
	let id = entity.id();
	entity.world_scope(|world| {
		let entity_ref = world.entity(id);
		world.resource::<ComponentDataRegistry>()
			.wants_by_component
			.get(&component)
			.is_some_and(|wants| wants.iter().any(|&(other, _)| other != want && entity_ref.contains_id(other)))
	})
}

fn find_unwant(entity: &mut EntityWorldMut, component: ComponentId) -> Option<fn(&mut EntityWorldMut)> {
	let id = entity.id();
	entity.world_scope(|world| {
		let entity_ref = world.entity(id);
		world.resource::<ComponentDataRegistry>()
			.wants_by_component
			.get(&component)?
			.iter()
			.find(|&&(want, _)| entity_ref.contains_id(want))
			.map(|&(_, unwant)| unwant)
	})
}

pub fn want<DT: ComponentData>(entity: &mut EntityWorldMut, params: DT::Params) {
	if let Some(mut want) = entity.get_mut::<Want<DT>>() {
		assert!(want.params == params, "an entity can only want a component with one set of params");
		want.bypass_change_detection().count += 1;
		return;
	}
	let (component, want) = entity.world_scope(|world| (world.register_component::<DT::Component>(), world.register_component::<Want<DT>>()));
	assert!(
		!has_other_want(entity, component, want),
		"an entity can only want a component from one data type",
	);
	entity.insert(Want::<DT>::new(params));
}

pub fn unwant<DT: ComponentData>(entity: &mut EntityWorldMut) {
	let Some(mut want) = entity.get_mut::<Want<DT>>() else {
		bevy::log::warn!("Negative want on component. This should not happen with correct usage.");
		return;
	};
	let want = want.bypass_change_detection();
	want.count -= 1;
	if want.count == 0 {
		entity.remove::<(Want<DT>, DT::Component)>();
	}
}

pub fn unwant_by_id(entity: &mut EntityWorldMut, component: ComponentId) {
	match find_unwant(entity, component) {
		Some(unwant) => unwant(entity),
		None => bevy::log::warn!("Negative want on component. This should not happen with correct usage."),
	}
}

pub trait WantCommands {
	fn want<DT: ComponentData>(&mut self, params: DT::Params) -> &mut Self;
	fn unwant<DT: ComponentData>(&mut self) -> &mut Self;
	fn unwant_by_id(&mut self, component: ComponentId) -> &mut Self;
}

impl WantCommands for EntityCommands<'_> {
	fn want<DT: ComponentData>(&mut self, params: DT::Params) -> &mut Self {
		self.queue(move |mut entity: EntityWorldMut| want::<DT>(&mut entity, params))
	}
	fn unwant<DT: ComponentData>(&mut self) -> &mut Self {
		self.queue_silenced(|mut entity: EntityWorldMut| unwant::<DT>(&mut entity))
	}
	fn unwant_by_id(&mut self, component: ComponentId) -> &mut Self {
		self.queue_silenced(move |mut entity: EntityWorldMut| unwant_by_id(&mut entity, component))
	}
}

// ============================ Component Storage ============================

/// Keeps wanted data only in the components of the entities that want it, and other data in a column for the
/// requesters, so it is never stored twice. The data is moved to where it is kept at the end of the bile update.
/// Requesters can request the data either way. The wants are its own requests, it is their requester.
#[derive(Resource)]
pub struct ComponentStorage<DT: ComponentData> {
	entity: Entity, // The resource entity, the storage knows the wants by it
	entries: IdMap<ParamId, Entry<DT>>,
	requests: StorageRequests<DT>,
	moved: FxHashSet<ParamId>,       // the components are updated at the end of the bile update
	unsatisfied: FxHashSet<ParamId>, // they may want data that is not up to date
	released: FxHashSet<ParamId>,    // nothing wants them anymore, their request is cancelled next
}

struct Entry<DT: ComponentData> {
	wanting: FxHashSet<Entity>,
	holders: FxHashSet<Entity>, // the wanting entities whose component is the data, or older data
	stored: Option<(DirtyState, Location<DT>)>, // None until a node passed the data
}

enum Location<DT: ComponentData> {
	Column(DT::Data),
	Components,
}

impl<DT: ComponentData> Default for Entry<DT> {
	fn default() -> Self { Self { wanting: FxHashSet::default(), holders: FxHashSet::default(), stored: None } }
}

impl<DT: ComponentData> ComponentStorage<DT> {
	fn get(&self, components: &Query<&DT::Component>, param_id: ParamId) -> Option<(DirtyState, DT::Data)> {
		let entry = self.entries.get(param_id)?;
		let (dirty_state, location) = entry.stored.as_ref()?;
		let data = match location {
			Location::Column(data) => data.clone(),
			Location::Components => components.get(*entry.holders.iter().next()?).ok().cloned(),
		};
		Some((*dirty_state, data))
	}
	// The components keep the older data until the new data is up to date
	fn store(&mut self, param_id: ParamId, dirty_state: DirtyState, data: DT::Data) {
		self.entries.get_or_default(param_id).stored = Some((dirty_state, Location::Column(data)));
		self.moved.insert(param_id);
		self.unsatisfied.insert(param_id);
	}
	fn want(&mut self, params: &DT::Params, entity: Entity) {
		let param_id = self.requests.allocate(params);
		let entry = self.entries.get_or_default(param_id);
		entry.wanting.insert(entity);
		// Its request counts right away, so the data is kept if every requester cancels before the Request stage
		let served = matches!(entry.stored, Some((DirtyState::UpToDate, _))).then_some(DirtyState::UpToDate);
		self.requests.request(self.entity, param_id, DirtyState::UpToDate, served);
		self.moved.insert(param_id);
		self.unsatisfied.insert(param_id);
	}
	// `data` is what the component of the entity was
	fn unwant(&mut self, params: &DT::Params, entity: Entity, data: DT::Data) {
		let Some(param_id) = self.requests.id(params) else { return; };
		let Some(entry) = self.entries.get_mut(param_id) else { return; };
		entry.wanting.remove(&entity);
		// The last holder takes the data with it, so it is moved back to the column.
		if entry.holders.remove(&entity) && entry.holders.is_empty() && let Some((_, location @ Location::Components)) = &mut entry.stored {
			*location = Location::Column(data);
		}
		if entry.wanting.is_empty() {
			self.released.insert(param_id);
		}
	}
	// Drops the entry if nothing wants or requests it anymore
	fn release_unused(&mut self, param_id: ParamId) {
		if self.entries.get(param_id).is_some_and(|entry| entry.wanting.is_empty()) && !self.requests.is_requested(param_id) {
			self.entries.remove(param_id);
			self.requests.remove_entry(param_id);
		}
	}
}

pub struct ComponentRequesterSystemParams<DT: ComponentData>(PhantomData<DT>);

impl<DT: ComponentData> DynParam<StorageRequesterParams<DT>> for ComponentRequesterSystemParams<DT> {
	type Param = (Fulfillers<'static, 'static, DT>, Query<'static, 'static, &'static DT::Component>);
}

pub struct ComponentFulfillerSystemParams<DT: ComponentData>(PhantomData<DT>);

impl<DT: ComponentData> DynParam<StorageFulfillerParams<DT>> for ComponentFulfillerSystemParams<DT> {
	type Param = Requesters<'static, 'static, DT>;
}

impl<DT: ComponentData> StorageRequesterAPI<DT> for ComponentStorage<DT> {
	fn request(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		requester: Entity,
		requests: &[StorageRequestArgs<'_, DT>],
	) -> SmallVec<[(ParamId, Option<(DT::Data, DirtyState)>); 1]> {
		let mut out: SmallVec<[(ParamId, Option<(DT::Data, DirtyState)>); 1]> = SmallVec::with_capacity(requests.len());
		let (mut fulfillers, components) = storage_params.get::<ComponentRequesterSystemParams<DT>>();
		let mut misses = MissBatch::default();

		for (idx, request) in requests.iter().enumerate() {
			let param_id = self.requests.allocate(request.params);
			if let Some((dirty_state, data)) = self.get(&components, param_id) && dirty_state >= request.allowed_tick {
				self.requests.request(requester, param_id, request.allowed_tick, Some(dirty_state));
				out.push((param_id, Some((data, dirty_state))));
				continue;
			}
			self.requests.request(requester, param_id, request.allowed_tick, None);
			out.push((param_id, None));
			if self.requests.is_in_flight(param_id, request.allowed_tick) {
				continue;
			}
			let entries = &self.entries;
			let storage_requests = &self.requests;
			misses.push(idx, param_id, request.allowed_tick, || {
				let entry = entries.get(param_id)?;
				let (_, location) = entry.stored.as_ref()?;
				let data = match location {
					Location::Column(data) => data.clone(),
					Location::Components => components.get(*entry.holders.iter().next()?).ok().cloned(),
				};
				Some((data, storage_requests.diffs(param_id, request.allowed_tick)?))
			});
		}

		if !misses.param_ids.is_empty() {
			let results = fulfillers.request(&self.requests, &mut misses);
			for (miss_idx, fulfilling) in results.into_iter().enumerate() {
				let Some(fulfilling) = fulfilling else { continue; };
				let targets = &misses.targets[miss_idx];
				let param_id = misses.param_ids[miss_idx];
				let allowed_tick = misses.allowed_ticks[miss_idx];
				let diffs_len = misses.diffs_lens[miss_idx];
				match fulfilling {
					Fulfilling::Applied(data) => {
						let dirty_state = self.requests.applied(param_id, diffs_len);
						self.store(param_id, dirty_state, data.clone());
						let mut remaining = targets.len();
						let mut data = Some(data);
						for &req_idx in targets {
							self.requests.request(requester, param_id, requests[req_idx].allowed_tick, Some(dirty_state));
							remaining -= 1;
							let item_data = if remaining == 0 {
								data.take().expect("last target")
							} else {
								data.as_ref().expect("still present").clone()
							};
							out[req_idx].1 = Some((item_data, dirty_state));
						}
					}
					Fulfilling::Applying(diff_fulfiller) => self.requests.diffing(param_id, allowed_tick, diff_fulfiller, diffs_len),
					Fulfilling::Requested(fulfiller) => self.requests.passed_on(param_id, allowed_tick, fulfiller),
				}
			}
		}

		for (idx, request) in requests.iter().enumerate() {
			if out[idx].1.is_some() { continue; }
			let param_id = out[idx].0;
			if let Some((dirty_state, data)) = self.get(&components, param_id) && dirty_state >= request.allowed_tick {
				self.requests.request(requester, param_id, request.allowed_tick, Some(dirty_state));
				out[idx].1 = Some((data, dirty_state));
			}
		}
		out
	}

	fn cancel(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		requester: Entity,
		cancels: &[CancelArgs],
	) {
		let mut cancel_grouped: SmallVec<[(Entity, ParamId, DirtyState, Option<u64>); 8]> = SmallVec::new();
		let mut cancel_raw: SmallVec<[(Entity, DirtyState, Option<u64>); 8]> = SmallVec::new();
		for &CancelArgs { param_id, latest, oldest } in cancels {
			cancel_raw.clear();
			self.requests.cancel_into(requester, param_id, latest, oldest, &mut cancel_raw);
			self.release_unused(param_id);
			for (fulfiller, latest, oldest) in cancel_raw.drain(..) {
				cancel_grouped.push((fulfiller, param_id, latest, oldest));
			}
		}
		if !cancel_grouped.is_empty() {
			storage_params.get::<ComponentRequesterSystemParams<DT>>().0.cancel(&mut cancel_grouped);
		}
	}
}

impl<DT: ComponentData> StorageFulfillerAPI<DT> for ComponentStorage<DT> {
	fn pass_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		fulfiller: Entity,
		passes: &mut [Option<StoragePassDataArgs<DT>>],
	) {
		let mut accepted: SmallVec<[(usize, DirtyState); 8]> = SmallVec::new();
		let mut deliveries: SmallVec<[(Entity, usize, DirtyState); 8]> = SmallVec::new();
		let mut batch_ticks: FxSmallMap<8, ParamId, DirtyState> = FxSmallMap::default();
		for (idx, pass_slot) in passes.iter_mut().enumerate() {
			let Some(pass) = pass_slot.as_ref() else { continue; };
			let Some(dirty_state) = self.requests.answered(fulfiller, pass.param_id, pass.dirty_state) else {
				*pass_slot = None;
				continue;
			};
			let existing_tick = batch_ticks.get(&pass.param_id).copied()
				.or_else(|| self.entries.get(pass.param_id).and_then(|entry| entry.stored.as_ref()).map(|(stored, _)| *stored));
			if existing_tick.is_some_and(|stored| stored > dirty_state) {
				*pass_slot = None;
				continue;
			}
			// The wants are not requesters, they get the data at the end of the bile update
			let Some(requesters) = self.requests.pass_data(fulfiller, pass.param_id, dirty_state) else {
				*pass_slot = None;
				continue;
			};
			for requester in requesters {
				deliveries.push((requester, idx, dirty_state));
			}
			batch_ticks.insert(pass.param_id, dirty_state);
			accepted.push((idx, dirty_state));
		}
		if !deliveries.is_empty() {
			storage_params.get::<ComponentFulfillerSystemParams<DT>>().pass_data(&mut deliveries, passes);
		}
		for (idx, dirty_state) in accepted {
			let pass = passes[idx].take().expect("accepted pass must be Some");
			self.store(pass.param_id, dirty_state, pass.data);
		}
	}

	fn dirty_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		dirtied: &[DirtyDataArgs<'_, DT>],
	) {
		let mut deliveries: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
		for (idx, &DirtyDataArgs { param_id, last_clean_tick, diff }) in dirtied.iter().enumerate() {
			if !self.requests.has_dirty(param_id, last_clean_tick) && let Some((dirty_state, _)) = self.entries.get_mut(param_id).and_then(|entry| entry.stored.as_mut()) {
				*dirty_state = (*dirty_state).min(DirtyState::Dirty { tick: last_clean_tick });
				self.unsatisfied.insert(param_id);
			}
			let Some(requesters) = self.requests.dirty_data(param_id, last_clean_tick, diff) else { continue; };
			for requester in requesters {
				deliveries.push((requester, idx));
			}
		}
		if !deliveries.is_empty() {
			storage_params.get::<ComponentFulfillerSystemParams<DT>>().dirty_data(&mut deliveries, dirtied);
		}
	}
}

impl<DT: ComponentData> diff_api::StorageDiffFulfillerAPI<DT> for ComponentStorage<DT> {
	fn pass_diff_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		fulfiller: Entity,
		passes: &mut [Option<diff_api::StorageDiffPassDataArgs<DT>>],
	) {
		let mut accepted: SmallVec<[(usize, DirtyState); 8]> = SmallVec::new();
		let mut deliveries: SmallVec<[(Entity, usize, DirtyState); 8]> = SmallVec::new();
		let mut batch_ticks: FxSmallMap<8, ParamId, DirtyState> = FxSmallMap::default();
		for (idx, pass_slot) in passes.iter_mut().enumerate() {
			let Some(pass) = pass_slot.as_ref() else { continue; };
			let Some(dirty_state) = self.requests.diff_answered(fulfiller, pass.param_id) else {
				*pass_slot = None;
				continue;
			};
			let existing_tick = batch_ticks.get(&pass.param_id).copied()
				.or_else(|| self.entries.get(pass.param_id).and_then(|entry| entry.stored.as_ref()).map(|(stored, _)| *stored));
			if existing_tick.is_some_and(|stored| stored > dirty_state) {
				*pass_slot = None;
				continue;
			}
			// The wants are not requesters, they get the data at the end of the bile update
			let Some(requesters) = self.requests.pass_data(fulfiller, pass.param_id, dirty_state) else {
				*pass_slot = None;
				continue;
			};
			for requester in requesters {
				deliveries.push((requester, idx, dirty_state));
			}
			batch_ticks.insert(pass.param_id, dirty_state);
			accepted.push((idx, dirty_state));
		}
		if !deliveries.is_empty() {
			storage_params.get::<ComponentFulfillerSystemParams<DT>>().pass_diff_data(&mut deliveries, passes);
		}
		for (idx, dirty_state) in accepted {
			let pass = passes[idx].take().expect("accepted pass must be Some");
			self.store(pass.param_id, dirty_state, pass.data);
		}
	}
}

fn cancel_unwanted<DT: ComponentData>(mut storage: ResMut<ComponentStorage<DT>>, mut storage_params: DynStorageRequesterParams<DT>) {
	let storage = &mut *storage;
	let cancels: SmallVec<[CancelArgs; 8]> = std::mem::take(&mut storage.released)
		.into_iter()
		// wanted again
		.filter(|&param_id| !storage.entries.get(param_id).is_some_and(|entry| !entry.wanting.is_empty()))
		.map(|param_id| CancelArgs { param_id, latest: DirtyState::UpToDate, oldest: None })
		.collect();
	if !cancels.is_empty() {
		storage.cancel(&mut storage_params, storage.entity, &cancels);
	}
}

fn pass_applied<DT: ComponentData>(mut storage: ResMut<ComponentStorage<DT>>, mut requesters: Requesters<DT>, components: Query<&DT::Component>) {
	let mut entries: SmallVec<[(ParamId, DirtyState, DT::Data); 8]> = SmallVec::new();
	let mut deliveries: SmallVec<[(Entity, usize, DirtyState); 8]> = SmallVec::new();
	for param_id in storage.requests.take_applied() {
		let Some((dirty_state, data)) = storage.get(&components, param_id) else { continue; };
		let Some(satisfied) = storage.requests.satisfied(param_id, dirty_state) else { continue; };
		let idx = entries.len();
		let mut any = false;
		for requester in satisfied {
			deliveries.push((requester, idx, dirty_state));
			any = true;
		}
		if any {
			entries.push((param_id, dirty_state, data));
		}
	}
	if !deliveries.is_empty() {
		let stored_refs: SmallVec<[(ParamId, &DT::Data); 8]> = entries.iter().map(|(param_id, _, data)| (*param_id, data)).collect();
		requesters.pass_stored(&mut deliveries, &stored_refs);
	}
}

// What the data of a diff applier was too old for
fn request_again<DT: ComponentData>(mut storage: ResMut<ComponentStorage<DT>>, mut storage_params: DynStorageRequesterParams<DT>) {
	let storage = &mut *storage;
	let (mut fulfillers, components) = storage_params.get::<ComponentRequesterSystemParams<DT>>();
	let mut misses = MissBatch::default();
	for (param_id, allowed_tick) in storage.requests.take_fell_short() {
		// Not if the stored data is enough by now, the requesters that wait get that in the PassData stage
		if storage.entries.get(param_id).and_then(|entry| entry.stored.as_ref()).is_some_and(|(stored, _)| *stored >= allowed_tick) { continue; }
		if !storage.requests.is_waited(param_id, allowed_tick) || storage.requests.is_in_flight(param_id, allowed_tick) { continue; }
		let idx = misses.param_ids.len();
		let entries = &storage.entries;
		let storage_requests = &storage.requests;
		misses.push(idx, param_id, allowed_tick, || {
			let entry = entries.get(param_id)?;
			let (_, location) = entry.stored.as_ref()?;
			let data = match location {
				Location::Column(data) => data.clone(),
				Location::Components => components.get(*entry.holders.iter().next()?).ok().cloned(),
			};
			Some((data, storage_requests.diffs(param_id, allowed_tick)?))
		});
	}
	if misses.param_ids.is_empty() { return; }
	let results = fulfillers.request(&storage.requests, &mut misses);
	for (miss_idx, fulfilling) in results.into_iter().enumerate() {
		let Some(fulfilling) = fulfilling else { continue; };
		let param_id = misses.param_ids[miss_idx];
		let allowed_tick = misses.allowed_ticks[miss_idx];
		let diffs_len = misses.diffs_lens[miss_idx];
		match fulfilling {
			Fulfilling::Applied(data) => {
				let dirty_state = storage.requests.applied(param_id, diffs_len);
				storage.store(param_id, dirty_state, data);
			}
			Fulfilling::Applying(diff_fulfiller) => storage.requests.diffing(param_id, allowed_tick, diff_fulfiller, diffs_len),
			Fulfilling::Requested(fulfiller) => storage.requests.passed_on(param_id, allowed_tick, fulfiller),
		}
	}
}

// The wants keep their component up to date
fn request_wanted<DT: ComponentData>(mut storage: ResMut<ComponentStorage<DT>>, mut storage_params: DynStorageRequesterParams<DT>) {
	let storage = &mut *storage;
	let params_list: SmallVec<[DT::Params; 8]> = std::mem::take(&mut storage.unsatisfied)
		.into_iter()
		.filter(|&param_id| storage.entries.get(param_id).is_some_and(|entry| !entry.wanting.is_empty()))
		.filter_map(|param_id| storage.requests.params(param_id).cloned())
		.collect();
	if params_list.is_empty() { return; }
	let requests: SmallVec<[StorageRequestArgs<'_, DT>; 8]> = params_list.iter()
		.map(|params| StorageRequestArgs { params, allowed_tick: DirtyState::UpToDate })
		.collect();
	storage.request(&mut storage_params, storage.entity, &requests);
}

// Right away, so a want that moves to another entity in the same frame keeps the data
fn want_added<DT: ComponentData>(add: On<Add<Want<DT>>>, wants: Query<&Want<DT>>, mut storage: ResMut<ComponentStorage<DT>>) {
	storage.want(&wants.get(add.entity).expect("It was just added").params, add.entity);
}

fn unwant_removed<DT: ComponentData>(
	remove: On<Remove<Want<DT>>>,
	wants: Query<(&Want<DT>, Option<&DT::Component>)>,
	mut storage: ResMut<ComponentStorage<DT>>,
) {
	let (want, component) = wants.get(remove.entity).expect("The Want is only removed after this");
	storage.unwant(&want.params, remove.entity, component.cloned());
}

// Moves the up to date data that is wanted from the column into the components of the entities that want it, after
// everything else in the bile update.
fn update_components<DT: ComponentData>(
	mut commands: Commands,
	component: ComponentIdFor<DT::Component>,
	mut storage: ResMut<ComponentStorage<DT>>,
	components: Query<&DT::Component>,
	mut wants: Query<&mut Want<DT>>,
	mut resolved: MessageWriter<ComponentResolved>,
) {
	let storage = &mut *storage;
	for param_id in std::mem::take(&mut storage.moved) {
		let Some(entry) = storage.entries.get_mut(param_id) else { continue; };
		if entry.wanting.is_empty() { continue; }
		let (data, entities): (DT::Data, Vec<Entity>) = match &mut entry.stored {
			Some((DirtyState::UpToDate, location @ Location::Column(_))) => {
				let Location::Column(data) = std::mem::replace(location, Location::Components) else { unreachable!() };
				entry.holders.clear();
				(data, entry.wanting.iter().copied().collect())
			}
			// the entities that want it anew
			Some((DirtyState::UpToDate, Location::Components)) => {
				let Some(&holder) = entry.holders.iter().next() else { continue; };
				(components.get(holder).ok().cloned(), entry.wanting.difference(&entry.holders).copied().collect())
			}
			_ => continue,
		};
		for entity in entities {
			match data.clone() {
				Some(data) => { commands.entity(entity).try_insert(data); }
				None => { commands.entity(entity).try_remove::<DT::Component>(); }
			}
			entry.holders.insert(entity);
			if let Ok(mut want) = wants.get_mut(entity) && !want.resolved {
				want.resolved = true;
				resolved.write(ComponentResolved { entity, component: component.get() });
			}
		}
	}
}

// ============================ Registering ============================

pub trait AddComponentData {
	/// Keeps `DT` in the component storage, so entities can want it as a component. Its nodes are simple nodes.
	fn add_component_data<DT: ComponentData>(&mut self) -> &mut Self;
}

impl AddComponentData for App {
	fn add_component_data<DT: ComponentData>(&mut self) -> &mut Self {
		let component = self.world_mut().register_component::<DT::Component>();
		let want = self.world_mut().register_component::<Want<DT>>();
		self.world_mut().get_resource_or_init::<ComponentDataRegistry>().wants_by_component.entry(component).or_default().push((want, unwant::<DT>));
		self.insert_resource(ComponentStorage::<DT> {
			entity: Entity::PLACEHOLDER,
			entries: IdMap::default(),
			requests: StorageRequests::default(),
			moved: FxHashSet::default(),
			unsatisfied: FxHashSet::default(),
			released: FxHashSet::default(),
		});
		let entity = self.world().resource_entity::<ComponentStorage<DT>>().expect("It was just inserted");
		self.world_mut().resource_mut::<ComponentStorage<DT>>().entity = entity;
		self.add_message::<ComponentResolved>()
			.register_component_as::<dyn StorageRequesterAPI<DT>, ComponentStorage<DT>>()
			.register_component_as::<dyn StorageFulfillerAPI<DT>, ComponentStorage<DT>>()
			.register_component_as::<dyn diff_api::StorageDiffFulfillerAPI<DT>, ComponentStorage<DT>>()
			.register_dyn_param::<StorageRequesterParams<DT>, ComponentRequesterSystemParams<DT>>()
			.register_dyn_param::<StorageFulfillerParams<DT>, ComponentFulfillerSystemParams<DT>>()
			.add_observer(want_added::<DT>)
			.add_observer(unwant_removed::<DT>)
			.add_systems(
				BileDataSchedule,
				(
					cancel_unwanted::<DT>.in_set(BileDataSystemSet::Cancel),
					(request_again::<DT>, request_wanted::<DT>).chain().in_set(BileDataSystemSet::Request),
					pass_applied::<DT>.in_set(BileDataSystemSet::PassData),
					update_components::<DT>.in_set(BileDataSystemSet::Store),
				),
			)
	}
}
