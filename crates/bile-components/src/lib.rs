use std::marker::PhantomData;

use bevy::{
	ecs::component::{ComponentId, ComponentIdFor},
	prelude::*,
};
use bevy_trait_query::{One, RegisterExt};
use bile_data::{
	BileDataSchedule, BileDataSystemSet, DataType, DirtyState, IdMap, ParamId, ParamIdAllocator, cancel_range::{for_each_unheld_range, in_cancel_range}, dyn_system_params::{DynParam, RegisterDynParam}, setup::DirtiedTick, simple::{api::{
		CancelArgs, CostArgs, DirtyDataArgs, DynFulfillerParams, DynRequesterParams,
		DynStorageFulfillerParams, DynStorageRequesterParams, FailArgs, FulfillerAPI, PassDataArgs,
		RequestArgs, RequesterAPI, StorageFailParams, StorageFulfillerAPI, StorageFulfillerParams,
		StoragePassDataArgs, StorageRequestArgs, StorageRequesterAPI, StorageRequesterParams,
	}, diff as diff_api},
};
use rustc_hash::{FxHashMap, FxHashSet};
use small_map::{FxSmallMap, FxSmallSet};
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
	params: ParamIdAllocator<DT::Params>,
	entries: IdMap<ParamId, Entry<DT>>,
	diffs: diff_api::DiffManager<DT>,
	moved: FxHashSet<ParamId>,       // the components are updated at the end of the bile update
	unsatisfied: FxHashSet<ParamId>, // they may want data that is not up to date
	released: FxHashSet<ParamId>,    // nothing wants them anymore, their request is cancelled next
}

struct Entry<DT: ComponentData> {
	wanting: FxHashSet<Entity>,
	holders: FxHashSet<Entity>, // the wanting entities whose component is the data, or older data
	stored_data: Option<(Location<DT>, DirtyState, Option<Entity>)>, // None until a node passed the data; source is None if kept only for wanting entities
	requesters: FxSmallMap<2, Entity, (SmallVec<[DirtyState; 2]>, Option<DirtyState>)>,
	fulfillers: FxSmallMap<2, Entity, SmallVec<[DirtyState; 2]>>,
}

enum Location<DT: ComponentData> {
	Column(DT::Data),
	Components,
}

impl<DT: ComponentData> Default for Entry<DT> {
	fn default() -> Self {
		Self {
			wanting: FxHashSet::default(),
			holders: FxHashSet::default(),
			stored_data: None,
			requesters: FxSmallMap::default(),
			fulfillers: FxSmallMap::default(),
		}
	}
}

pub struct ComponentRequesterSystemParams<DT: ComponentData>(PhantomData<DT>);

impl<DT: ComponentData> DynParam<StorageRequesterParams<DT>> for ComponentRequesterSystemParams<DT> {
	type Param = (
		ParamSet<'static, 'static, (
			(Query<'static, 'static, (Entity, One<&'static mut dyn FulfillerAPI<DT>>)>, DynFulfillerParams<'static, 'static, DT>),
			(Query<'static, 'static, (Entity, One<&'static mut dyn diff_api::FulfillerAPI<DT>>)>, diff_api::DynFulfillerParams<'static, 'static, DT>),
		)>,
		Query<'static, 'static, &'static DT::Component>,
	);
}

pub struct ComponentFulfillerSystemParams<DT: ComponentData>(PhantomData<DT>);

impl<DT: ComponentData> DynParam<StorageFulfillerParams<DT>> for ComponentFulfillerSystemParams<DT> {
	type Param = (
		Query<'static, 'static, One<&'static mut dyn RequesterAPI<DT>>>,
		DynRequesterParams<'static, 'static, DT>,
	);
}

impl<DT: ComponentData> Entry<DT> {
	/// The requesters that wait for this data, directly or because they wait for newer data from a requester that does. When a
	/// fulfiller of this data failed, they must not be asked for it instead, because they would wait for themselves.
	fn waiting_for(&self, allowed_tick: DirtyState) -> SmallVec<[Entity; 2]> {
		let mut found: SmallVec<[Entity; 2]> = SmallVec::new();
		loop {
			let comes_from_found = |w: &DirtyState| *w > allowed_tick && found.iter().any(|fulfiller| self.fulfillers.get(fulfiller).is_some_and(|passed_on| passed_on.contains(w)));
			let is_next = |waiting: &[DirtyState]| waiting.iter().any(|w| *w == allowed_tick || comes_from_found(w));
			let next = self.requesters.iter().find(|(requester, (waiting, _))| !found.contains(requester) && is_next(waiting));
			let Some((&next, _)) = next else { return found };
			found.push(next);
		}
	}
}

impl<DT: ComponentData> ComponentStorage<DT> {
	/// Requests from the best fulfillers, and returns the indices of the requests that none can fulfill. If a fulfiller
	/// `failed` then that one is not asked, and neither are the requesters that are [waiting for](Entry::waiting_for) the data.
	fn pass_on(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		cost_args: &[CostArgs<'_, DT>],
		failed: Option<Entity>,
	) -> SmallVec<[usize; 1]> {
		let (mut fulfiller_set, components) = storage_params.get::<ComponentRequesterSystemParams<DT>>();
		let mut best: SmallVec<[Option<(f32, Entity, bool)>; 8]> = smallvec::smallvec![None; cost_args.len()];
		let waiting: SmallVec<[SmallVec<[Entity; 2]>; 8]> = cost_args.iter()
			.map(|args| if failed.is_some() { self.entries[args.param_id].waiting_for(args.allowed_tick) } else { SmallVec::new() })
			.collect();
		{
			let (fulfillers, mut fulfiller_params) = fulfiller_set.p0();
			for (entity, fulfiller) in fulfillers.iter() {
				if failed == Some(entity) { continue; }
				let costs = fulfiller.cost(&mut fulfiller_params, cost_args);
				for ((best, cost), waiting) in best.iter_mut().zip(costs).zip(&waiting) {
					if waiting.contains(&entity) { continue; }
					if let Some(cost) = cost && best.is_none_or(|(best_cost, ..)| cost < best_cost) {
						*best = Some((cost, entity, false));
					}
				}
			}
		}

		{
			let (mut diff_fulfillers, mut diff_fulfiller_params) = fulfiller_set.p1();
			let entries = &self.entries;
			self.diffs.dispatch(
				cost_args,
				&mut best,
				|param_id| {
					entries.get(param_id).and_then(|e| e.stored_data.as_ref().map(|(loc, ..)| (e, loc))).is_some_and(|(e, loc)| match loc {
						Location::Column(_) => true,
						Location::Components => e.holders.iter().next().is_some_and(|&holder| components.contains(holder)),
					})
				},
				|param_id| {
					let entry = entries.get(param_id).expect("diff winner has entry");
					match &entry.stored_data.as_ref().expect("diff winner has stored_data").0 {
						Location::Column(data) => data.clone(),
						Location::Components => components.get(*entry.holders.iter().next().expect("diff winner has holder")).ok().cloned(),
					}
				},
				&mut diff_fulfillers,
				&mut diff_fulfiller_params,
			);
		}

		let mut unfulfilled: SmallVec<[usize; 1]> = SmallVec::new();
		let mut reg_winners: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
		for (miss_idx, winner) in best.into_iter().enumerate() {
			match winner {
				Some((_, _, true)) => {}
				Some((_, entity, false)) => reg_winners.push((entity, miss_idx)),
				None => unfulfilled.push(miss_idx),
			}
		}

		if !reg_winners.is_empty() {
			reg_winners.sort_by_key(|(entity, _)| *entity);
			let (mut fulfillers, mut fulfiller_params) = fulfiller_set.p0();
			let mut reg_requests: Vec<RequestArgs<DT>> = Vec::default();
			for chunk in reg_winners.chunk_by(|a, b| a.0 == b.0) {
				let entity = chunk[0].0;
				reg_requests.clear();
				reg_requests.extend(chunk.iter().map(|&(_, idx)| RequestArgs {
						param_id: cost_args[idx].param_id,
						params: cost_args[idx].params.clone(),
						allowed_tick: cost_args[idx].allowed_tick,
				}));
				fulfillers.get_mut(entity).expect("It was just found").1
					.request(&mut fulfiller_params, &mut reg_requests);
				for &(_, miss_idx) in chunk {
					let param_id = cost_args[miss_idx].param_id;
					let allowed_tick = cost_args[miss_idx].allowed_tick;
					let entry = self.entries.get_mut(param_id).expect("param_id must be allocated");
					if let Some(passed_on) = entry.fulfillers.get_mut(&entity) {
						if let Err(pos) = passed_on.binary_search(&allowed_tick) {
							passed_on.insert(pos, allowed_tick);
						}
					} else {
						entry.fulfillers.insert(entity, smallvec::smallvec![allowed_tick]);
					}
				}
			}
		}
		unfulfilled
	}
}

impl<DT: ComponentData> StorageRequesterAPI<DT> for ComponentStorage<DT> {
	fn request(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		requester: Entity,
		requests: &[StorageRequestArgs<'_, DT>],
	) -> SmallVec<[(ParamId, Option<(DT::Data, DirtyState)>); 1]> {
		let mut out: SmallVec<[(ParamId, Option<(DT::Data, DirtyState)>); 1]> = SmallVec::with_capacity(requests.len());
		let (_, components) = storage_params.get::<ComponentRequesterSystemParams<DT>>();

		let mut cost_args: SmallVec<[CostArgs<'_, DT>; 8]> = SmallVec::new();
		let mut seen_misses: FxSmallSet<8, (ParamId, DirtyState)> = FxSmallSet::default();

		for request in requests.iter() {
			let (param_id, _) = self.params.allocate(request.params);
			let entry = self.entries.get_or_default(param_id);
			if let Some((location, dirty_state, _)) = &entry.stored_data
				&& *dirty_state >= request.allowed_tick
			{
				let dirty_state = *dirty_state;
				let data = match location {
					Location::Column(data) => Some(data.clone()),
					Location::Components => entry.holders.iter().next().map(|&holder| components.get(holder).ok().cloned()),
				};
				if let Some(data) = data {
					if let Some((waiting, usage)) = entry.requesters.get_mut(&requester) {
						let count = waiting.partition_point(|&w| w <= dirty_state);
						let mut wanted = request.allowed_tick;
						if count > 0 {
							wanted = wanted.max(waiting[count - 1]);
							waiting.drain(..count);
						}
						*usage = Some(usage.map_or(wanted, |u| u.max(wanted)));
					} else {
						entry.requesters.insert(requester, (SmallVec::new(), Some(request.allowed_tick)));
					}
					out.push((param_id, Some((data, dirty_state))));
					continue;
				}
			}
			if let Some((waiting, _)) = entry.requesters.get_mut(&requester) {
				if let Err(pos) = waiting.binary_search(&request.allowed_tick) {
					waiting.insert(pos, request.allowed_tick);
				}
			} else {
				entry.requesters.insert(requester, (smallvec::smallvec![request.allowed_tick], None));
			}
			out.push((param_id, None));
			let in_flight = entry.fulfillers.iter().any(|(_, passed_on)| passed_on.contains(&request.allowed_tick));
			if in_flight {
				continue;
			}
			let key = (param_id, request.allowed_tick);
			if !seen_misses.insert(key) {
				continue;
			}
			cost_args.push(CostArgs {
				param_id,
				params: request.params,
				allowed_tick: request.allowed_tick,
			});
		}

		if !cost_args.is_empty() {
			let unfulfilled = self.pass_on(storage_params, &cost_args, None);
			assert!(unfulfilled.is_empty(), "No fulfiller of {} can fulfill the request", std::any::type_name::<DT>());
		}
		out
	}

	fn cancel(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		requester: Entity,
		cancels: &[CancelArgs],
	) {
		self.cancel_requests(storage_params, requester, cancels, false);
	}
}

impl<DT: ComponentData> ComponentStorage<DT> {
	/// With `keep_used` only the waiting requests are canceled, and the requester goes on using the data that it has.
	fn cancel_requests(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		requester: Entity,
		cancels: &[CancelArgs],
		keep_used: bool,
	) {
		let mut cancel_grouped: SmallVec<[(Entity, ParamId, DirtyState, Option<DirtiedTick>); 8]> = SmallVec::new();
		let mut cancelled: SmallVec<[DirtyState; 8]> = SmallVec::new();
		let mut cancel_ranges: SmallVec<[(DirtyState, Option<DirtiedTick>); 8]> = SmallVec::new();
		for &CancelArgs { param_id, latest, oldest } in cancels {
			if let Some(entry) = self.entries.get_mut(param_id)
				&& let Some((waiting, usage)) = entry.requesters.get_mut(&requester)
			{
				let prev_len = waiting.len();
				waiting.retain(|w| !in_cancel_range(*w, latest, oldest));
				let waited = waiting.len() != prev_len;
				let used = !keep_used && usage.is_some_and(|usage| in_cancel_range(usage, latest, oldest));
				if used { *usage = None; }
				if waited || used {
					if waiting.is_empty() && usage.is_none() { entry.requesters.remove(&requester); }
					if entry.requesters.is_empty() {
						let fulfillers = std::mem::take(&mut entry.fulfillers);
						self.diffs.clear_param(param_id);
						if let Some((_, _, source)) = &mut entry.stored_data { *source = None; }
						cancel_grouped.extend(
							fulfillers.into_iter()
								.map(|(fulfiller, _)| (fulfiller, param_id, DirtyState::UpToDate, None)),
						);
						if entry.wanting.is_empty() {
							self.params.remove(param_id);
							self.entries.remove(param_id);
						}
					} else {
						let Entry { requesters, fulfillers, stored_data, .. } = entry;
						let source = stored_data.as_ref().and_then(|&(_, dirty_state, source)| source.map(|s| (dirty_state, s)));
						let unwaited = |dirty_state: &DirtyState| in_cancel_range(*dirty_state, latest, oldest) && !requesters.iter().any(|(_, (waiting, _))| waiting.contains(dirty_state));
						if fulfillers.iter().any(|(_, passed_on)| passed_on.iter().any(unwaited)) {
							fulfillers.retain(|&fulfiller, passed_on| {
								cancelled.clear();
								cancelled.extend(passed_on.iter().copied().filter(unwaited));
								let held = passed_on.iter().copied().filter(|dirty_state| !cancelled.contains(dirty_state))
									.chain(source.filter(|&(_, s)| s == fulfiller).map(|(d, _)| d));
								cancel_ranges.clear();
								for_each_unheld_range(held, latest, oldest, |l, o| {
									if cancelled.iter().any(|&dirty_state| in_cancel_range(dirty_state, l, o)) {
										cancel_ranges.push((l, o));
									}
								});
								passed_on.retain(|dirty_state| !cancel_ranges.iter().any(|&(l, o)| in_cancel_range(*dirty_state, l, o)));
								cancel_grouped.extend(cancel_ranges.drain(..).map(|(l, o)| (fulfiller, param_id, l, o)));
								!passed_on.is_empty() || source.is_some_and(|(_, s)| s == fulfiller)
							});
						}
						// The result of the diffs is also passed to requesters that wait for older data
						self.diffs.cancel(param_id, |wanted| in_cancel_range(*wanted, latest, oldest) && !requesters.iter().any(|(_, (waiting, _))| waiting.iter().any(|w| w <= wanted)));
					}
				}
			}
		}
		if !cancel_grouped.is_empty() {
			cancel_grouped.sort_by_key(|(entity, ..)| *entity);
			let mut fulfiller_set = storage_params.get::<ComponentRequesterSystemParams<DT>>().0;
			let (mut fulfillers, mut fulfiller_params) = fulfiller_set.p0();
			let mut args: SmallVec<[CancelArgs; 8]> = SmallVec::new();
			for chunk in cancel_grouped.chunk_by(|a, b| a.0 == b.0) {
				let entity = chunk[0].0;
				if let Ok((_, mut found)) = fulfillers.get_mut(entity) {
					args.clear();
					args.extend(chunk.iter().map(|&(_, param_id, latest, oldest)| CancelArgs {
						param_id,
						latest,
						oldest,
					}));
					found.cancel(&mut fulfiller_params, &args);
				}
			}
		}
	}
}

impl<DT: ComponentData> StorageFulfillerAPI<DT> for ComponentStorage<DT> {
	fn pass_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		fulfiller: Entity,
		passes: &mut Vec<StoragePassDataArgs<DT>>,
	) {
		let mut deliveries: SmallVec<[(Entity, ParamId); 8]> = SmallVec::new();
		for StoragePassDataArgs::<DT> { param_id, dirty_state, data } in passes.drain(..) {
			let Some(entry) = self.entries.get_mut(param_id) else {
				continue;
			};
			let Some(passed_on) = entry.fulfillers.get_mut(&fulfiller) else {
				continue;
			};
			let count = passed_on.partition_point(|&w| w <= dirty_state);
			if count > 0 {
				passed_on.drain(..count);
			}
			let empty = passed_on.is_empty();
			if entry.stored_data.as_ref().is_some_and(|&(_, stored, _)| stored >= dirty_state) {
				if empty && entry.stored_data.as_ref().is_some_and(|&(_, _, source)| source != Some(fulfiller)) {
					entry.fulfillers.remove(&fulfiller);
				}
				continue;
			}
			if let Some((_, _, Some(old_source))) = entry.stored_data.replace((Location::Column(data), dirty_state, Some(fulfiller)))
				&& old_source != fulfiller
				&& entry.fulfillers.get(&old_source).is_some_and(SmallVec::is_empty)
			{
				entry.fulfillers.remove(&old_source);
			}
			self.moved.insert(param_id);
			self.unsatisfied.insert(param_id);
			self.diffs.rebase(param_id, dirty_state);
			// The wants are not requesters, they get the data at the end of the bile update
			entry.requesters.retain(|&requester, (waiting, usage)| {
				let count = waiting.partition_point(|&w| w <= dirty_state);
				if count > 0 {
					*usage = Some(usage.map_or(waiting[count - 1], |u| u.max(waiting[count - 1])));
					waiting.drain(..count);
					deliveries.push((requester, param_id));
				}
				true
			});
		}
		if !deliveries.is_empty() {
			let (mut requesters, mut requester_params) = storage_params.get::<ComponentFulfillerSystemParams<DT>>();
			deliveries.sort_unstable();
			deliveries.dedup();
			let mut args: SmallVec<[PassDataArgs<'_, DT>; 8]> = SmallVec::new();
			for chunk in deliveries.chunk_by(|a, b| a.0 == b.0) {
				let entity = chunk[0].0;
				let Ok(mut requester) = requesters.get_mut(entity) else { continue; };
				args.clear();
				for &(_, param_id) in chunk {
					let Some((Location::Column(data), dirty_state, _)) = self.entries.get(param_id).and_then(|e| e.stored_data.as_ref()) else { continue; };
					args.push(PassDataArgs { param_id, dirty_state: *dirty_state, data });
				}
				requester.pass_data(&mut requester_params, &args);
			}
		}
	}

	fn dirty_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		dirtied: &[DirtyDataArgs<'_, DT>],
	) {
		let mut deliveries: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
		for (idx, &DirtyDataArgs { param_id, dirtied_tick, diff }) in dirtied.iter().enumerate() {
			let Some(entry) = self.entries.get_mut(param_id) else { continue; };
			if let Some((_, stored, _)) = &mut entry.stored_data {
				*stored = (*stored).min(DirtyState::Dirty(dirtied_tick));
				self.unsatisfied.insert(param_id);
				self.diffs.record_dirty(param_id, dirtied_tick, diff);
			}
			for (&requester, _) in entry.requesters.iter() {
				deliveries.push((requester, idx));
			}
		}
		if !deliveries.is_empty() {
			let (mut requesters, mut requester_params) = storage_params.get::<ComponentFulfillerSystemParams<DT>>();
			deliveries.sort_by_key(|(entity, ..)| *entity);
			let mut args: SmallVec<[DirtyDataArgs<'_, DT>; 8]> = SmallVec::new();
			for chunk in deliveries.chunk_by(|a, b| a.0 == b.0) {
				let entity = chunk[0].0;
				let Ok(mut requester) = requesters.get_mut(entity) else { continue; };
				args.clear();
				for &(_, idx) in chunk {
					let dirty = &dirtied[idx];
					args.push(DirtyDataArgs {
						param_id: dirty.param_id,
						dirtied_tick: dirty.dirtied_tick,
						diff: dirty.diff,
					});
				}
				requester.dirty_data(&mut requester_params, &args);
			}
		}
	}

	fn fail(&mut self, storage_params: &mut StorageFailParams<DT>, fulfiller: Entity, fails: &[FailArgs]) {
		let current_tick = storage_params.p2().dirtied_tick();
		let mut dirtied: SmallVec<[DirtyDataArgs<'_, DT>; 8]> = SmallVec::new();
		let mut waited: SmallVec<[(FailArgs, DT::Params, DirtyState); 8]> = SmallVec::new();
		for &args in fails {
			let FailArgs { param_id, oldest } = args;
			let Some(entry) = self.entries.get_mut(param_id) else { continue; };
			let Some(passed_on) = entry.fulfillers.get_mut(&fulfiller) else { continue; };
			passed_on.retain(|dirty_state| !args.fails(*dirty_state));
			if passed_on.is_empty() { entry.fulfillers.remove(&fulfiller); }
			let is_source = entry.stored_data.as_ref().is_some_and(|&(_, _, source)| source == Some(fulfiller));
			let dirtied_tick = is_source.then_some(oldest.unwrap_or(current_tick));
			dirtied.extend(dirtied_tick.map(|dirtied_tick| DirtyDataArgs { param_id, dirtied_tick, diff: None }));

			let params = self.params.get(param_id).expect("param_id must be allocated");
			let mut seen: FxSmallSet<2, DirtyState> = FxSmallSet::default();
			for &allowed_tick in entry.requesters.iter().flat_map(|(_, (waiting, _))| waiting) {
				// The data stays dirty from `dirtied_tick` on, so diffs that are being applied only help if that is fresh enough
				let in_flight = entry.fulfillers.iter().any(|(_, passed_on)| passed_on.contains(&allowed_tick))
					|| self.diffs.is_in_flight(param_id, allowed_tick) && dirtied_tick.is_none_or(|tick| DirtyState::Dirty(tick) >= allowed_tick);
				if args.fails(allowed_tick) && !in_flight && seen.insert(allowed_tick) {
					waited.push((args, params.clone(), allowed_tick));
				}
			}
		}
		if !dirtied.is_empty() { self.dirty_data(&mut storage_params.p1(), &dirtied); }
		if waited.is_empty() { return; }

		// Newest first, because `waiting_for` has to know who was asked for the newer data when the older data is requested
		waited.sort_by_key(|(.., allowed_tick)| std::cmp::Reverse(*allowed_tick));
		let mut unfulfilled: SmallVec<[(FailArgs, DirtyState); 8]> = SmallVec::new();
		for chunk in waited.chunk_by(|a, b| a.2 == b.2) {
			let cost_args: SmallVec<[CostArgs<'_, DT>; 8]> = chunk.iter()
				.map(|(args, params, allowed_tick)| CostArgs { param_id: args.param_id, params, allowed_tick: *allowed_tick })
				.collect();
			let indices = self.pass_on(&mut storage_params.p0(), &cost_args, Some(fulfiller));
			unfulfilled.extend(indices.into_iter().map(|idx| (chunk[idx].0, chunk[idx].2)));
		}
		unfulfilled.sort_by_key(|(args, _)| args.param_id);
		let mut failed: SmallVec<[(Entity, FailArgs); 8]> = SmallVec::new();
		for chunk in unfulfilled.chunk_by(|a, b| a.0 == b.0) {
			let args = chunk[0].0;
			let ticks: SmallVec<[DirtyState; 2]> = chunk.iter().map(|&(_, allowed_tick)| allowed_tick).collect();
			let entry = self.entries.get(args.param_id).expect("It is still waited for");
			failed.extend(entry.requesters.iter().filter_map(|(&requester, (waiting, _))| Some((requester, args.for_requester(waiting, &ticks)?))));
		}
		for &(requester, args) in &failed {
			self.cancel_requests(&mut storage_params.p0(), requester, &[CancelArgs { param_id: args.param_id, latest: DirtyState::UpToDate, oldest: args.oldest }], true);
			if requester == self.entity { self.unsatisfied.insert(args.param_id); }
		}
		failed.sort_by_key(|(requester, _)| *requester);
		let mut fulfiller_params = storage_params.p1();
		let (mut requesters, mut requester_params) = fulfiller_params.get::<ComponentFulfillerSystemParams<DT>>();
		for chunk in failed.chunk_by(|a, b| a.0 == b.0) {
			let Ok(mut requester) = requesters.get_mut(chunk[0].0) else { continue };
			let args: SmallVec<[FailArgs; 8]> = chunk.iter().map(|&(_, args)| args).collect();
			requester.fail(&mut requester_params, &args);
		}
	}
}

impl<DT: ComponentData> diff_api::StorageDiffFulfillerAPI<DT> for ComponentStorage<DT> {
	fn pass_diff_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		fulfiller: Entity,
		passes: &mut Vec<diff_api::StorageDiffPassDataArgs<DT>>,
	) {
		let mut deliveries: SmallVec<[(Entity, ParamId); 8]> = SmallVec::new();
		for diff_api::StorageDiffPassDataArgs::<DT> { param_id, last_applied_tick, data } in passes.drain(..) {
			let Some(entry) = self.entries.get_mut(param_id) else { continue; };
			let Some((store_data_location, stored_data, _)) = &mut entry.stored_data else { continue; };
			let Some(dirty_state) = self.diffs.accept_pass(fulfiller, param_id, last_applied_tick, *stored_data) else { continue; };
			*store_data_location = Location::Column(data);
			*stored_data = dirty_state;
			self.moved.insert(param_id);
			self.unsatisfied.insert(param_id);
			// The wants are not requesters, they get the data at the end of the bile update
			entry.requesters.retain(|&requester, (waiting, usage)| {
				let count = waiting.partition_point(|&w| w <= dirty_state);
				if count > 0 {
					*usage = Some(usage.map_or(waiting[count - 1], |u| u.max(waiting[count - 1])));
					waiting.drain(..count);
					deliveries.push((requester, param_id));
				}
				true
			});
		}
		if !deliveries.is_empty() {
			let (mut requesters, mut requester_params) = storage_params.get::<ComponentFulfillerSystemParams<DT>>();
			deliveries.sort_unstable();
			deliveries.dedup();
			let mut args: SmallVec<[PassDataArgs<'_, DT>; 8]> = SmallVec::new();
			for chunk in deliveries.chunk_by(|a, b| a.0 == b.0) {
				let entity = chunk[0].0;
				let Ok(mut requester) = requesters.get_mut(entity) else { continue; };
				args.clear();
				for &(_, param_id) in chunk {
					let Some((Location::Column(data), dirty_state, _)) = self.entries.get(param_id).and_then(|e| e.stored_data.as_ref()) else { continue; };
					args.push(PassDataArgs { param_id, dirty_state: *dirty_state, data });
				}
				requester.pass_data(&mut requester_params, &args);
			}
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
	for CancelArgs { param_id, .. } in cancels {
		// A failed request can leave an entry without requesters, because components still want it
		if storage.entries.get(param_id).is_some_and(|entry| entry.requesters.is_empty()) {
			storage.params.remove(param_id);
			storage.entries.remove(param_id);
		}
	}
}

// The wants keep their component up to date
fn request_wanted<DT: ComponentData>(mut storage: ResMut<ComponentStorage<DT>>, mut storage_params: DynStorageRequesterParams<DT>) {
	let storage = &mut *storage;
	let params_list: SmallVec<[DT::Params; 8]> = std::mem::take(&mut storage.unsatisfied)
		.into_iter()
		.filter(|&param_id| storage.entries.get(param_id).is_some_and(|entry| !entry.wanting.is_empty()))
		.filter_map(|param_id| storage.params.get(param_id).cloned())
		.collect();
	if params_list.is_empty() { return; }
	let requests: SmallVec<[StorageRequestArgs<'_, DT>; 8]> = params_list.iter()
		.map(|params| StorageRequestArgs { params, allowed_tick: DirtyState::UpToDate })
		.collect();
	storage.request(&mut storage_params, storage.entity, &requests);
}

// Right away, so a want that moves to another entity in the same frame keeps the data
fn want_added<DT: ComponentData>(add: On<Add<Want<DT>>>, wants: Query<&Want<DT>>, mut storage: ResMut<ComponentStorage<DT>>) {
	let params = &wants.get(add.entity).expect("It was just added").params;
	let storage = &mut *storage;
	let (param_id, inserted) = storage.params.allocate(params);
	let entry = if inserted {
		storage.entries.insert(param_id, Entry::default());
		storage.entries.get_mut(param_id).expect("just inserted")
	} else {
		storage.entries.get_or_default(param_id)
	};
	entry.wanting.insert(add.entity);
	// Its request counts right away, so the data is kept if every requester cancels before the Request stage
	let served = entry.stored_data.as_ref().is_some_and(|&(_, stored, _)| stored == DirtyState::UpToDate);
	let requester = storage.entity;
	if let Some((waiting, usage)) = entry.requesters.get_mut(&requester) {
		if served {
			let count = waiting.partition_point(|&w| w <= DirtyState::UpToDate);
			let mut wanted = DirtyState::UpToDate;
			if count > 0 {
				wanted = wanted.max(waiting[count - 1]);
				waiting.drain(..count);
			}
			*usage = Some(usage.map_or(wanted, |u| u.max(wanted)));
		} else if let Err(pos) = waiting.binary_search(&DirtyState::UpToDate) {
			waiting.insert(pos, DirtyState::UpToDate);
		}
	} else if served {
		entry.requesters.insert(requester, (SmallVec::new(), Some(DirtyState::UpToDate)));
	} else {
		entry.requesters.insert(requester, (smallvec::smallvec![DirtyState::UpToDate], None));
	}
	storage.moved.insert(param_id);
	storage.unsatisfied.insert(param_id);
}

fn unwant_removed<DT: ComponentData>(
	remove: On<Remove<Want<DT>>>,
	wants: Query<(&Want<DT>, Option<&DT::Component>)>,
	mut storage: ResMut<ComponentStorage<DT>>,
) {
	let (want, component) = wants.get(remove.entity).expect("The Want is only removed after this");
	let storage = &mut *storage;
	let Some(param_id) = storage.params.id(&want.params) else { return; };
	let Some(entry) = storage.entries.get_mut(param_id) else { return; };
	entry.wanting.remove(&remove.entity);
	// The last holder takes the data with it, so it is moved back to the column.
	if entry.holders.remove(&remove.entity) && entry.holders.is_empty() && let Some((location @ Location::Components, _, _)) = &mut entry.stored_data {
		*location = Location::Column(component.cloned());
	}
	if entry.wanting.is_empty() {
		storage.released.insert(param_id);
	}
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
		let (data, entities): (DT::Data, Vec<Entity>) = match &mut entry.stored_data {
			Some((location @ Location::Column(_), DirtyState::UpToDate, _)) => {
				let Location::Column(data) = std::mem::replace(location, Location::Components) else { unreachable!() };
				entry.holders.clear();
				(data, entry.wanting.iter().copied().collect())
			}
			// the entities that want it anew
			Some((Location::Components, DirtyState::UpToDate, _)) => {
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
			params: ParamIdAllocator::default(),
			entries: IdMap::default(),
			diffs: diff_api::DiffManager::default(),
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
					request_wanted::<DT>.in_set(BileDataSystemSet::Request),
					update_components::<DT>.in_set(BileDataSystemSet::Store),
				),
			)
	}
}
