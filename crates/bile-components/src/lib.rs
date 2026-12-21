use std::marker::PhantomData;

use bevy::{
	ecs::component::{ComponentId, ComponentIdFor},
	prelude::*,
};
use bevy_trait_query::{One, RegisterExt};
use bile_data::{
	BileDataSchedule, BileDataSystemSet, DataType, DirtyState, IdMap, ParamId, ParamIdAllocator,
	cancel_range::{for_each_unheld_range, in_cancel_range},
	dyn_system_params::{DynParam, RegisterDynParam},
	simple::api::{
		CancelArgs, CostArgs, DirtyDataArgs, DynFulfillerParams, DynRequesterParams,
		DynStorageFulfillerParams, DynStorageRequesterParams, FulfillerAPI, PassDataArgs,
		RequestArgs, RequesterAPI, StorageFulfillerAPI, StorageFulfillerParams,
		StoragePassDataArgs, StorageRequestArgs, StorageRequesterAPI, StorageRequesterParams,
	},
	simple::diff as diff_api,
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
	applied: Vec<ParamId>,
	fell_short: Vec<(ParamId, DirtyState)>,
	moved: FxHashSet<ParamId>,       // the components are updated at the end of the bile update
	unsatisfied: FxHashSet<ParamId>, // they may want data that is not up to date
	released: FxHashSet<ParamId>,    // nothing wants them anymore, their request is cancelled next
}

struct Entry<DT: ComponentData> {
	wanting: FxHashSet<Entity>,
	holders: FxHashSet<Entity>, // the wanting entities whose component is the data, or older data
	stored: Option<DirtyState>,
	location: Option<Location<DT>>, // None until a node passed the data
	requesters: FxSmallMap<2, Entity, (SmallVec<[DirtyState; 2]>, Option<DirtyState>)>,
	fulfillers: FxSmallMap<2, Entity, (SmallVec<[DirtyState; 2]>, Option<DirtyState>)>,
	diffing: Option<(Entity, Option<DirtyState>, Vec<(u64, Option<DT::Diff>)>)>,
	dirties: Option<Vec<(u64, Option<DT::Diff>)>>,
	source: Option<Entity>,
	has_below: u64,
	applied_through: Option<u64>,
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
			stored: None,
			location: None,
			requesters: FxSmallMap::default(),
			fulfillers: FxSmallMap::default(),
			diffing: None,
			dirties: None,
			source: None,
			has_below: 0,
			applied_through: None,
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

impl<DT: ComponentData> StorageRequesterAPI<DT> for ComponentStorage<DT> {
	fn request(
		&mut self,
		storage_params: &mut DynStorageRequesterParams<DT>,
		requester: Entity,
		requests: &[StorageRequestArgs<'_, DT>],
	) -> SmallVec<[(ParamId, Option<(DT::Data, DirtyState)>); 1]> {
		let mut out: SmallVec<[(ParamId, Option<(DT::Data, DirtyState)>); 1]> = SmallVec::with_capacity(requests.len());
		let (mut fulfiller_set, components) = storage_params.get::<ComponentRequesterSystemParams<DT>>();

		let mut cost_args: SmallVec<[CostArgs<'_, DT>; 8]> = SmallVec::new();
		let mut miss_diffs_lens: SmallVec<[usize; 4]> = SmallVec::new();
		let mut miss_targets: SmallVec<[SmallVec<[usize; 2]>; 4]> = SmallVec::new();
		let mut diff_miss_indices: SmallVec<[usize; 4]> = SmallVec::new();
		let mut miss_index_map: FxSmallMap<8, (ParamId, DirtyState), usize> = FxSmallMap::default();
		let mut stale_used: FxSmallSet<8, ParamId> = FxSmallSet::default();

		for (idx, request) in requests.iter().enumerate() {
			let (param_id, inserted) = self.params.allocate(request.params);
			if inserted {
				self.entries.insert(param_id, Entry::default());
			}
			let entry = self.entries.get_mut(param_id).expect("param_id must be allocated");
			if let Some(dirty_state) = entry.stored
				&& dirty_state >= request.allowed_tick
				&& let Some(location) = entry.location.as_ref()
			{
				let data = match location {
					Location::Column(data) => Some(data.clone()),
					Location::Components => entry.holders.iter().next().and_then(|&holder| components.get(holder).ok().cloned()),
				};
				if let Some(data) = data {
					if let Some((waiting, usage)) = entry.requesters.get_mut(&requester) {
						let count = waiting.partition_point(|&w| w <= dirty_state);
						let mut wanted = request.allowed_tick;
						if count > 0 {
							wanted = wanted.max(waiting[count - 1]);
							waiting.drain(..count);
						}
						*usage = Some(wanted);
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
			let in_flight = entry.fulfillers.iter().any(|(_, (passed_on, _))| passed_on.contains(&request.allowed_tick))
				|| entry.diffing.as_ref().is_some_and(|&(_, wanted, _)| wanted == Some(request.allowed_tick));
			if in_flight {
				continue;
			}
			let key = (param_id, request.allowed_tick);
			if let Some(&miss_idx) = miss_index_map.get(&key) {
				miss_targets[miss_idx].push(idx);
				continue;
			}
			let diffs_len = if !stale_used.contains(&param_id)
				&& entry.diffing.is_none()
				&& let Some(dirties) = entry.dirties.as_ref()
				&& let Some(location) = entry.location.as_ref()
			{
				let blocked = dirties.iter().find(|(_, diff)| diff.is_none()).map(|&(tick, _)| tick);
				let (applicable, rest) = dirties.split_at(dirties.partition_point(|&(tick, _)| blocked.is_none_or(|blocked| tick < blocked)));
				let rest_state = rest.first().map_or(DirtyState::UpToDate, |&(tick, _)| DirtyState::Dirty { tick });
				let has_data = match location {
					Location::Column(_) => true,
					Location::Components => entry.holders.iter().next().is_some_and(|&holder| components.contains(holder)),
				};
				if !applicable.is_empty() && rest_state.satisfies(request.allowed_tick) && has_data {
					stale_used.insert(param_id);
					applicable.len()
				} else {
					0
				}
			} else {
				0
			};
			let miss_idx = cost_args.len();
			miss_index_map.insert(key, miss_idx);
			cost_args.push(CostArgs {
				param_id,
				params: request.params,
				allowed_tick: request.allowed_tick,
			});
			miss_diffs_lens.push(diffs_len);
			miss_targets.push(smallvec::smallvec![idx]);
			if diffs_len > 0 {
				diff_miss_indices.push(miss_idx);
			}
		}

		let mut any_applied = false;
		let count = cost_args.len();
		if count > 0 {
			let mut best: SmallVec<[Option<(f32, Entity, bool)>; 8]> = smallvec::smallvec![None; count];
			{
				let (fulfillers, mut fulfiller_params) = fulfiller_set.p0();
				for (entity, fulfiller) in fulfillers.iter() {
					let costs = fulfiller.cost(&mut fulfiller_params, &cost_args);
					for (best, cost) in best.iter_mut().zip(costs) {
						if let Some(cost) = cost && best.is_none_or(|(best_cost, ..)| cost < best_cost) {
							*best = Some((cost, entity, false));
						}
					}
				}
			}

			let mut diff_diffs: SmallVec<[SmallVec<[DT::Diff; 1]>; 8]> = SmallVec::new();
			let mut diff_winners: SmallVec<[(Entity, usize, usize); 8]> = SmallVec::new();
			if !diff_miss_indices.is_empty() {
				let (diff_fulfillers, mut diff_fulfiller_params) = fulfiller_set.p1();
				if diff_fulfillers.iter().next().is_some() {
					diff_diffs.reserve(diff_miss_indices.len());
					for &miss_idx in &diff_miss_indices {
						let param_id = cost_args[miss_idx].param_id;
						let diffs_len = miss_diffs_lens[miss_idx];
						let dirties = self.entries.get(param_id).expect("The diffs came from here").dirties.as_ref().expect("The diffs came from here");
						diff_diffs.push(dirties[..diffs_len].iter().map(|(_, diff)| diff.clone().expect("before first dirty without a diff")).collect());
					}
					let diff_cost_args: SmallVec<[diff_api::CostArgs<'_, DT>; 8]> = diff_miss_indices.iter()
						.zip(&diff_diffs)
						.map(|(&miss_idx, diffs)| diff_api::CostArgs {
							param_id: cost_args[miss_idx].param_id,
							params: cost_args[miss_idx].params,
							allowed_tick: cost_args[miss_idx].allowed_tick,
							diffs,
						})
						.collect();
					for (entity, diff_fulfiller) in diff_fulfillers.iter() {
						let costs = diff_fulfiller.cost(&mut diff_fulfiller_params, &diff_cost_args);
						for (&miss_idx, cost) in diff_miss_indices.iter().zip(costs) {
							if let Some(cost) = cost && best[miss_idx].is_none_or(|(best_cost, ..)| cost < best_cost) {
								best[miss_idx] = Some((cost, entity, true));
							}
						}
					}
					for (pos, &miss_idx) in diff_miss_indices.iter().enumerate() {
						if let Some((_, entity, true)) = best[miss_idx] {
							diff_winners.push((entity, miss_idx, pos));
						}
					}
				}
			}

			let mut reg_winners: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
			for (miss_idx, winner) in best.into_iter().enumerate() {
				match winner {
					Some((_, _, true)) => {}
					Some((_, entity, false)) => reg_winners.push((entity, miss_idx)),
					None => panic!("No fulfiller of {} can fulfill the request", std::any::type_name::<DT>()),
				}
			}

			if !diff_winners.is_empty() {
				diff_winners.sort_by_key(|(entity, ..)| *entity);
				let (mut diff_fulfillers, mut diff_fulfiller_params) = fulfiller_set.p1();
				let mut diff_requests: SmallVec<[Option<diff_api::RequestArgs<DT>>; 4]> = SmallVec::new();
				for chunk in diff_winners.chunk_by(|a, b| a.0 == b.0) {
					let entity = chunk[0].0;
					diff_requests.clear();
					for &(_, idx, pos) in chunk {
						let arg = &cost_args[idx];
						let entry = self.entries.get(arg.param_id).expect("diff winner has entry");
						let data = match entry.location.as_ref().expect("diff winner has location") {
							Location::Column(data) => data.clone(),
							Location::Components => components.get(*entry.holders.iter().next().expect("diff winner has holder")).ok().cloned(),
						};
						diff_requests.push(Some(diff_api::RequestArgs {
							param_id: arg.param_id,
							params: arg.params.clone(),
							allowed_tick: arg.allowed_tick,
							data,
							diffs: std::mem::take(&mut diff_diffs[pos]),
						}));
					}
					let applied = diff_fulfillers.get_mut(entity).expect("It was just found").1
						.request(&mut diff_fulfiller_params, &mut diff_requests);
					for (&(_, miss_idx, _), applied_data) in chunk.iter().zip(applied) {
						let param_id = cost_args[miss_idx].param_id;
						let allowed_tick = cost_args[miss_idx].allowed_tick;
						let diffs_len = miss_diffs_lens[miss_idx];
						let entry = self.entries.get_mut(param_id).expect("The diffs came from here");
						let dirties = entry.dirties.as_mut().expect("The diffs came from here");
						if let Some(data) = applied_data {
							entry.applied_through = dirties.drain(..diffs_len).last().map(|(tick, _)| tick);
							let dirty_state = dirties.first().map_or(DirtyState::UpToDate, |&(tick, _)| DirtyState::Dirty { tick });
							entry.stored = Some(dirty_state);
							entry.location = Some(Location::Column(data.clone()));
							self.moved.insert(param_id);
							self.unsatisfied.insert(param_id);
							self.applied.push(param_id);
							any_applied = true;
							let targets = &miss_targets[miss_idx];
							let mut remaining = targets.len();
							let mut data_opt = Some(data);
							for &req_idx in targets {
								if let Some((waiting, usage)) = entry.requesters.get_mut(&requester) {
									let count = waiting.partition_point(|&w| w <= dirty_state);
									let mut wanted = requests[req_idx].allowed_tick;
									if count > 0 {
										wanted = wanted.max(waiting[count - 1]);
										waiting.drain(..count);
									}
									*usage = Some(wanted);
								}
								remaining -= 1;
								let item_data = if remaining == 0 {
									data_opt.take().expect("last target")
								} else {
									data_opt.as_ref().expect("still present").clone()
								};
								out[req_idx].1 = Some((item_data, dirty_state));
							}
						} else {
							let handed = dirties.drain(..diffs_len).collect();
							entry.diffing = Some((entity, Some(allowed_tick), handed));
						}
					}
				}
			}

			if !reg_winners.is_empty() {
				reg_winners.sort_by_key(|(entity, _)| *entity);
				let (mut fulfillers, mut fulfiller_params) = fulfiller_set.p0();
				let mut reg_requests: SmallVec<[Option<RequestArgs<DT>>; 8]> = SmallVec::new();
				for chunk in reg_winners.chunk_by(|a, b| a.0 == b.0) {
					let entity = chunk[0].0;
					reg_requests.clear();
					reg_requests.extend(chunk.iter().map(|&(_, idx)| {
						let arg = &cost_args[idx];
						Some(RequestArgs {
							param_id: arg.param_id,
							params: arg.params.clone(),
							allowed_tick: arg.allowed_tick,
						})
					}));
					fulfillers.get_mut(entity).expect("It was just found").1
						.request(&mut fulfiller_params, &mut reg_requests);
					for &(_, miss_idx) in chunk {
						let param_id = cost_args[miss_idx].param_id;
						let allowed_tick = cost_args[miss_idx].allowed_tick;
						let entry = self.entries.get_mut(param_id).expect("param_id must be allocated");
						if let Some((passed_on, _)) = entry.fulfillers.get_mut(&entity) {
							if let Err(pos) = passed_on.binary_search(&allowed_tick) {
								passed_on.insert(pos, allowed_tick);
							}
						} else {
							entry.fulfillers.insert(entity, (smallvec::smallvec![allowed_tick], None));
						}
					}
				}
			}
		}

		if any_applied {
			for (idx, request) in requests.iter().enumerate() {
				if out[idx].1.is_some() { continue; }
				let param_id = out[idx].0;
				let entry = self.entries.get_mut(param_id).expect("param_id must be allocated");
				if let Some(dirty_state) = entry.stored
					&& dirty_state >= request.allowed_tick
					&& let Some(location) = entry.location.as_ref()
				{
					let data = match location {
						Location::Column(data) => Some(data.clone()),
						Location::Components => entry.holders.iter().next().and_then(|&holder| components.get(holder).ok().cloned()),
					};
					if let Some(data) = data {
						if let Some((waiting, usage)) = entry.requesters.get_mut(&requester) {
							let count = waiting.partition_point(|&w| w <= dirty_state);
							let mut wanted = request.allowed_tick;
							if count > 0 {
								wanted = wanted.max(waiting[count - 1]);
								waiting.drain(..count);
							}
							*usage = Some(wanted);
						}
						out[idx].1 = Some((data, dirty_state));
					}
				}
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
		let mut cancelled: SmallVec<[DirtyState; 8]> = SmallVec::new();
		let mut cancel_ranges: SmallVec<[(DirtyState, Option<u64>); 8]> = SmallVec::new();
		for &CancelArgs { param_id, latest, oldest } in cancels {
			if let Some(entry) = self.entries.get_mut(param_id)
				&& let Some((waiting, usage)) = entry.requesters.get_mut(&requester)
			{
				let prev_len = waiting.len();
				waiting.retain(|w| !in_cancel_range(*w, latest, oldest));
				let waited = waiting.len() != prev_len;
				let used = usage.is_some_and(|usage| in_cancel_range(usage, latest, oldest));
				if used { *usage = None; }
				if waited || used {
					if waiting.is_empty() && usage.is_none() { entry.requesters.remove(&requester); }
					if entry.requesters.is_empty() {
						let fulfillers = std::mem::take(&mut entry.fulfillers);
						let diffing = entry.diffing.take();
						entry.dirties = None;
						entry.source = None;
						entry.has_below = 0;
						entry.applied_through = None;
						cancel_grouped.extend(
							fulfillers.into_iter()
								.map(|(fulfiller, _)| fulfiller)
								.chain(diffing.map(|(diff_fulfiller, ..)| diff_fulfiller))
								.map(|fulfiller| (fulfiller, param_id, DirtyState::UpToDate, None)),
						);
						if entry.wanting.is_empty() {
							self.params.remove(param_id);
							self.entries.remove(param_id);
						}
					} else {
						let Entry { requesters, fulfillers, diffing, dirties, source, .. } = entry;
						let unwaited = |dirty_state: &DirtyState| in_cancel_range(*dirty_state, latest, oldest) && !requesters.iter().any(|(_, (waiting, _))| waiting.contains(dirty_state));
						if fulfillers.iter().any(|(_, (passed_on, used))| used.is_some() || !passed_on.iter().all(unwaited)) {
							fulfillers.retain(|&fulfiller, (passed_on, used)| {
								cancelled.clear();
								cancelled.extend(passed_on.iter().copied().filter(unwaited));
								if *source == Some(fulfiller) && used.is_none() && cancelled.len() == passed_on.len() { cancelled.clear(); }
								let held = passed_on.iter().copied().filter(|dirty_state| !cancelled.contains(dirty_state)).chain(*used);
								cancel_ranges.clear();
								for_each_unheld_range(held, latest, oldest, |l, o| {
									if cancelled.iter().any(|&dirty_state| in_cancel_range(dirty_state, l, o)) {
										cancel_ranges.push((l, o));
									}
								});
								passed_on.retain(|&dirty_state| !cancel_ranges.iter().any(|&(l, o)| in_cancel_range(dirty_state, l, o)));
								cancel_grouped.extend(cancel_ranges.drain(..).map(|(l, o)| (fulfiller, param_id, l, o)));
								!passed_on.is_empty() || used.is_some()
							});
						}
						if let Some((diff_fulfiller, Some(wanted), _)) = *diffing && unwaited(&wanted) {
							cancel_grouped.push((diff_fulfiller, param_id, latest, oldest));
							let (_, _, mut handed) = diffing.take().expect("It was just found");
							let dirties = dirties.as_mut().expect("The diffs came from here");
							handed.append(dirties);
							handed.sort_by_key(|&(tick, _)| tick);
							*dirties = handed;
						}
					}
				}
			}
		}
		if !cancel_grouped.is_empty() {
			cancel_grouped.sort_by_key(|(entity, ..)| *entity);
			let mut fulfiller_set = storage_params.get::<ComponentRequesterSystemParams<DT>>().0;
			let mut fallback: SmallVec<[(Entity, ParamId, DirtyState, Option<u64>); 8]> = SmallVec::new();
			let mut args: SmallVec<[CancelArgs; 8]> = SmallVec::new();
			{
				let (mut fulfillers, mut fulfiller_params) = fulfiller_set.p0();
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
					} else {
						fallback.extend_from_slice(chunk);
					}
				}
			}
			if !fallback.is_empty() {
				let (mut diff_fulfillers, mut diff_fulfiller_params) = fulfiller_set.p1();
				for chunk in fallback.chunk_by(|a, b| a.0 == b.0) {
					let entity = chunk[0].0;
					if let Ok((_, mut found)) = diff_fulfillers.get_mut(entity) {
						args.clear();
						args.extend(chunk.iter().map(|&(_, param_id, latest, oldest)| CancelArgs {
							param_id,
							latest,
							oldest,
						}));
						found.cancel(&mut diff_fulfiller_params, &args);
					}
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
		passes: &mut [Option<StoragePassDataArgs<DT>>],
	) {
		let mut accepted: SmallVec<[usize; 8]> = SmallVec::new();
		let mut deliveries: SmallVec<[(Entity, usize, DirtyState); 8]> = SmallVec::new();
		for (idx, pass_slot) in passes.iter_mut().enumerate() {
			let Some(pass) = pass_slot.as_ref() else { continue; };
			let Some(entry) = self.entries.get_mut(pass.param_id) else {
				*pass_slot = None;
				continue;
			};
			let Some((passed_on, used)) = entry.fulfillers.get_mut(&fulfiller) else {
				*pass_slot = None;
				continue;
			};
			let dirty_state = pass.dirty_state;
			let count = passed_on.partition_point(|&w| w <= dirty_state);
			if count > 0 {
				*used = Some(passed_on[count - 1]);
				passed_on.drain(..count);
			}
			if entry.stored.is_some_and(|stored| stored > dirty_state) {
				*pass_slot = None;
				continue;
			}
			entry.stored = Some(dirty_state);
			entry.source = Some(fulfiller);
			entry.has_below = match dirty_state { DirtyState::Dirty { tick } => tick, DirtyState::UpToDate => 0 };
			entry.applied_through = None;
			if let Some((_, wanted, handed)) = &mut entry.diffing && let Some(wanted) = wanted.take() {
				self.fell_short.push((pass.param_id, wanted));
				let mut restored = std::mem::take(handed);
				let dirties = entry.dirties.as_mut().expect("The diffs came from here");
				restored.append(dirties);
				restored.sort_by_key(|&(tick, _)| tick);
				*dirties = restored;
			}
			match (&mut entry.dirties, dirty_state) {
				(dirties, DirtyState::UpToDate) => *dirties = Some(Vec::new()),
				(Some(dirties), DirtyState::Dirty { tick }) => {
					dirties.retain(|&(dirty_tick, _)| dirty_tick >= tick);
					if dirties.first().is_none_or(|&(first, _)| first > tick) { dirties.insert(0, (tick, None)); }
				}
				(None, _) => {}
			}
			// The wants are not requesters, they get the data at the end of the bile update
			for (&requester, (waiting, usage)) in entry.requesters.iter_mut() {
				let count = waiting.partition_point(|&w| w <= dirty_state);
				if count > 0 {
					*usage = Some(waiting[count - 1]);
					waiting.drain(..count);
					deliveries.push((requester, idx, dirty_state));
				}
			}
			accepted.push(idx);
		}
		if !deliveries.is_empty() {
			let (mut requesters, mut requester_params) = storage_params.get::<ComponentFulfillerSystemParams<DT>>();
			deliveries.sort_by_key(|(entity, ..)| *entity);
			let mut args: SmallVec<[PassDataArgs<'_, DT>; 8]> = SmallVec::new();
			for chunk in deliveries.chunk_by(|a, b| a.0 == b.0) {
				let entity = chunk[0].0;
				let Ok(mut requester) = requesters.get_mut(entity) else { continue; };
				args.clear();
				for &(_, idx, dirty_state) in chunk {
					let item = passes[idx].as_ref().expect("accepted index must be Some");
					args.push(PassDataArgs { param_id: item.param_id, dirty_state, data: &item.data });
				}
				requester.pass_data(&mut requester_params, &args);
			}
		}
		for idx in accepted {
			let pass = passes[idx].take().expect("accepted pass must be Some");
			self.entries.get_or_default(pass.param_id).location = Some(Location::Column(pass.data));
			self.moved.insert(pass.param_id);
			self.unsatisfied.insert(pass.param_id);
		}
	}

	fn dirty_data(
		&mut self,
		storage_params: &mut DynStorageFulfillerParams<DT>,
		dirtied: &[DirtyDataArgs<'_, DT>],
	) {
		let mut deliveries: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
		for (idx, &DirtyDataArgs { param_id, last_clean_tick, diff }) in dirtied.iter().enumerate() {
			let Some(entry) = self.entries.get_mut(param_id) else { continue; };
			if last_clean_tick >= entry.has_below {
				if let Some(stored) = &mut entry.stored {
					*stored = (*stored).min(DirtyState::Dirty { tick: last_clean_tick });
					self.unsatisfied.insert(param_id);
				}
				if let Some(dirties) = &mut entry.dirties {
					let diff = diff.filter(|_| entry.applied_through.is_none_or(|applied_through| last_clean_tick > applied_through));
					dirties.insert(dirties.partition_point(|&(tick, _)| tick <= last_clean_tick), (last_clean_tick, diff.cloned()));
				}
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
						last_clean_tick: dirty.last_clean_tick,
						diff: dirty.diff,
					});
				}
				requester.dirty_data(&mut requester_params, &args);
			}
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
		let mut accepted: SmallVec<[usize; 8]> = SmallVec::new();
		let mut deliveries: SmallVec<[(Entity, usize, DirtyState); 8]> = SmallVec::new();
		for (idx, pass_slot) in passes.iter_mut().enumerate() {
			let Some(pass) = pass_slot.as_ref() else { continue; };
			let Some(entry) = self.entries.get_mut(pass.param_id) else {
				*pass_slot = None;
				continue;
			};
			if !entry.diffing.as_ref().is_some_and(|&(diff_fulfiller, ..)| diff_fulfiller == fulfiller) {
				*pass_slot = None;
				continue;
			}
			let (_, wanted, handed) = entry.diffing.take().expect("It was just found");
			let dirties = entry.dirties.as_mut().expect("The diffs came from here");
			if let Some(&(last, _)) = handed.last() {
				entry.applied_through = Some(last);
				for (_, diff) in dirties.iter_mut().filter(|(tick, _)| *tick <= last) { *diff = None; }
			}
			let dirty_state = dirties.first().map_or(DirtyState::UpToDate, |&(tick, _)| DirtyState::Dirty { tick });
			let Some(wanted) = wanted else {
				*pass_slot = None;
				continue;
			};
			if !dirty_state.satisfies(wanted) {
				self.fell_short.push((pass.param_id, wanted));
			}
			if entry.stored.is_some_and(|stored| stored > dirty_state) {
				*pass_slot = None;
				continue;
			}
			entry.stored = Some(dirty_state);
			// The wants are not requesters, they get the data at the end of the bile update
			for (&requester, (waiting, usage)) in entry.requesters.iter_mut() {
				let count = waiting.partition_point(|&w| w <= dirty_state);
				if count > 0 {
					*usage = Some(waiting[count - 1]);
					waiting.drain(..count);
					deliveries.push((requester, idx, dirty_state));
				}
			}
			accepted.push(idx);
		}
		if !deliveries.is_empty() {
			let (mut requesters, mut requester_params) = storage_params.get::<ComponentFulfillerSystemParams<DT>>();
			deliveries.sort_by_key(|(entity, ..)| *entity);
			let mut args: SmallVec<[PassDataArgs<'_, DT>; 8]> = SmallVec::new();
			for chunk in deliveries.chunk_by(|a, b| a.0 == b.0) {
				let entity = chunk[0].0;
				let Ok(mut requester) = requesters.get_mut(entity) else { continue; };
				args.clear();
				for &(_, idx, dirty_state) in chunk {
					let item = passes[idx].as_ref().expect("accepted index must be Some");
					args.push(PassDataArgs { param_id: item.param_id, dirty_state, data: &item.data });
				}
				requester.pass_data(&mut requester_params, &args);
			}
		}
		for idx in accepted {
			let pass = passes[idx].take().expect("accepted pass must be Some");
			self.entries.get_or_default(pass.param_id).location = Some(Location::Column(pass.data));
			self.moved.insert(pass.param_id);
			self.unsatisfied.insert(pass.param_id);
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

fn pass_applied<DT: ComponentData>(
	mut storage: ResMut<ComponentStorage<DT>>,
	mut requesters: Query<One<&mut dyn RequesterAPI<DT>>>,
	mut requester_params: DynRequesterParams<DT>,
	components: Query<&DT::Component>,
	mut applied: Local<Vec<ParamId>>,
) {
	let storage = &mut *storage;
	applied.clear();
	std::mem::swap(&mut storage.applied, &mut *applied);
	if applied.is_empty() { return; }
	let mut entries: SmallVec<[(ParamId, DirtyState, DT::Data); 8]> = SmallVec::new();
	let mut deliveries: SmallVec<[(Entity, usize, DirtyState); 8]> = SmallVec::new();
	for &param_id in applied.iter() {
		let Some(entry) = storage.entries.get_mut(param_id) else { continue; };
		let Some(dirty_state) = entry.stored else { continue; };
		let Some(location) = entry.location.as_ref() else { continue; };
		let data = match location {
			Location::Column(data) => Some(data.clone()),
			Location::Components => entry.holders.iter().next().and_then(|&holder| components.get(holder).ok().cloned()),
		};
		let Some(data) = data else { continue; };
		let idx = entries.len();
		let mut any = false;
		for (&requester, (waiting, usage)) in entry.requesters.iter_mut() {
			let count = waiting.partition_point(|&w| w <= dirty_state);
			if count > 0 {
				*usage = Some(waiting[count - 1]);
				waiting.drain(..count);
				deliveries.push((requester, idx, dirty_state));
				any = true;
			}
		}
		if any {
			entries.push((param_id, dirty_state, data));
		}
	}
	if deliveries.is_empty() { return; }
	deliveries.sort_by_key(|(entity, ..)| *entity);
	let mut args: SmallVec<[PassDataArgs<'_, DT>; 8]> = SmallVec::new();
	for chunk in deliveries.chunk_by(|a, b| a.0 == b.0) {
		let entity = chunk[0].0;
		let Ok(mut requester) = requesters.get_mut(entity) else { continue; };
		args.clear();
		for &(_, idx, dirty_state) in chunk {
			let (param_id, _, ref data) = entries[idx];
			args.push(PassDataArgs { param_id, dirty_state, data });
		}
		requester.pass_data(&mut requester_params, &args);
	}
}

// What the data of a diff applier was too old for
fn request_again<DT: ComponentData>(
	mut storage: ResMut<ComponentStorage<DT>>,
	mut storage_params: DynStorageRequesterParams<DT>,
	mut fell_short: Local<Vec<(ParamId, DirtyState)>>,
) {
	let storage = &mut *storage;
	fell_short.clear();
	std::mem::swap(&mut storage.fell_short, &mut *fell_short);
	if fell_short.is_empty() { return; }
	let (mut fulfiller_set, components) = storage_params.get::<ComponentRequesterSystemParams<DT>>();

	let mut cost_args: SmallVec<[CostArgs<'_, DT>; 8]> = SmallVec::new();
	let mut miss_diffs_lens: SmallVec<[usize; 4]> = SmallVec::new();
	let mut diff_miss_indices: SmallVec<[usize; 4]> = SmallVec::new();
	let mut miss_index_map: FxSmallMap<8, (ParamId, DirtyState), usize> = FxSmallMap::default();
	let mut stale_used: FxSmallSet<8, ParamId> = FxSmallSet::default();

	for &(param_id, allowed_tick) in fell_short.iter() {
		let Some(entry) = storage.entries.get(param_id) else { continue; };
		if entry.stored.is_some_and(|stored| stored >= allowed_tick) { continue; }
		let waited = entry.requesters.iter().any(|(_, (waiting, _))| waiting.contains(&allowed_tick));
		let in_flight = entry.fulfillers.iter().any(|(_, (passed_on, _))| passed_on.contains(&allowed_tick))
			|| entry.diffing.as_ref().is_some_and(|&(_, wanted, _)| wanted == Some(allowed_tick));
		if !waited || in_flight { continue; }
		let key = (param_id, allowed_tick);
		if miss_index_map.contains_key(&key) { continue; }
		let diffs_len = if !stale_used.contains(&param_id)
			&& entry.diffing.is_none()
			&& let Some(dirties) = entry.dirties.as_ref()
			&& let Some(location) = entry.location.as_ref()
		{
			let blocked = dirties.iter().find(|(_, diff)| diff.is_none()).map(|&(tick, _)| tick);
			let (applicable, rest) = dirties.split_at(dirties.partition_point(|&(tick, _)| blocked.is_none_or(|blocked| tick < blocked)));
			let rest_state = rest.first().map_or(DirtyState::UpToDate, |&(tick, _)| DirtyState::Dirty { tick });
			let has_data = match location {
				Location::Column(_) => true,
				Location::Components => entry.holders.iter().next().is_some_and(|&holder| components.contains(holder)),
			};
			if !applicable.is_empty() && rest_state.satisfies(allowed_tick) && has_data {
				stale_used.insert(param_id);
				applicable.len()
			} else {
				0
			}
		} else {
			0
		};
		let miss_idx = cost_args.len();
		miss_index_map.insert(key, miss_idx);
		cost_args.push(CostArgs {
			param_id,
			params: storage.params.get(param_id).expect("param_id must be allocated"),
			allowed_tick,
		});
		miss_diffs_lens.push(diffs_len);
		if diffs_len > 0 {
			diff_miss_indices.push(miss_idx);
		}
	}

	let count = cost_args.len();
	if count == 0 { return; }

	let mut best: SmallVec<[Option<(f32, Entity, bool)>; 8]> = smallvec::smallvec![None; count];
	{
		let (fulfillers, mut fulfiller_params) = fulfiller_set.p0();
		for (entity, fulfiller) in fulfillers.iter() {
			let costs = fulfiller.cost(&mut fulfiller_params, &cost_args);
			for (best, cost) in best.iter_mut().zip(costs) {
				if let Some(cost) = cost && best.is_none_or(|(best_cost, ..)| cost < best_cost) {
					*best = Some((cost, entity, false));
				}
			}
		}
	}

	let mut diff_diffs: SmallVec<[SmallVec<[DT::Diff; 1]>; 8]> = SmallVec::new();
	let mut diff_winners: SmallVec<[(Entity, usize, usize); 8]> = SmallVec::new();
	if !diff_miss_indices.is_empty() {
		let (diff_fulfillers, mut diff_fulfiller_params) = fulfiller_set.p1();
		if diff_fulfillers.iter().next().is_some() {
			diff_diffs.reserve(diff_miss_indices.len());
			for &miss_idx in &diff_miss_indices {
				let param_id = cost_args[miss_idx].param_id;
				let diffs_len = miss_diffs_lens[miss_idx];
				let dirties = storage.entries.get(param_id).expect("The diffs came from here").dirties.as_ref().expect("The diffs came from here");
				diff_diffs.push(dirties[..diffs_len].iter().map(|(_, diff)| diff.clone().expect("before first dirty without a diff")).collect());
			}
			let diff_cost_args: SmallVec<[diff_api::CostArgs<'_, DT>; 8]> = diff_miss_indices.iter()
				.zip(&diff_diffs)
				.map(|(&miss_idx, diffs)| diff_api::CostArgs {
					param_id: cost_args[miss_idx].param_id,
					params: cost_args[miss_idx].params,
					allowed_tick: cost_args[miss_idx].allowed_tick,
					diffs,
				})
				.collect();
			for (entity, diff_fulfiller) in diff_fulfillers.iter() {
				let costs = diff_fulfiller.cost(&mut diff_fulfiller_params, &diff_cost_args);
				for (&miss_idx, cost) in diff_miss_indices.iter().zip(costs) {
					if let Some(cost) = cost && best[miss_idx].is_none_or(|(best_cost, ..)| cost < best_cost) {
						best[miss_idx] = Some((cost, entity, true));
					}
				}
			}
			for (pos, &miss_idx) in diff_miss_indices.iter().enumerate() {
				if let Some((_, entity, true)) = best[miss_idx] {
					diff_winners.push((entity, miss_idx, pos));
				}
			}
		}
	}

	let mut reg_winners: SmallVec<[(Entity, usize); 8]> = SmallVec::new();
	for (miss_idx, winner) in best.into_iter().enumerate() {
		match winner {
			Some((_, _, true)) => {}
			Some((_, entity, false)) => reg_winners.push((entity, miss_idx)),
			None => panic!("No fulfiller of {} can fulfill the request", std::any::type_name::<DT>()),
		}
	}

	if !diff_winners.is_empty() {
		diff_winners.sort_by_key(|(entity, ..)| *entity);
		let (mut diff_fulfillers, mut diff_fulfiller_params) = fulfiller_set.p1();
		let mut diff_requests: SmallVec<[Option<diff_api::RequestArgs<DT>>; 4]> = SmallVec::new();
		for chunk in diff_winners.chunk_by(|a, b| a.0 == b.0) {
			let entity = chunk[0].0;
			diff_requests.clear();
			for &(_, idx, pos) in chunk {
				let arg = &cost_args[idx];
				let entry = storage.entries.get(arg.param_id).expect("diff winner has entry");
				let data = match entry.location.as_ref().expect("diff winner has location") {
					Location::Column(data) => data.clone(),
					Location::Components => components.get(*entry.holders.iter().next().expect("diff winner has holder")).ok().cloned(),
				};
				diff_requests.push(Some(diff_api::RequestArgs {
					param_id: arg.param_id,
					params: arg.params.clone(),
					allowed_tick: arg.allowed_tick,
					data,
					diffs: std::mem::take(&mut diff_diffs[pos]),
				}));
			}
			let applied = diff_fulfillers.get_mut(entity).expect("It was just found").1
				.request(&mut diff_fulfiller_params, &mut diff_requests);
			for (&(_, miss_idx, _), applied_data) in chunk.iter().zip(applied) {
				let param_id = cost_args[miss_idx].param_id;
				let allowed_tick = cost_args[miss_idx].allowed_tick;
				let diffs_len = miss_diffs_lens[miss_idx];
				let entry = storage.entries.get_mut(param_id).expect("The diffs came from here");
				let dirties = entry.dirties.as_mut().expect("The diffs came from here");
				if let Some(data) = applied_data {
					entry.applied_through = dirties.drain(..diffs_len).last().map(|(tick, _)| tick);
					let dirty_state = dirties.first().map_or(DirtyState::UpToDate, |&(tick, _)| DirtyState::Dirty { tick });
					entry.stored = Some(dirty_state);
					entry.location = Some(Location::Column(data));
					storage.moved.insert(param_id);
					storage.unsatisfied.insert(param_id);
					storage.applied.push(param_id);
				} else {
					let handed = dirties.drain(..diffs_len).collect();
					entry.diffing = Some((entity, Some(allowed_tick), handed));
				}
			}
		}
	}

	if !reg_winners.is_empty() {
		reg_winners.sort_by_key(|(entity, _)| *entity);
		let (mut fulfillers, mut fulfiller_params) = fulfiller_set.p0();
		let mut reg_requests: SmallVec<[Option<RequestArgs<DT>>; 8]> = SmallVec::new();
		for chunk in reg_winners.chunk_by(|a, b| a.0 == b.0) {
			let entity = chunk[0].0;
			reg_requests.clear();
			reg_requests.extend(chunk.iter().map(|&(_, idx)| {
				let arg = &cost_args[idx];
				Some(RequestArgs {
					param_id: arg.param_id,
					params: arg.params.clone(),
					allowed_tick: arg.allowed_tick,
				})
			}));
			fulfillers.get_mut(entity).expect("It was just found").1
				.request(&mut fulfiller_params, &mut reg_requests);
			for &(_, miss_idx) in chunk {
				let param_id = cost_args[miss_idx].param_id;
				let allowed_tick = cost_args[miss_idx].allowed_tick;
				let entry = storage.entries.get_mut(param_id).expect("param_id must be allocated");
				if let Some((passed_on, _)) = entry.fulfillers.get_mut(&entity) {
					if let Err(pos) = passed_on.binary_search(&allowed_tick) {
						passed_on.insert(pos, allowed_tick);
					}
				} else {
					entry.fulfillers.insert(entity, (smallvec::smallvec![allowed_tick], None));
				}
			}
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
	let served = entry.stored == Some(DirtyState::UpToDate);
	let requester = storage.entity;
	if let Some((waiting, usage)) = entry.requesters.get_mut(&requester) {
		if served {
			let count = waiting.partition_point(|&w| w <= DirtyState::UpToDate);
			let mut wanted = DirtyState::UpToDate;
			if count > 0 {
				wanted = wanted.max(waiting[count - 1]);
				waiting.drain(..count);
			}
			*usage = Some(wanted);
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
	if entry.holders.remove(&remove.entity) && entry.holders.is_empty() && let Some(location @ Location::Components) = &mut entry.location {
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
		let (data, entities): (DT::Data, Vec<Entity>) = match (entry.stored, &mut entry.location) {
			(Some(DirtyState::UpToDate), Some(location @ Location::Column(_))) => {
				let Location::Column(data) = std::mem::replace(location, Location::Components) else { unreachable!() };
				entry.holders.clear();
				(data, entry.wanting.iter().copied().collect())
			}
			// the entities that want it anew
			(Some(DirtyState::UpToDate), Some(Location::Components)) => {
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
			applied: Vec::new(),
			fell_short: Vec::new(),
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
