use bevy::{
	ecs::component::{ComponentId, ComponentIdFor},
	prelude::*,
};
use bile_data::{
	BileDataSet,
	DataType,
	DirtyState,
	ParamId,
	PropagateDirtySchedule,
	cancel_range::CancelRange,
	simple::{
		diff,
		fulfiller_api::{self as fulfiller, CancelArgs, CostRequests},
		requester_api as requester,
	},
};
use rustc_hash::{FxHashMap, FxHashSet};

pub mod storage;
use storage::{CancelIo, DirtyEvent, DirtyIo, DispatchIo, PassIo, RequestIo, Storage};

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
		world
			.resource::<ComponentDataRegistry>()
			.wants_by_component
			.get(&component)
			.is_some_and(|wants| wants.iter().any(|&(other, _)| other != want && entity_ref.contains_id(other)))
	})
}

fn find_unwant(entity: &mut EntityWorldMut, component: ComponentId) -> Option<fn(&mut EntityWorldMut)> {
	let id = entity.id();
	entity.world_scope(|world| {
		let entity_ref = world.entity(id);
		world
			.resource::<ComponentDataRegistry>()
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
	assert!(!has_other_want(entity, component, want), "an entity can only want a component from one data type",);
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
	fn unwant<DT: ComponentData>(&mut self) -> &mut Self { self.queue_silenced(|mut entity: EntityWorldMut| unwant::<DT>(&mut entity)) }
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
	core: Storage<DT, Holders>,
	moved: FxHashSet<ParamId>,
	unsatisfied: FxHashSet<ParamId>,
	released: FxHashSet<ParamId>,
}

#[derive(Default)]
struct Holders {
	wanting: FxHashSet<Entity>,
	holders: FxHashSet<Entity>,
}

fn read<DT: ComponentData>(holders: &Holders, components: &Query<&DT::Component>) -> DT::Data {
	let entity = *holders.holders.iter().next().expect("stored component must have a holder");
	components.get(entity).ok().cloned()
}

fn dirty<DT: ComponentData>(
	mut storage: ResMut<ComponentStorage<DT>>, mut io: DirtyIo<DT>, components: Query<&DT::Component>,
) {
	let ComponentStorage { entity, core, moved, unsatisfied, .. } = &mut *storage;
	core.receive_dirty(&mut io, |h| read::<DT>(h, &components), None, |event| {
		match event {
			DirtyEvent::Changed(id) => {
				moved.insert(id);
				unsatisfied.insert(id);
			}
			DirtyEvent::Failed(requester, id) if requester == *entity => {
				unsatisfied.insert(id);
			}
			_ => {}
		}
	});
}

fn passes<DT: ComponentData>(mut storage: ResMut<ComponentStorage<DT>>, mut io: PassIo<DT>) {
	let storage = &mut *storage;
	storage.core.receive_passes(&mut io, |id| {
		storage.moved.insert(id);
		storage.unsatisfied.insert(id);
	});
}

fn cancels<DT: ComponentData>(
	mut storage: ResMut<ComponentStorage<DT>>, mut io: CancelIo<DT>, mut requests: Query<(Entity, &mut requester::Cancels<DT>)>,
) {
	storage.core.receive_cancels(&mut io, &mut requests);
}

fn requests<DT: ComponentData>(
	mut storage: ResMut<ComponentStorage<DT>>, mut io: RequestIo<DT>, mut requests: Query<(Entity, &mut requester::Requests<DT>)>,
	components: Query<&DT::Component>,
) {
	storage.core.receive_requests(&mut io, &mut requests, |h| read::<DT>(h, &components));
}

fn dispatch<DT: ComponentData>(mut storage: ResMut<ComponentStorage<DT>>, mut io: DispatchIo<DT>, components: Query<&DT::Component>) {
	storage.core.dispatch(&mut io, |h| read::<DT>(h, &components));
}

fn cancel_unwanted<DT: ComponentData>(mut storage: ResMut<ComponentStorage<DT>>, mut io: CancelIo<DT>) {
	let storage = &mut *storage;
	for param_id in storage.released.drain() {
		if storage.core.entries.get(param_id).is_some_and(|entry| entry.extra.wanting.is_empty()) {
			storage.core.cancel(&mut io, storage.entity, CancelArgs { param_id, range: CancelRange::ALL });
		}
	}
}

fn request_wanted<DT: ComponentData>(
	mut storage: ResMut<ComponentStorage<DT>>, mut costs: ResMut<CostRequests<DT>>, mut diff_costs: ResMut<diff::CostRequests<DT>>,
) {
	let storage = &mut *storage;
	for id in storage.unsatisfied.drain() {
		if !storage.core.entries.get(id).is_some_and(|e| !e.extra.wanting.is_empty()) {
			continue;
		}
		storage.core.request_internal(&mut costs, &mut diff_costs, storage.entity, id, DirtyState::UpToDate);
	}
}

// Right away, so a want that moves to another entity in the same frame keeps the data
fn want_inserted<DT: ComponentData>(
	insert: On<Insert<Want<DT>>>, wants: Query<&Want<DT>>, mut storage: ResMut<ComponentStorage<DT>>,
) {
	let params = &wants.get(insert.entity).expect("It was just inserted").params;
	let storage = &mut *storage;
	let (param_id, _) = storage.core.params.allocate(params);
	let entry = storage.core.entries.get_or_default(param_id);
	entry.extra.wanting.insert(insert.entity);
	entry.pinned = true;
	storage.moved.insert(param_id);
	storage.unsatisfied.insert(param_id);
}

fn want_discarded<DT: ComponentData>(
	discard: On<Discard<Want<DT>>>, wants: Query<(&Want<DT>, Option<&DT::Component>)>, mut storage: ResMut<ComponentStorage<DT>>,
) {
	let (want, component) = wants.get(discard.entity).expect("The old Want is still present during Discard");
	let storage = &mut *storage;
	let Some(param_id) = storage.core.params.id(&want.params) else {
		return;
	};
	let Some(entry) = storage.core.entries.get_mut(param_id) else {
		return;
	};
	entry.extra.wanting.remove(&discard.entity);
	// The last holder takes the data with it, so it is moved back to the column.
	entry.pinned = !entry.extra.wanting.is_empty();
	if entry.extra.holders.remove(&discard.entity)
		&& entry.extra.holders.is_empty()
		&& let Some(stored) = &mut entry.stored
		&& stored.data.is_none()
	{
		stored.data = Some(component.cloned());
	}
	if !entry.pinned {
		storage.released.insert(param_id);
	}
}

// Moves the up to date data that is wanted from the column into the components of the entities that want it, after
// everything else in the bile update.
fn update_components<DT: ComponentData>(
	mut commands: Commands, component: ComponentIdFor<DT::Component>, mut storage: ResMut<ComponentStorage<DT>>, components: Query<&DT::Component>,
	mut wants: Query<&mut Want<DT>>, mut resolved: MessageWriter<ComponentResolved>,
) {
	let storage = &mut *storage;
	for param_id in std::mem::take(&mut storage.moved) {
		let Some(entry) = storage.core.entries.get_mut(param_id) else {
			continue;
		};
		let Some(stored) = &mut entry.stored else { continue };
		let entry = &mut entry.extra;
		if entry.wanting.is_empty() || stored.dirty_state != DirtyState::UpToDate {
			continue;
		}
		let (data, entities): (_, Vec<_>) = if let Some(data) = stored.data.take() {
			entry.holders.clear();
			(data, entry.wanting.iter().copied().collect())
		} else {
			(read::<DT>(entry, &components), entry.wanting.difference(&entry.holders).copied().collect())
		};
		for entity in entities {
			match data.clone() {
				Some(data) => {
					commands.entity(entity).try_insert(data);
				}
				None => {
					commands.entity(entity).try_remove::<DT::Component>();
				}
			}
			entry.holders.insert(entity);
			if let Ok(mut want) = wants.get_mut(entity)
				&& !want.resolved
			{
				want.resolved = true;
				resolved.write(ComponentResolved { entity, component: component.get() });
			}
		}
	}
}

// ============================ Registering ============================

/// World writes for component-backed data, before systems that index those components.
#[derive(SystemSet, Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StoreComponents;

pub trait AddComponentData {
	/// Keeps `DT` in the component storage, so entities can want it as a component. Its nodes are simple nodes.
	fn add_component_data<DT: ComponentData>(&mut self) -> &mut Self;
}

impl AddComponentData for App {
	fn add_component_data<DT: ComponentData>(&mut self) -> &mut Self {
		let component = self.world_mut().register_component::<DT::Component>();
		let want = self.world_mut().register_component::<Want<DT>>();
		self.world_mut().get_resource_or_init::<ComponentDataRegistry>().wants_by_component.entry(component).or_default().push((want, unwant::<DT>));
		if !self.is_plugin_added::<fulfiller::FulfillerApiPlugin<DT>>() {
			self.add_plugins(fulfiller::FulfillerApiPlugin::<DT>::default());
		}
		if !self.is_plugin_added::<requester::RequesterApiPlugin<DT>>() {
			self.add_plugins(requester::RequesterApiPlugin::<DT>::default());
		}
		if !self.is_plugin_added::<diff::DiffApiPlugin<DT>>() {
			self.add_plugins(diff::DiffApiPlugin::<DT>::default());
		}
		self.insert_resource(ComponentStorage::<DT> {
			entity: Entity::PLACEHOLDER,
			core: default(),
			moved: FxHashSet::default(),
			unsatisfied: FxHashSet::default(),
			released: FxHashSet::default(),
		});
		let entity = self.world().resource_entity::<ComponentStorage<DT>>().expect("It was just inserted");
		self.world_mut().resource_mut::<ComponentStorage<DT>>().entity = entity;
		self.add_message::<ComponentResolved>()
			.configure_sets(
				Update,
				(
					requester::DataSet::<DT>::Cancel.before(fulfiller::DataSet::<DT>::Cancel),
					requester::DataSet::<DT>::Request.before(fulfiller::DataSet::<DT>::RequestCosts),
					fulfiller::DataSet::<DT>::PassData.before(requester::DataSet::<DT>::PassData),
				),
			)
			.configure_sets(
				PropagateDirtySchedule,
				fulfiller::DataSet::<DT>::PropagateDirty.before(requester::DataSet::<DT>::PropagateDirty),
			)
			.add_systems(
				PropagateDirtySchedule,
				dirty::<DT>
					.in_set(fulfiller::DataSet::<DT>::PropagateDirty)
					.run_if(|dirties: Query<&fulfiller::Dirties<DT>>, failures: Query<&fulfiller::Failures<DT>>| {
						dirties.iter().any(|d| !d.is_empty()) || failures.iter().any(|f| !f.is_empty())
					}),
			)
			.add_systems(
				Update,
				(
					cancel_unwanted::<DT>
						.in_set(requester::DataSet::<DT>::Cancel)
						.run_if(|storage: Res<ComponentStorage<DT>>| !storage.released.is_empty()),
					cancels::<DT>
						.in_set(requester::DataSet::<DT>::Cancel)
						.run_if(|requests: Query<&requester::Cancels<DT>>| requests.iter().any(|r| !r.is_empty())),
					request_wanted::<DT>
						.in_set(requester::DataSet::<DT>::Request)
						.run_if(|storage: Res<ComponentStorage<DT>>| !storage.unsatisfied.is_empty()),
					requests::<DT>
						.in_set(requester::DataSet::<DT>::Request)
						.run_if(|requests: Query<&requester::Requests<DT>>| requests.iter().any(|r| !r.is_empty())),
					dispatch::<DT>.in_set(fulfiller::DataSet::<DT>::ReturnCosts).run_if(CostRequests::<DT>::pending),
					passes::<DT>
						.in_set(fulfiller::DataSet::<DT>::PassData)
						.run_if(|nodes: Query<&fulfiller::Passes<DT>>, appliers: Query<&diff::Passes<DT>>| {
							nodes.iter().any(|n| !n.is_empty()) || appliers.iter().any(|a| !a.is_empty())
						}),
					update_components::<DT>
						.in_set(StoreComponents)
						.after(BileDataSet)
						.run_if(|storage: Res<ComponentStorage<DT>>| !storage.moved.is_empty()),
				),
			)
			.add_observer(want_inserted::<DT>)
			.add_observer(want_discarded::<DT>)
	}
}
