use std::hash::Hash;

use bevy::{app::MainScheduleOrder, ecs::schedule::ScheduleLabel, prelude::*};

#[derive(Resource, Default)]
pub struct StateTick {
	current_tick: u64, // Update once per bile schedule run
}

impl StateTick {
	pub fn current_tick(&self) -> u64 {
		self.current_tick
	}
}

fn update_state_tick(mut state_tick: ResMut<StateTick>) {
	state_tick.current_tick += 1;
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum DirtyState {
	UpToDate,
	Dirty{tick: u64}
}

impl DirtyState {
	pub fn satisfies(self, required: DirtyState) -> bool {
		match (self, required) {
			(DirtyState::UpToDate, _) => true,
			(_, DirtyState::UpToDate) => false,
			(DirtyState::Dirty { tick: have }, DirtyState::Dirty { tick: need }) => have >= need,
		}
	}

	pub fn is_fresher_than(self, other: DirtyState) -> bool {
		match (self, other) {
			(DirtyState::UpToDate, DirtyState::UpToDate) => false,
			(DirtyState::UpToDate, _) => true,
			(_, DirtyState::UpToDate) => false,
			(DirtyState::Dirty { tick: a }, DirtyState::Dirty { tick: b }) => a > b,
		}
	}
}

impl PartialOrd for DirtyState {
	fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
		Some(self.cmp(other))
	}
}

impl Ord for DirtyState {
	fn cmp(&self, other: &Self) -> std::cmp::Ordering {
		match (self, other) {
			(DirtyState::UpToDate, DirtyState::UpToDate) => std::cmp::Ordering::Equal,
			(DirtyState::UpToDate, _) => std::cmp::Ordering::Greater,
			(_, DirtyState::UpToDate) => std::cmp::Ordering::Less,
			(DirtyState::Dirty { tick: a }, DirtyState::Dirty { tick: b }) => a.cmp(b),
		}
	}
}

pub trait DataType: 'static {
	type Params: Clone + Hash + PartialEq + Eq + Send + Sync + 'static;
	type Data: Clone + Send + Sync + 'static;
	type Diff: Clone + Send + Sync + 'static;
}

pub struct StorageRequestArgs<'a, DT: DataType> {
	pub params: &'a DT::Params,
	pub allowed_tick: DirtyState, // UpToDate -> Only up to date data; Dirty(tick) -> Reject data before tick
}

impl<'a, DT: DataType> StorageRequestArgs<'a, DT> {
	pub fn new(params: &'a DT::Params, allowed_tick: DirtyState) -> Self {
		Self { params, allowed_tick }
	}
}

impl<DT: DataType> Clone for StorageRequestArgs<'_, DT> {
	fn clone(&self) -> Self { *self }
}

impl<DT: DataType> Copy for StorageRequestArgs<'_, DT> {}

pub struct CostArgs<'a, DT: DataType> {
	pub param_id: crate::ParamId,
	pub params: &'a DT::Params,
	pub allowed_tick: DirtyState,
}

impl<DT: DataType> Clone for CostArgs<'_, DT> {
	fn clone(&self) -> Self { *self }
}

impl<DT: DataType> Copy for CostArgs<'_, DT> {}

#[derive(ScheduleLabel, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct BileDataSchedule;

#[derive(SystemSet, Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BileDataSystemSet {
	PropagateDirty,
	Cancel,
	Request,
	PassData,
	Store, // Storages move the data to where it is kept
	UpdateStateTick,
}

pub struct BileDataDefaultPlugin;

impl Plugin for BileDataDefaultPlugin {
	fn build(&self, app: &mut App) {
		app.init_schedule(BileDataSchedule);
		app.world_mut()
			.resource_mut::<MainScheduleOrder>()
			.insert_after(Update, BileDataSchedule);

		app.configure_sets(
			BileDataSchedule,
			(
				BileDataSystemSet::PropagateDirty,
				BileDataSystemSet::Cancel,
				BileDataSystemSet::Request,
				BileDataSystemSet::PassData,
				BileDataSystemSet::Store,
				BileDataSystemSet::UpdateStateTick,
			).chain(),
		);

		app.init_resource::<StateTick>();
		app.add_systems(BileDataSchedule, update_state_tick.in_set(BileDataSystemSet::UpdateStateTick));
	}
}
