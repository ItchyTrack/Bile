use std::hash::Hash;

use bevy::{app::MainScheduleOrder, ecs::schedule::ScheduleLabel, prelude::*};


/// The [`Resource`] responsible for storing which tick Bile is currently at.
///
/// The value of the tick is used to tell when a piece of data was dirtied.
#[derive(Resource, Default)]
pub struct StateTick {
	current_tick: u64, // Update once per bile schedule run
}

impl StateTick {
	/// Gets the current tick
	pub fn current_tick(&self) -> u64 {
		self.current_tick
	}
}

fn update_state_tick(mut state_tick: ResMut<StateTick>) {
	state_tick.current_tick += 1;
}

/// Represents the dirty state of loaded or requested data.
///
/// If [`Dirty`](DirtyState::Dirty) then the data is old and was first dirtied in `tick`. It is still clean for every tick before that.
///
/// If [`UpToDate`](DirtyState::UpToDate) then the data is not dirty.
///
/// For when in requests it means the requester wants the data at that dirty state or better.
///
/// UpToDate always is newer. Otherwise, the dirty ticks must be compared. Larger is newer.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum DirtyState {
	UpToDate,
	Dirty{tick: u64}
}

impl DirtyState {
	/// Checks if the current dirty state is at least up to data with the required dirty state.
	pub fn satisfies(self, required: DirtyState) -> bool {
		match (self, required) {
			(DirtyState::UpToDate, _) => true,
			(_, DirtyState::UpToDate) => false,
			(DirtyState::Dirty { tick: have }, DirtyState::Dirty { tick: need }) => have >= need,
		}
	}

	/// Check if the current dirty state is newer than the passed dirty state.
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

/// Core trait that defines the [`Params`](`DataType::Params`), [`Data`](`DataType::Data`), and optional [`Diff`](`DataType::Diff`) for an API.
///
/// If [`Diff`](`DataType::Diff`) is unneeded, set ```Diff = ()```.
pub trait DataType: 'static {
	type Params: Clone + Hash + PartialEq + Eq + Send + Sync + 'static;
	type Data: Clone + Send + Sync + 'static;
	type Diff: Clone + Send + Sync + 'static;
}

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
