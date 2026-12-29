use std::{
	hash::Hash,
	sync::atomic::{AtomicBool, Ordering},
};

use bevy::{app::MainScheduleOrder, ecs::schedule::ScheduleLabel, prelude::*};

/// The [`Resource`] responsible for storing which tick Bile is currently at.
///
/// The value of the tick is used to tell when a piece of data was dirtied.
#[derive(Resource, Default)]
pub struct StateTick {
	current_tick: u64, // Update once per bile schedule run
}

impl StateTick {
	/// Gets the current tick.
	pub fn current_tick(&self) -> u64 { self.current_tick }

	/// Gets the [`DirtiedTick`] for data that was dirtied this current tick.
	pub fn dirtied_tick(&self) -> DirtiedTick { DirtiedTick(self.current_tick) }

	/// Gets the [`DirtiedTick`] for data that was last clean this current tick.
	pub fn currently_clean_dirtied_tick(&self) -> DirtiedTick { DirtiedTick::from_last_clean_tick(self.current_tick) }
}

fn update_state_tick(mut state_tick: ResMut<StateTick>) { state_tick.current_tick += 1; }

/// Stored on which tick data was changed/dirtied.
///
/// The data is dirty for >= tick and clean for < tick.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, PartialOrd, Ord)]
pub struct DirtiedTick(pub u64);

impl DirtiedTick {
	/// Gets the [`DirtiedTick`] for when data was last valid on `last_clean_tick` (dirtied on last_clean_tick + 1).
	pub fn from_last_clean_tick(last_clean_tick: u64) -> Self { Self(last_clean_tick + 1) }
}

/// Represents the dirty state of loaded or requested data.
///
/// If [`Dirty`](DirtyState::Dirty) then the data is dirty.
///
/// If [`UpToDate`](DirtyState::UpToDate) then the data is not dirty.
///
/// For when in requests it means the requester wants the data at that dirty state or better.
///
/// UpToDate always is newer. Otherwise, the dirty ticks must be compared. Larger is newer.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum DirtyState {
	UpToDate,
	Dirty(DirtiedTick),
}

impl DirtyState {
	/// Checks if the current dirty state is at least up to data with the required dirty state.
	pub fn satisfies(self, required: DirtyState) -> bool {
		match (self, required) {
			(DirtyState::UpToDate, _) => true,
			(_, DirtyState::UpToDate) => false,
			(DirtyState::Dirty(have), DirtyState::Dirty(need)) => have >= need,
		}
	}

	/// Check if the current dirty state is newer than the passed dirty state.
	pub fn is_fresher_than(self, other: DirtyState) -> bool {
		match (self, other) {
			(DirtyState::UpToDate, DirtyState::UpToDate) => false,
			(DirtyState::UpToDate, _) => true,
			(_, DirtyState::UpToDate) => false,
			(DirtyState::Dirty(a), DirtyState::Dirty(b)) => a > b,
		}
	}
}

impl PartialEq<DirtiedTick> for DirtyState {
	fn eq(&self, other: &DirtiedTick) -> bool {
		match self {
			DirtyState::UpToDate => false,
			DirtyState::Dirty(dirtied_tick) => dirtied_tick == other,
		}
	}
}

impl PartialOrd<DirtiedTick> for DirtyState {
	fn partial_cmp(&self, other: &DirtiedTick) -> Option<std::cmp::Ordering> {
		match self {
			DirtyState::UpToDate => Some(std::cmp::Ordering::Greater),
			DirtyState::Dirty(dirtied_tick) => dirtied_tick.partial_cmp(other),
		}
	}
}

impl PartialOrd for DirtyState {
	fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) }
}

impl Ord for DirtyState {
	fn cmp(&self, other: &Self) -> std::cmp::Ordering {
		match (self, other) {
			(DirtyState::UpToDate, DirtyState::UpToDate) => std::cmp::Ordering::Equal,
			(DirtyState::UpToDate, _) => std::cmp::Ordering::Greater,
			(_, DirtyState::UpToDate) => std::cmp::Ordering::Less,
			(DirtyState::Dirty(a), DirtyState::Dirty(b)) => a.cmp(b),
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
	UpdateStateTick,
}

/// Each stage has its own schedule. The API for a data type orders its
/// storage and nodes within that schedule, independently of other types.
#[derive(ScheduleLabel, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PropagateDirtySchedule;
#[derive(ScheduleLabel, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CancelSchedule;
#[derive(ScheduleLabel, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RequestSchedule;
#[derive(ScheduleLabel, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PassDataSchedule;

#[derive(Resource, Default)]
pub struct DirtyWork(AtomicBool);

impl DirtyWork {
	/// A receiver can forward a notification after downstream storage has already run.
	pub fn propagate_again(&self) { self.0.store(true, Ordering::Relaxed); }
}

pub fn propagate_dirty(world: &mut World) {
	loop {
		let _zone = tracy_client::span!("bile_data::propagate_dirty");
		world.run_schedule(PropagateDirtySchedule);
		if !world.resource::<DirtyWork>().0.swap(false, Ordering::Relaxed) {
			break;
		}
	}
}

pub fn cancel(world: &mut World) { world.run_schedule(CancelSchedule); }
pub fn request(world: &mut World) { world.run_schedule(RequestSchedule); }
pub fn pass_data(world: &mut World) { world.run_schedule(PassDataSchedule); }

/// Process pending columns once without running application systems or advancing the clock.
pub fn flush(world: &mut World) {
	propagate_dirty(world);
	cancel(world);
	request(world);
	pass_data(world);
}

pub struct BileDataDefaultPlugin;

impl Plugin for BileDataDefaultPlugin {
	fn build(&self, app: &mut App) {
		use BileDataSystemSet::*;
		app.init_resource::<StateTick>()
			.init_resource::<DirtyWork>()
			.init_schedule(PropagateDirtySchedule)
			.init_schedule(CancelSchedule)
			.init_schedule(RequestSchedule)
			.init_schedule(PassDataSchedule)
			.configure_sets(BileDataSchedule, (PropagateDirty, Cancel, Request, PassData, UpdateStateTick).chain())
			.add_systems(
				BileDataSchedule,
				(
					propagate_dirty.in_set(PropagateDirty),
					cancel.in_set(Cancel),
					request.in_set(Request),
					pass_data.in_set(PassData),
					update_state_tick.in_set(UpdateStateTick),
				),
			);
		app.world_mut().resource_mut::<MainScheduleOrder>().insert_after(Update, BileDataSchedule);
	}
}

// Implement the label traits without requiring Clone, Eq, Hash or Debug on the data type.
macro_rules! data_set {
	($name:ident { $($variant:ident),+ }) => {
		#[derive(bevy::prelude::SystemSet)]
		pub enum $name<DT: crate::DataType> {
			$($variant,)+
			#[doc(hidden)]
			_Marker(std::marker::PhantomData<fn() -> DT>, std::convert::Infallible),
		}
		impl<DT: crate::DataType> Copy for $name<DT> {}
		impl<DT: crate::DataType> Clone for $name<DT> { fn clone(&self) -> Self { *self } }
		impl<DT: crate::DataType> PartialEq for $name<DT> {
			fn eq(&self, other: &Self) -> bool { std::mem::discriminant(self) == std::mem::discriminant(other) }
		}
		impl<DT: crate::DataType> Eq for $name<DT> {}
		impl<DT: crate::DataType> std::hash::Hash for $name<DT> {
			fn hash<H: std::hash::Hasher>(&self, state: &mut H) { std::mem::discriminant(self).hash(state); }
		}
		impl<DT: crate::DataType> std::fmt::Debug for $name<DT> {
			fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
				let variant = match *self { $(Self::$variant => stringify!($variant),)+ Self::_Marker(_, never) => match never {} };
				write!(f, "{}::{}", std::any::type_name::<Self>(), variant)
			}
		}
	};
}
pub(crate) use data_set;
