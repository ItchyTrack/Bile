use std::{
	hash::Hash,
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
};

use bevy::{
	app::MainScheduleOrder,
	ecs::{
		change_detection::Tick,
		schedule::ScheduleLabel,
		system::{SystemAccess, SystemMeta, SystemParam, SystemParamValidationError},
		world::unsafe_world_cell::UnsafeWorldCell,
	},
	prelude::*,
};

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

/// Each stage has its own schedule. The API for a data type orders its
/// storage and nodes within that schedule, independently of other types.
#[derive(ScheduleLabel, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PreBileTickSchedule;
#[derive(ScheduleLabel, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PrePropagateDirtySchedule;
#[derive(ScheduleLabel, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PropagateDirtySchedule;
#[derive(ScheduleLabel, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CancelSchedule;
#[derive(ScheduleLabel, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RequestSchedule;
#[derive(ScheduleLabel, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PassDataSchedule;

/// Resource flag coalesced by [`Notifier`].
pub trait WorkFlag: Resource {
	fn set(&self);
}

/// [`SystemParam`] that coalesces [`WorkFlag::set`] calls for the duration of a system run.
pub struct Notifier<'w, R: WorkFlag> {
	work: Res<'w, R>,
	dirty: bool,
}

impl<R: WorkFlag> Notifier<'_, R> {
	/// Marks the flag to be set when this system finishes.
	pub fn notify(&mut self) { self.dirty = true; }
}

impl<R: WorkFlag> Drop for Notifier<'_, R> {
	fn drop(&mut self) {
		if self.dirty {
			self.work.set();
		}
	}
}

// SAFETY: Delegates state, access, and validation directly to `Res<'static, R>`.
unsafe impl<R: WorkFlag> SystemParam for Notifier<'_, R> {
	type State = <Res<'static, R> as SystemParam>::State;
	type Item<'w, 's> = Notifier<'w, R>;

	fn init_state(world: &mut World) -> Self::State {
		<Res<'static, R> as SystemParam>::init_state(world)
	}

	fn init_access(state: &Self::State, system_meta: &mut SystemMeta, system_access: &mut SystemAccess, world: &mut World) {
		<Res<'static, R> as SystemParam>::init_access(state, system_meta, system_access, world);
	}

	unsafe fn get_param<'w, 's>(
		state: &'s mut Self::State, system_meta: &SystemMeta, world: UnsafeWorldCell<'w>, change_tick: Tick,
	) -> Result<Self::Item<'w, 's>, SystemParamValidationError> {
		// SAFETY: Upheld by caller and identical to `Res<R>::get_param`.
		let work = unsafe { <Res<'static, R> as SystemParam>::get_param(state, system_meta, world, change_tick) }?;
		Ok(Notifier { work, dirty: false })
	}
}

pub type BileNotifier<'w> = Notifier<'w, BileWork>;
pub type DirtyNotifier<'w> = Notifier<'w, DirtyWork>;

#[derive(Resource, Clone, Default)]
pub struct BileWork(Arc<AtomicBool>);

impl BileWork {
	/// Signals that Bile has work to process.
	pub fn notify(&self) { self.0.store(true, Ordering::Relaxed); }

	fn take(&self) -> bool { self.0.swap(false, Ordering::Relaxed) }
}

impl WorkFlag for BileWork {
	fn set(&self) { self.notify(); }
}

#[derive(Resource, Default)]
pub struct DirtyWork(AtomicBool);

impl DirtyWork {
	/// A receiver can forward a notification after downstream storage has already run.
	pub fn propagate_again(&self) { self.0.store(true, Ordering::Relaxed); }
}

impl WorkFlag for DirtyWork {
	fn set(&self) { self.propagate_again(); }
}

pub fn run(world: &mut World) {
	for _ in 0..4 {
		world.run_schedule(PreBileTickSchedule);
		if !world.resource::<BileWork>().take() {
			break;
		}
		loop {
			world.run_schedule(PrePropagateDirtySchedule);
			if !world.resource::<DirtyWork>().0.swap(false, Ordering::Relaxed) {
				break;
			}
			let _zone = tracy_client::span!("bile_data::propagate_dirty");
			world.run_schedule(PropagateDirtySchedule);
		}
		world.run_schedule(CancelSchedule);
		world.run_schedule(RequestSchedule);
		world.run_schedule(PassDataSchedule);
		world.get_resource_mut::<StateTick>().unwrap().current_tick += 1;
	}
}

pub struct BileDataDefaultPlugin;

impl Plugin for BileDataDefaultPlugin {
	fn build(&self, app: &mut App) {
		app.init_resource::<StateTick>()
			.init_resource::<BileWork>()
			.init_resource::<DirtyWork>()
			.init_schedule(PreBileTickSchedule)
			.init_schedule(PrePropagateDirtySchedule)
			.init_schedule(PropagateDirtySchedule)
			.init_schedule(CancelSchedule)
			.init_schedule(RequestSchedule)
			.init_schedule(PassDataSchedule)
			.add_systems(BileDataSchedule, run);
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
