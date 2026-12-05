use std::{
	any::TypeId,
	future::Future,
	pin::Pin,
	sync::{Arc, Mutex, atomic::{AtomicBool, Ordering}},
	task::{Context, Poll, Waker},
};

use bevy::{
	ecs::{
		change_detection::Tick,
		system::{SystemAccess, SystemMeta, SystemParam, SystemParamItem, SystemParamValidationError},
		world::{DeferredWorld, unsafe_world_cell::UnsafeWorldCell},
	},
	prelude::*,
};
use rustc_hash::FxHashSet;

use crate::{BileDataSchedule, BileDataSystemSet};

/// [`SystemParam`] wrapper that lets a non-exclusive system extract `P` multiple times
/// in sequence without taking `&mut World`.
pub struct BatchParam<'w, 's, P: SystemParam + 'static> {
	state: &'s mut P::State,
	world: UnsafeWorldCell<'w>,
	system_meta: SystemMeta,
	change_tick: Tick,
}

impl<P: SystemParam + 'static> BatchParam<'_, '_, P> {
	/// Calls `f` with a fresh `SystemParamItem` for `P`.
	///
	/// Each item is consumed and dropped before the next call starts, preserving Bevy's
	/// single-access invariant for `P`.
	pub fn run<R>(&mut self, f: impl FnOnce(SystemParamItem<'_, '_, P>) -> R) -> R {
		// SAFETY: `self.state` registered `P`'s access in `init_access` and `self` is borrowed
		// mutably, so at most one `SystemParamItem<P>` is live at a time.
		let item = unsafe { P::get_param(self.state, &self.system_meta, self.world, self.change_tick) }
			.unwrap_or_else(|e| panic!("BatchParam<{}> invalid: {e}", std::any::type_name::<P>()));
		f(item)
	}
}

// SAFETY: Delegates state, access, apply, queue, and validation directly to `P`.
unsafe impl<P: SystemParam + 'static> SystemParam for BatchParam<'_, '_, P> {
	type State = P::State;
	type Item<'w, 's> = BatchParam<'w, 's, P>;

	fn init_state(world: &mut World) -> Self::State {
		P::init_state(world)
	}

	fn init_access(
		state: &Self::State,
		system_meta: &mut SystemMeta,
		system_access: &mut SystemAccess,
		world: &mut World,
	) {
		P::init_access(state, system_meta, system_access, world);
	}

	fn apply(state: &mut Self::State, system_meta: &SystemMeta, world: &mut World) {
		P::apply(state, system_meta, world);
	}

	fn queue(state: &mut Self::State, system_meta: &SystemMeta, world: DeferredWorld) {
		P::queue(state, system_meta, world);
	}

	unsafe fn get_param<'w, 's>(
		state: &'s mut Self::State,
		system_meta: &SystemMeta,
		world: UnsafeWorldCell<'w>,
		change_tick: Tick,
	) -> Result<Self::Item<'w, 's>, SystemParamValidationError> {
		// SAFETY: Upheld by caller; validated eagerly so Bevy skips the system if `P` is unavailable.
		unsafe { P::get_param(state, system_meta, world, change_tick) }.map(drop)?;
		Ok(BatchParam {
			state,
			world,
			system_meta: system_meta.clone(),
			change_tick,
		})
	}
}

trait ErasedMainJob<P: SystemParam + 'static>: Send + 'static {
	fn call(self: Box<Self>, param: SystemParamItem<'_, '_, P>);
}

struct MainThreadSlot<O> {
	result: Option<O>,
	waker: Option<Waker>,
}

struct MainJob<F, O> {
	func: F,
	slot: Arc<Mutex<MainThreadSlot<O>>>,
}

impl<P, F, O> ErasedMainJob<P> for MainJob<F, O>
where
	P: SystemParam + 'static,
	F: for<'w, 's> FnOnce(SystemParamItem<'w, 's, P>) -> O + Send + 'static,
	O: Send + 'static,
{
	fn call(self: Box<Self>, param: SystemParamItem<'_, '_, P>) {
		let out = (self.func)(param);
		let waker = {
			let mut guard = self.slot.lock().unwrap();
			guard.result = Some(out);
			guard.waker.take()
		};
		if let Some(waker) = waker {
			waker.wake();
		}
	}
}

struct MainThreadQueueInner<P: SystemParam + 'static> {
	has_jobs: AtomicBool,
	jobs: Mutex<Vec<Box<dyn ErasedMainJob<P>>>>,
}

#[doc(hidden)]
#[derive(Resource)]
pub struct MainThreadQueue<P: SystemParam + 'static>(Arc<MainThreadQueueInner<P>>);

impl<P: SystemParam + 'static> Default for MainThreadQueue<P> {
	fn default() -> Self {
		Self(Arc::new(MainThreadQueueInner {
			has_jobs: AtomicBool::new(false),
			jobs: Mutex::new(Vec::new()),
		}))
	}
}

#[derive(Resource, Default)]
struct RegisteredMainThreadParams(FxHashSet<TypeId>);

/// Handle for running Bevy closures using `P` on the main thread from async compute tasks.
///
/// `P` is a Bevy [`SystemParam`] (typically a `lifetimeless` param like `SResMut<Assets<Mesh>>`).
/// The first time a system using `MainThread<P>` is initialized, it registers a parallel flush
/// system in `BileDataSchedule` (ordered `.after(Request).before(PassData)`) whose only access
/// is `P` and its own queue—without taking `&mut World`.
pub struct MainThread<P: SystemParam + 'static> {
	queue: Arc<MainThreadQueueInner<P>>,
}

impl<P: SystemParam + 'static> Clone for MainThread<P> {
	fn clone(&self) -> Self {
		Self { queue: self.queue.clone() }
	}
}

impl<P: SystemParam + 'static> MainThread<P> {
	/// Queues `func` to run in `BileDataSchedule` before `PassData`.
	///
	/// Queuing happens eagerly when called, so dropping the returned future still runs `func`
	/// (allowing fire-and-forget hand-off with `sender.pass(...)`).
	/// `.await`ing the returned future suspends until `func` runs and returns its result.
	pub fn run<F, O>(&self, func: F) -> MainThreadFuture<O>
	where
		F: for<'w, 's> FnOnce(SystemParamItem<'w, 's, P>) -> O + Send + 'static,
		O: Send + 'static,
	{
		let slot = Arc::new(Mutex::new(MainThreadSlot { result: None, waker: None }));
		let job = Box::new(MainJob {
			func,
			slot: slot.clone(),
		});
		let mut guard = self.queue.jobs.lock().unwrap();
		guard.push(job);
		self.queue.has_jobs.store(true, Ordering::Release);
		MainThreadFuture { slot }
	}
}

// SAFETY: Delegates directly to `Res<'static, MainThreadQueue<P>>`.
unsafe impl<P: SystemParam + 'static> SystemParam for MainThread<P> {
	type State = <Res<'static, MainThreadQueue<P>> as SystemParam>::State;
	type Item<'w, 's> = MainThread<P>;

	fn init_state(world: &mut World) -> Self::State {
		world.init_resource::<MainThreadQueue<P>>();
		let newly_registered = world
			.get_resource_or_init::<RegisteredMainThreadParams>()
			.0
			.insert(TypeId::of::<P>());
		if newly_registered {
			let config = flush_main_thread::<P>
				.after(BileDataSystemSet::Request)
				.before(BileDataSystemSet::PassData);
			if let Some(mut schedules) = world.get_resource_mut::<Schedules>() {
				if let Some(schedule) = schedules.get_mut(BileDataSchedule) {
					schedule.add_systems(config);
				} else {
					schedules.add_systems(BileDataSchedule, config);
				}
			}
		}
		<Res<'static, MainThreadQueue<P>> as SystemParam>::init_state(world)
	}

	fn init_access(
		state: &Self::State,
		system_meta: &mut SystemMeta,
		system_access: &mut SystemAccess,
		world: &mut World,
	) {
		<Res<'static, MainThreadQueue<P>> as SystemParam>::init_access(state, system_meta, system_access, world);
	}

	unsafe fn get_param<'w, 's>(
		state: &'s mut Self::State,
		system_meta: &SystemMeta,
		world: UnsafeWorldCell<'w>,
		change_tick: Tick,
	) -> Result<Self::Item<'w, 's>, SystemParamValidationError> {
		// SAFETY: Upheld by caller and identical to `Res<MainThreadQueue<P>>::get_param`.
		let queue = unsafe {
			<Res<'static, MainThreadQueue<P>> as SystemParam>::get_param(state, system_meta, world, change_tick)
		}?;
		Ok(MainThread { queue: queue.0.clone() })
	}
}

/// Optional future returned by [`MainThread::run`].
pub struct MainThreadFuture<O> {
	slot: Arc<Mutex<MainThreadSlot<O>>>,
}

impl<O> Unpin for MainThreadFuture<O> {}

impl<O> Future for MainThreadFuture<O> {
	type Output = O;

	fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
		let mut guard = self.slot.lock().unwrap();
		if let Some(result) = guard.result.take() {
			return Poll::Ready(result);
		}
		guard.waker = Some(cx.waker().clone());
		Poll::Pending
	}
}

fn flush_main_thread<P: SystemParam + 'static>(
	queue: Res<MainThreadQueue<P>>,
	mut param: BatchParam<'_, '_, P>,
	mut jobs: Local<Vec<Box<dyn ErasedMainJob<P>>>>,
) {
	if !queue.0.has_jobs.load(Ordering::Acquire) {
		return;
	}
	{
		let mut guard = queue.0.jobs.lock().unwrap();
		queue.0.has_jobs.store(false, Ordering::Release);
		jobs.clear();
		std::mem::swap(&mut *guard, &mut *jobs);
	}
	for job in jobs.drain(..) {
		param.run(|item| job.call(item));
	}
}
