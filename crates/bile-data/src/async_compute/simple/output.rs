use std::{
	collections::BTreeSet,
	future::Future,
	marker::PhantomData,
	sync::{Arc, Mutex, atomic::{AtomicBool, AtomicUsize, Ordering}},
};

use bevy::{
	ecs::system::{SystemParam, SystemParamFunction},
	prelude::*,
	tasks::{AsyncComputeTaskPool, Task, futures::check_ready},
};
use bevy_trait_query::RegisterExt;
use rustc_hash::FxHashMap;

use crate::{
	BileDataSchedule, BileDataSystemSet, DataType, DirtyState, Request,
	btree_drain,
	cancel_range::in_cancel_range,
	dyn_system_params::DynSystemParams,
	simple::api as simple_api,
};
use super::super::{
	builder::{AsyncComputeBuilder, ComputeTarget, CostFn, register_node_once},
	main_thread::BatchParam,
	query::{NodeQuery, QueryMapper},
	query_source::AsyncQueryParams,
};

struct SimpleSenderInner<DT: DataType> {
	data: Mutex<Option<DT::Data>>,
	ready: AtomicBool,
	cancelled: AtomicBool,
	sender_count: AtomicUsize,
}

/// Handle passed into a `simple` async compute task to deliver its output.
///
/// May be passed directly inside the async task or moved into a [`MainThread::run`](crate::async_compute::MainThread::run)
/// closure so the async task can finish immediately.
pub struct SimpleSender<DT: DataType> {
	inner: Arc<SimpleSenderInner<DT>>,
}

impl<DT: DataType> Clone for SimpleSender<DT> {
	fn clone(&self) -> Self {
		self.inner.sender_count.fetch_add(1, Ordering::Relaxed);
		Self { inner: self.inner.clone() }
	}
}

impl<DT: DataType> Drop for SimpleSender<DT> {
	fn drop(&mut self) {
		self.inner.sender_count.fetch_sub(1, Ordering::AcqRel);
	}
}

impl<DT: DataType> SimpleSender<DT> {
	/// Returns `true` if the node run has been cancelled or superseded.
	pub fn is_cancelled(&self) -> bool {
		self.inner.cancelled.load(Ordering::Acquire)
	}

	/// Delivers the computed output for this run.
	pub fn pass(self, data: DT::Data) {
		let mut guard = self.inner.data.lock().unwrap();
		assert!(
			guard.is_none(),
			"SimpleSender::pass called more than once for {}",
			std::any::type_name::<DT>(),
		);
		*guard = Some(data);
		drop(guard);
		self.inner.ready.store(true, Ordering::Release);
	}
}

#[doc(hidden)]
pub struct SimpleContext<DT: DataType> {
	inner: Arc<SimpleSenderInner<DT>>,
}

impl<DT: DataType> Clone for SimpleContext<DT> {
	fn clone(&self) -> Self {
		Self { inner: self.inner.clone() }
	}
}

impl<DT: DataType> SimpleContext<DT> {
	fn new() -> Self {
		Self {
			inner: Arc::new(SimpleSenderInner {
				data: Mutex::new(None),
				ready: AtomicBool::new(false),
				cancelled: AtomicBool::new(false),
				sender_count: AtomicUsize::new(0),
			}),
		}
	}

	fn make_sender(&self) -> SimpleSender<DT> {
		self.inner.sender_count.fetch_add(1, Ordering::Relaxed);
		SimpleSender { inner: self.inner.clone() }
	}

	fn cancel(&self) {
		self.inner.cancelled.store(true, Ordering::Release);
	}

	fn can_finish(&self, task_done: bool) -> bool {
		if self.inner.ready.load(Ordering::Acquire) {
			return true;
		}
		if task_done && self.inner.sender_count.load(Ordering::Acquire) == 0 {
			if self.inner.ready.load(Ordering::Acquire) {
				return true;
			}
			panic!(
				"Async compute task for {} finished and dropped all SimpleSenders without calling pass()",
				std::any::type_name::<DT>(),
			);
		}
		false
	}

	fn take_output(&self) -> DT::Data {
		self.inner
			.data
			.lock()
			.unwrap()
			.take()
			.expect("SimpleContext::take_output called before SimpleSender::pass")
	}
}

enum SimpleRunPhase<Q: NodeQuery, DT: DataType> {
	WaitingBefore {
		before: Q::BeforeState,
		during: Q::DuringState,
	},
	Running {
		during: Q::DuringState,
		context: SimpleContext<DT>,
		task: Option<Task<()>>,
		task_done: bool,
	},
}

fn cancel_simple_phase<Q: NodeQuery, DT: DataType>(phase: &SimpleRunPhase<Q, DT>) {
	if let SimpleRunPhase::Running { context, .. } = phase {
		context.cancel();
	}
}

struct SimpleActiveRun<Q: NodeQuery, DT: DataType> {
	target_tick: DirtyState,
	dirty_state: DirtyState,
	deps: Q::HeldDeps,
	phase: SimpleRunPhase<Q, DT>,
}

struct SimpleParamEntry<Q: NodeQuery, DT: DataType> {
	waiting: BTreeSet<DirtyState>,
	used: Option<DirtyState>,
	active_run: Option<SimpleActiveRun<Q, DT>>,
	delivered_deps: Option<Q::HeldDeps>,
}

impl<Q: NodeQuery, DT: DataType> Default for SimpleParamEntry<Q, DT> {
	fn default() -> Self {
		Self {
			waiting: BTreeSet::new(),
			used: None,
			active_run: None,
			delivered_deps: None,
		}
	}
}

impl<Q: NodeQuery, DT: DataType> SimpleParamEntry<Q, DT> {
	fn cancel(&mut self, latest: DirtyState, oldest: Option<u64>) {
		btree_drain::set_drain_range(&mut self.waiting, crate::cancel_range::cancel_range(latest, oldest));
		if self.used.is_some_and(|used| in_cancel_range(used, latest, oldest)) {
			self.used = None;
		}
	}

	fn target_tick(&self) -> Option<DirtyState> {
		self.waiting.last().copied()
	}

	fn any_waiting_satisfied(&self, dirty_state: DirtyState) -> bool {
		self.waiting.first().is_some_and(|w| dirty_state.satisfies(*w))
	}

	fn is_active(&self) -> bool {
		!self.waiting.is_empty() || self.used.is_some()
	}

	fn finish(&mut self, run_dirty: DirtyState) -> bool {
		let satisfied = btree_drain::set_drain_range(&mut self.waiting, ..=run_dirty);
		let Some(&wanted) = satisfied.last() else { return false };
		self.used = Some(self.used.map_or(wanted, |prev| prev.max(wanted)));
		true
	}
}

enum SimpleEvent<DT: DataType> {
	Request(Request<DT>),
	Cancel(DT::Params, DirtyState, Option<u64>),
}

struct SimplePendingSpawn<DT: DataType, Q: NodeQuery> {
	params: DT::Params,
	input: Q::Input,
	context: SimpleContext<DT>,
}

#[derive(Component)]
pub struct SimpleAsyncNode<DT: DataType, Q: NodeQuery, Map, Func, Marker> {
	cost: CostFn<DT>,
	map: Map,
	func: Option<Func>,
	slots: Vec<Entity>,
	events: Vec<SimpleEvent<DT>>,
	entries: FxHashMap<DT::Params, SimpleParamEntry<Q, DT>>,
	pending_spawns: Vec<SimplePendingSpawn<DT, Q>>,
	to_release: Vec<Q::HeldDeps>,
	_marker: PhantomData<fn() -> Marker>,
}

impl<DT, Q, Map, Func, Marker> simple_api::SimpleFulfillerAPI<DT>
	for SimpleAsyncNode<DT, Q, Map, Func, Marker>
where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	fn cost(&self, request: &Request<DT>) -> Option<f32> {
		self.cost.eval(request)
	}

	fn request(&mut self, request: Request<DT>) {
		self.events.push(SimpleEvent::Request(request));
	}

	fn cancel(&mut self, params: &DT::Params, latest: DirtyState, oldest: Option<u64>) {
		self.events.push(SimpleEvent::Cancel(params.clone(), latest, oldest));
	}
}

fn propagate_dirty<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<&mut SimpleAsyncNode<DT, Q, Map, Func, Marker>>,
		DynSystemParams<AsyncQueryParams>,
		simple_api::DataDirtier<'static, 'static, DT>,
	)>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	if Q::SLOT_COUNT == 0 { return; }

	let slot_batches: Vec<Vec<Entity>> = params.p0().iter().map(|node| node.slots.clone()).collect();
	if slot_batches.is_empty() { return; }

	let dirtied_per_node: Vec<Q::Dirtied> = {
		let mut dyn_params = params.p1();
		slot_batches
			.iter()
			.map(|slots| Q::drain_dirtied(slots, &mut 0, &mut dyn_params))
			.collect()
	};

	let mut to_mark_dirty = Vec::new();
	{
		let mut nodes = params.p0();
		for (mut node, dirtied) in nodes.iter_mut().zip(dirtied_per_node) {
			for (out_params, entry) in &mut node.entries {
				if let Some(run) = &mut entry.active_run
					&& let Some(tick) = Q::check_dirtied(&run.deps, &dirtied)
				{
					run.dirty_state = run.dirty_state.min(DirtyState::Dirty { tick });
				}
				if entry.used.is_some()
					&& let Some(deps) = &entry.delivered_deps
					&& let Some(tick) = Q::check_dirtied(deps, &dirtied)
				{
					to_mark_dirty.push((out_params.clone(), tick));
				}
			}
		}
	}

	if !to_mark_dirty.is_empty() {
		let mut dirtier = params.p2();
		for (out_params, tick) in to_mark_dirty {
			dirtier.mark_dirty(&out_params, tick, None);
		}
	}
}

struct SimpleRequestBatch<Q: NodeQuery, DT: DataType> {
	slots: Vec<Entity>,
	to_release: Vec<Q::HeldDeps>,
	running: Vec<(DT::Params, SimpleActiveRun<Q, DT>)>,
	to_begin: Vec<(DT::Params, DirtyState, Q::BeforeParams)>,
}

struct SimpleBegunRun<Q: NodeQuery, P> {
	out_params: P,
	target_tick: DirtyState,
	before: Q::BeforeState,
	during: Q::DuringState,
	deps: Q::HeldDeps,
}

fn update_requests<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<&mut SimpleAsyncNode<DT, Q, Map, Func, Marker>>,
		DynSystemParams<AsyncQueryParams>,
	)>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	let slot_batches: Vec<Vec<Entity>> = params.p0().iter().map(|node| node.slots.clone()).collect();
	if slot_batches.is_empty() { return; }

	let initial_to_release: Vec<Vec<Q::HeldDeps>> = {
		let mut nodes = params.p0();
		nodes.iter_mut().map(|mut node| std::mem::take(&mut node.to_release)).collect()
	};

	let completed_per_node: Vec<Q::Completed> = {
		let mut dyn_params = params.p1();
		for (slots, releases) in slot_batches.iter().zip(initial_to_release) {
			for deps in releases {
				Q::release_deps(deps, slots, &mut 0, &mut dyn_params);
			}
		}
		slot_batches
			.iter()
			.map(|slots| Q::drain_completed(slots, &mut 0, &mut dyn_params))
			.collect()
	};

	// Step 1: apply events, advance `Before` states, queue ready tasks, and extract running/new runs.
	let mut batches: Vec<SimpleRequestBatch<Q, DT>> = Vec::with_capacity(slot_batches.len());
	{
		let mut nodes = params.p0();
		for (mut node, completed) in nodes.iter_mut().zip(&completed_per_node) {
			let node = &mut *node;
			for event in std::mem::take(&mut node.events) {
				match event {
					SimpleEvent::Request(request) => {
						node.entries.entry(request.params).or_default().waiting.insert(request.allowed_tick);
					}
					SimpleEvent::Cancel(out_params, latest, oldest) => {
						let Some(entry) = node.entries.get_mut(&out_params) else { continue };
						entry.cancel(latest, oldest);
						if !entry.is_active() {
							let entry = node.entries.remove(&out_params).expect("just found");
							if let Some(run) = entry.active_run {
								cancel_simple_phase(&run.phase);
								node.to_release.push(run.deps);
							}
							if let Some(deps) = entry.delivered_deps {
								node.to_release.push(deps);
							}
						} else if entry.target_tick().is_none()
							&& let Some(run) = entry.active_run.take()
						{
							cancel_simple_phase(&run.phase);
							node.to_release.push(run.deps);
						}
					}
				}
			}

			let mut running = Vec::new();
			let mut to_begin = Vec::new();
			let entry_keys: Vec<_> = node.entries.keys().cloned().collect();
			for out_params in entry_keys {
				let Some(entry) = node.entries.get_mut(&out_params) else { continue };
				let mut is_running = false;
				if let Some(mut run) = entry.active_run.take() {
					if let SimpleRunPhase::WaitingBefore { before, .. } = &mut run.phase {
						Q::advance_before(before, run.target_tick, completed);
					}
					if !entry.any_waiting_satisfied(run.dirty_state) {
						cancel_simple_phase(&run.phase);
						node.to_release.push(run.deps);
					} else {
						match run.phase {
							SimpleRunPhase::WaitingBefore { before, during } if Q::is_before_ready(&before) => {
								let (input, before_dirty) = Q::take_input(before, &during, run.target_tick);
								run.dirty_state = run.dirty_state.min(before_dirty);
								if entry.any_waiting_satisfied(run.dirty_state) {
									let context = SimpleContext::new();
									node.pending_spawns.push(SimplePendingSpawn {
										params: out_params.clone(),
										input,
										context: context.clone(),
									});
									run.phase = SimpleRunPhase::Running {
										during,
										context,
										task: None,
										task_done: false,
									};
									running.push((out_params.clone(), run));
									is_running = true;
								} else {
									node.to_release.push(run.deps);
								}
							}
							SimpleRunPhase::WaitingBefore { before, during } => {
								run.phase = SimpleRunPhase::WaitingBefore { before, during };
								entry.active_run = Some(run);
							}
							SimpleRunPhase::Running { .. } => {
								running.push((out_params.clone(), run));
								is_running = true;
							}
						}
					}
				}
				if entry.active_run.is_none()
					&& !is_running
					&& let Some(target) = entry.target_tick()
				{
					let before_params = node.map.map(&out_params);
					to_begin.push((out_params, target, before_params));
				}
			}

			batches.push(SimpleRequestBatch {
				slots: node.slots.clone(),
				to_release: std::mem::take(&mut node.to_release),
				running,
				to_begin,
			});
		}
	}

	// Step 2: release dropped deps, pump active `During` queries, and begin new runs via `dyn_params`.
	let mut begun_per_node: Vec<Vec<SimpleBegunRun<Q, DT::Params>>> = Vec::with_capacity(batches.len());
	{
		let mut dyn_params = params.p1();
		for (batch, completed) in batches.iter_mut().zip(&completed_per_node) {
			for deps in std::mem::take(&mut batch.to_release) {
				Q::release_deps(deps, &batch.slots, &mut 0, &mut dyn_params);
			}
			for (_, run) in &mut batch.running {
				if let SimpleRunPhase::Running { during, .. } = &mut run.phase {
					Q::pump_during(
						during,
						&mut run.deps,
						completed,
						&batch.slots,
						&mut 0,
						&mut dyn_params,
						&mut run.dirty_state,
					);
				}
			}
			let mut begun = Vec::with_capacity(batch.to_begin.len());
			for (out_params, target_tick, before_params) in std::mem::take(&mut batch.to_begin) {
				let (before, during, deps) = Q::begin_run(
					before_params,
					target_tick,
					&batch.slots,
					&mut 0,
					&mut dyn_params,
				);
				begun.push(SimpleBegunRun { out_params, target_tick, before, during, deps });
			}
			begun_per_node.push(begun);
		}
	}

	// Step 3: restore pumped runs and queue any immediately-ready begun runs.
	let mut nodes = params.p0();
	for ((mut node, batch), begun_list) in nodes.iter_mut().zip(batches).zip(begun_per_node) {
		let node = &mut *node;
		for (out_params, run) in batch.running {
			let Some(entry) = node.entries.get_mut(&out_params) else {
				cancel_simple_phase(&run.phase);
				node.to_release.push(run.deps);
				continue;
			};
			if entry.any_waiting_satisfied(run.dirty_state) {
				entry.active_run = Some(run);
			} else {
				cancel_simple_phase(&run.phase);
				node.to_release.push(run.deps);
			}
		}

		for begun in begun_list {
			let Some(entry) = node.entries.get_mut(&begun.out_params) else {
				node.to_release.push(begun.deps);
				continue;
			};
			if Q::is_before_ready(&begun.before) {
				let (input, before_dirty) = Q::take_input(begun.before, &begun.during, begun.target_tick);
				if entry.any_waiting_satisfied(before_dirty) {
					let context = SimpleContext::new();
					node.pending_spawns.push(SimplePendingSpawn {
						params: begun.out_params.clone(),
						input,
						context: context.clone(),
					});
					entry.active_run = Some(SimpleActiveRun {
						target_tick: begun.target_tick,
						dirty_state: before_dirty,
						deps: begun.deps,
						phase: SimpleRunPhase::Running {
							during: begun.during,
							context,
							task: None,
							task_done: false,
						},
					});
				} else {
					node.to_release.push(begun.deps);
				}
			} else {
				entry.active_run = Some(SimpleActiveRun {
					target_tick: begun.target_tick,
					dirty_state: DirtyState::UpToDate,
					deps: begun.deps,
					phase: SimpleRunPhase::WaitingBefore { before: begun.before, during: begun.during },
				});
			}
		}
	}
}

fn spawn_ready_tasks<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<(Entity, &mut SimpleAsyncNode<DT, Q, Map, Func, Marker>)>,
		BatchParam<'_, '_, Func::Param>,
	)>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Marker: 'static,
	Func: SystemParamFunction<Marker, In = In<Q::NodeInput<DT::Params, SimpleSender<DT>>>>,
	Func::Out: Future<Output = ()> + Send + 'static,
	Func::Param: 'static,
{
	let mut drained = Vec::new();
	{
		let mut nodes = params.p0();
		for (entity, mut node) in &mut nodes {
			if node.pending_spawns.is_empty() { continue; }
			let func = node.func.take().expect("SimpleAsyncNode func missing");
			let pending = std::mem::take(&mut node.pending_spawns);
			drained.push((entity, func, pending));
		}
	}
	if drained.is_empty() { return; }

	let mut results = Vec::with_capacity(drained.len());
	{
		let mut batch = params.p1();
		for (entity, mut func, pending) in drained {
			let mut spawned = Vec::with_capacity(pending.len());
			for item in pending {
				let sender = item.context.make_sender();
				let sys_input = Q::make_node_input(item.params.clone(), item.input, sender);
				let task = batch.run(|sys_params| AsyncComputeTaskPool::get().spawn(func.run(sys_input, sys_params)));
				spawned.push((item.params, task));
			}
			results.push((entity, func, spawned));
		}
	}

	let mut nodes = params.p0();
	for (entity, func, spawned) in results {
		let Ok((_, mut node)) = nodes.get_mut(entity) else { continue };
		node.func = Some(func);
		for (out_params, task) in spawned {
			if let Some(entry) = node.entries.get_mut(&out_params)
				&& let Some(run) = &mut entry.active_run
				&& let SimpleRunPhase::Running { task: slot, .. } = &mut run.phase
			{
				*slot = Some(task);
			}
		}
	}
}

fn pass_outputs<DT, Q, Map, Func, Marker>(
	mut params: ParamSet<(
		Query<(Entity, &mut SimpleAsyncNode<DT, Q, Map, Func, Marker>)>,
		simple_api::DataPasser<'static, 'static, DT>,
	)>,
) where
	DT: DataType,
	Q: NodeQuery,
	Map: QueryMapper<DT::Params, Q>,
	Func: Send + Sync + 'static,
	Marker: 'static,
{
	let mut to_pass = Vec::new();
	{
		let mut nodes = params.p0();
		for (node_entity, mut node) in &mut nodes {
			let node = &mut *node;
			for (out_params, entry) in &mut node.entries {
				let Some(mut run) = entry.active_run.take() else { continue };
				match &mut run.phase {
					SimpleRunPhase::WaitingBefore { .. } => {
						entry.active_run = Some(run);
					}
					SimpleRunPhase::Running { context, task, task_done, .. } => {
						if !*task_done
							&& let Some(t) = task.as_mut()
							&& check_ready(t).is_some()
						{
							*task = None;
							*task_done = true;
						}
						if context.can_finish(*task_done) {
							let SimpleRunPhase::Running { context, .. } = run.phase else { unreachable!() };
							if entry.finish(run.dirty_state) {
								if let Some(old_deps) = entry.delivered_deps.replace(run.deps) {
									node.to_release.push(old_deps);
								}
								to_pass.push((node_entity, out_params.clone(), run.dirty_state, context.take_output()));
							} else {
								node.to_release.push(run.deps);
							}
						} else {
							entry.active_run = Some(run);
						}
					}
				}
			}
		}
	}
	if to_pass.is_empty() { return; }

	let mut passer = params.p1();
	for (node_entity, out_params, run_dirty, output) in to_pass {
		passer.pass_data(node_entity, &out_params, run_dirty, output);
	}
}

/// [`ComputeTarget`] for `bile_data::simple` async compute nodes.
pub struct SimpleTarget<DT: DataType>(PhantomData<fn() -> DT>);

impl<DT: DataType> ComputeTarget for SimpleTarget<DT> {
	type Data = DT;
	type Sender = SimpleSender<DT>;

	fn install<Q, Map, Func, Fut, Marker>(
		app: &mut App,
		map: Map,
		cost: CostFn<DT>,
		func: Func,
	) where
		Q: NodeQuery,
		Map: QueryMapper<DT::Params, Q>,
		Marker: 'static,
		Fut: Future<Output = ()> + Send + 'static,
		Func: SystemParamFunction<Marker, In = In<Q::NodeInput<DT::Params, SimpleSender<DT>>>, Out = Fut>,
		Func::Param: 'static,
	{
		let mut slots = Vec::new();
		Q::register_and_spawn_slots(app, &mut slots);
		let _ = Func::Param::init_state(app.world_mut());
		app.world_mut().spawn((
			Name::new(std::any::type_name::<DT>()),
			SimpleAsyncNode::<DT, Q, Map, Func, Marker> {
				cost,
				map,
				func: Some(func),
				slots,
				events: Vec::new(),
				entries: FxHashMap::default(),
				pending_spawns: Vec::new(),
				to_release: Vec::new(),
				_marker: PhantomData,
			},
		));
		register_node_once::<SimpleAsyncNode<DT, Q, Map, Func, Marker>>(app, |app| {
			app.register_component_as::<dyn simple_api::FulfillerAPI<DT>, SimpleAsyncNode<DT, Q, Map, Func, Marker>>();
			app.add_systems(BileDataSchedule, (
				propagate_dirty::<DT, Q, Map, Func, Marker>.in_set(BileDataSystemSet::PropagateDirty),
				(
					update_requests::<DT, Q, Map, Func, Marker>,
					spawn_ready_tasks::<DT, Q, Map, Func, Marker>,
				).chain().in_set(BileDataSystemSet::Request),
				pass_outputs::<DT, Q, Map, Func, Marker>.in_set(BileDataSystemSet::PassData),
			));
		});
	}
}

pub trait BileAddAsyncComputeSimple {
	fn compute_simple<DT: DataType>(&mut self) -> AsyncComputeBuilder<'_, SimpleTarget<DT>>;
}

impl BileAddAsyncComputeSimple for App {
	fn compute_simple<DT: DataType>(&mut self) -> AsyncComputeBuilder<'_, SimpleTarget<DT>> {
		AsyncComputeBuilder::new(self)
	}
}
