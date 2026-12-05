use std::{any::TypeId, marker::PhantomData};

use bevy::{
	ecs::system::{SystemParam, SystemParamItem},
	prelude::*,
	tasks::{Task, futures::check_ready},
};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{
	BileDataSchedule, BileDataSystemSet, DataType, DirtyState, Request,
	dyn_system_params::DynSystemParams,
};
use super::{
	main_thread::BatchParam,
	output_backend::OutputBackend,
	query::NodeQuery,
	query_source::AsyncQueryParams,
};

#[doc(hidden)]
pub trait AsyncComputeImpl<Out: OutputBackend>: Send + Sync + 'static {
	type Query: NodeQuery;
	type SpawnParam: SystemParam + 'static;

	fn cost(&self, request: &Request<Out::Data>) -> Option<f32>;
	fn query_params(&self, params: &<Out::Data as DataType>::Params) -> <Self::Query as NodeQuery>::BeforeParams;
	fn spawn(
		&mut self,
		params: &<Out::Data as DataType>::Params,
		input: <Self::Query as NodeQuery>::Input,
		sender: Out::TaskSender,
		system_params: SystemParamItem<'_, '_, Self::SpawnParam>,
	) -> Task<()>;
}

enum NodeEvent<DT: DataType, Meta> {
	Request(Meta, Request<DT>),
	Cancel(DT::Params, DirtyState, Option<u64>),
}

enum RunPhase<Q: NodeQuery, Out: OutputBackend> {
	WaitingBefore {
		before: Q::BeforeState,
		during: Q::DuringState,
	},
	Running {
		during: Q::DuringState,
		context: Out::TaskContext,
		task: Option<Task<()>>,
		task_done: bool,
		delivered_in_flight: bool,
	},
}

fn cancel_phase<Q: NodeQuery, Out: OutputBackend>(phase: &RunPhase<Q, Out>) {
	if let RunPhase::Running { context, .. } = phase {
		Out::cancel_context(context);
	}
}

struct ActiveRun<Q: NodeQuery, Out: OutputBackend> {
	target_tick: DirtyState,
	dirty_state: DirtyState,
	deps: Q::HeldDeps,
	phase: RunPhase<Q, Out>,
}

struct ParamEntry<Q: NodeQuery, Out: OutputBackend> {
	backend: Out::EntryState,
	active_run: Option<ActiveRun<Q, Out>>,
	delivered_deps: Option<Q::HeldDeps>,
	stale_abort: bool,
}

impl<Q: NodeQuery, Out: OutputBackend> Default for ParamEntry<Q, Out> {
	fn default() -> Self {
		Self {
			backend: Out::EntryState::default(),
			active_run: None,
			delivered_deps: None,
			stale_abort: false,
		}
	}
}

struct PendingSpawn<Q: NodeQuery, Out: OutputBackend> {
	out_params: <Out::Data as DataType>::Params,
	input: Q::Input,
	context: Out::TaskContext,
}

#[derive(Component)]
pub struct AsyncComputeNode<N: AsyncComputeImpl<Out>, Out: OutputBackend> {
	node: Option<N>,
	slots: Vec<Entity>,
	events: Vec<NodeEvent<Out::Data, Out::RequestMeta>>,
	entries: FxHashMap<<Out::Data as DataType>::Params, ParamEntry<N::Query, Out>>,
	pending_spawns: Vec<PendingSpawn<N::Query, Out>>,
	to_release: Vec<<N::Query as NodeQuery>::HeldDeps>,
	_marker: PhantomData<fn() -> Out>,
}

impl<N: AsyncComputeImpl<Out>, Out: OutputBackend> AsyncComputeNode<N, Out> {
	fn new(node: N, slots: Vec<Entity>) -> Self {
		Self {
			node: Some(node),
			slots,
			events: Vec::new(),
			entries: FxHashMap::default(),
			pending_spawns: Vec::new(),
			to_release: Vec::new(),
			_marker: PhantomData,
		}
	}

	pub(crate) fn inner(&self) -> &N {
		self.node.as_ref().expect("AsyncComputeNode inner missing")
	}

	pub(crate) fn push_request(&mut self, meta: Out::RequestMeta, request: Request<Out::Data>) {
		self.events.push(NodeEvent::Request(meta, request));
	}

	pub(crate) fn push_cancel(&mut self, params: <Out::Data as DataType>::Params, latest: DirtyState, oldest: Option<u64>) {
		self.events.push(NodeEvent::Cancel(params, latest, oldest));
	}
}

// ============================ Systems ============================

fn propagate_dirty<N: AsyncComputeImpl<Out>, Out: OutputBackend>(
	mut params: ParamSet<(
		Query<&mut AsyncComputeNode<N, Out>>,
		DynSystemParams<AsyncQueryParams>,
		Out::DirtierParam,
	)>,
) {
	if N::Query::SLOT_COUNT == 0 { return; }

	let slot_batches: Vec<Vec<Entity>> = params.p0().iter().map(|node| node.slots.clone()).collect();
	if slot_batches.is_empty() { return; }

	let dirtied_per_node: Vec<<N::Query as NodeQuery>::Dirtied> = {
		let mut dyn_params = params.p1();
		slot_batches
			.iter()
			.map(|slots| N::Query::drain_dirtied(slots, &mut 0, &mut dyn_params))
			.collect()
	};

	let mut to_mark_dirty: Vec<(<Out::Data as DataType>::Params, u64)> = Vec::new();
	{
		let mut nodes = params.p0();
		for (mut node, dirtied) in nodes.iter_mut().zip(dirtied_per_node) {
			let node = &mut *node;
			for (out_params, entry) in &mut node.entries {
				if let Some(run) = &mut entry.active_run
					&& let Some(tick) = N::Query::check_dirtied(&run.deps, &dirtied)
				{
					run.dirty_state = run.dirty_state.min(DirtyState::Dirty { tick });
				}
				if Out::should_notify_dirty(&entry.backend)
					&& let Some(deps) = &entry.delivered_deps
					&& let Some(tick) = N::Query::check_dirtied(deps, &dirtied)
				{
					to_mark_dirty.push((out_params.clone(), tick));
				}
			}
		}
	}

	if !to_mark_dirty.is_empty() {
		let mut dirtier = params.p2();
		for (out_params, tick) in to_mark_dirty {
			Out::mark_dirty(&mut dirtier, &out_params, tick);
		}
	}
}

struct NodeRequestBatch<N: AsyncComputeImpl<Out>, Out: OutputBackend> {
	slots: Vec<Entity>,
	to_release: Vec<<N::Query as NodeQuery>::HeldDeps>,
	running: Vec<(<Out::Data as DataType>::Params, ActiveRun<N::Query, Out>)>,
	to_begin: Vec<(<Out::Data as DataType>::Params, DirtyState, <N::Query as NodeQuery>::BeforeParams)>,
}

struct BegunRun<Q: NodeQuery, P> {
	out_params: P,
	target_tick: DirtyState,
	before: Q::BeforeState,
	during: Q::DuringState,
	deps: Q::HeldDeps,
}

fn update_requests<N: AsyncComputeImpl<Out>, Out: OutputBackend>(
	mut params: ParamSet<(
		Query<&mut AsyncComputeNode<N, Out>>,
		DynSystemParams<AsyncQueryParams>,
	)>,
) {
	let slot_batches: Vec<Vec<Entity>> = params.p0().iter().map(|node| node.slots.clone()).collect();
	if slot_batches.is_empty() { return; }

	let initial_to_release: Vec<Vec<<N::Query as NodeQuery>::HeldDeps>> = {
		let mut nodes = params.p0();
		nodes.iter_mut().map(|mut node| std::mem::take(&mut node.to_release)).collect()
	};

	let completed_per_node: Vec<<N::Query as NodeQuery>::Completed> = {
		let mut dyn_params = params.p1();
		for (slots, releases) in slot_batches.iter().zip(initial_to_release) {
			for deps in releases {
				N::Query::release_deps(deps, slots, &mut 0, &mut dyn_params);
			}
		}
		slot_batches
			.iter()
			.map(|slots| N::Query::drain_completed(slots, &mut 0, &mut dyn_params))
			.collect()
	};

	// Step 1: apply events, advance `Before` states, queue ready tasks, and extract running/new runs.
	let mut batches: Vec<NodeRequestBatch<N, Out>> = Vec::with_capacity(slot_batches.len());
	{
		let mut nodes = params.p0();
		for (mut node, completed) in nodes.iter_mut().zip(&completed_per_node) {
			let node = &mut *node;
			let events = std::mem::take(&mut node.events);
			for event in events {
				match event {
					NodeEvent::Request(meta, request) => {
						let entry = node.entries.entry(request.params).or_default();
						Out::on_request(&mut entry.backend, meta, request.allowed_tick);
					}
					NodeEvent::Cancel(out_params, latest, oldest) => {
						let Some(entry) = node.entries.get_mut(&out_params) else { continue };
						Out::on_cancel(&mut entry.backend, latest, oldest);
						if !Out::is_active(&entry.backend) {
							let entry = node.entries.remove(&out_params).expect("just found");
							if let Some(run) = entry.active_run {
								cancel_phase(&run.phase);
								node.to_release.push(run.deps);
							}
							if let Some(deps) = entry.delivered_deps {
								node.to_release.push(deps);
							}
						} else if Out::target_tick(&entry.backend).is_none()
							&& let Some(run) = entry.active_run.take()
						{
							cancel_phase(&run.phase);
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
					if let RunPhase::WaitingBefore { before, .. } = &mut run.phase {
						N::Query::advance_before(before, run.target_tick, completed);
					}
					if !Out::any_waiting_satisfied(&entry.backend, run.dirty_state) {
						cancel_phase(&run.phase);
						node.to_release.push(run.deps);
						if Out::should_notify_dirty(&entry.backend) {
							entry.stale_abort = true;
						}
					} else {
						match run.phase {
							RunPhase::WaitingBefore { before, during } if N::Query::is_before_ready(&before) => {
								let (input, before_dirty) = N::Query::take_input(before, &during, run.target_tick);
								run.dirty_state = run.dirty_state.min(before_dirty);
								if Out::any_waiting_satisfied(&entry.backend, run.dirty_state) {
									let context = Out::new_context();
									node.pending_spawns.push(PendingSpawn {
										out_params: out_params.clone(),
										input,
										context: context.clone(),
									});
									run.phase = RunPhase::Running {
										during,
										context,
										task: None,
										task_done: false,
										delivered_in_flight: false,
									};
									running.push((out_params.clone(), run));
									is_running = true;
								} else {
									node.to_release.push(run.deps);
								}
							}
							RunPhase::WaitingBefore { before, during } => {
								run.phase = RunPhase::WaitingBefore { before, during };
								entry.active_run = Some(run);
							}
							RunPhase::Running { .. } => {
								running.push((out_params.clone(), run));
								is_running = true;
							}
						}
					}
				}
				if entry.active_run.is_none()
					&& !is_running
					&& let Some(target) = Out::target_tick(&entry.backend)
				{
					let before_params = node.inner().query_params(&out_params);
					to_begin.push((out_params.clone(), target, before_params));
				}
			}

			batches.push(NodeRequestBatch {
				slots: node.slots.clone(),
				to_release: std::mem::take(&mut node.to_release),
				running,
				to_begin,
			});
		}
	}

	// Step 2: release dropped deps, pump active `During` queries, and begin new runs via `dyn_params`.
	let mut begun_per_node: Vec<Vec<BegunRun<N::Query, <Out::Data as DataType>::Params>>> =
		Vec::with_capacity(batches.len());
	{
		let mut dyn_params = params.p1();
		for (batch, completed) in batches.iter_mut().zip(&completed_per_node) {
			for deps in std::mem::take(&mut batch.to_release) {
				N::Query::release_deps(deps, &batch.slots, &mut 0, &mut dyn_params);
			}
			for (_, run) in &mut batch.running {
				if let RunPhase::Running { during, .. } = &mut run.phase {
					N::Query::pump_during(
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
				let (before, during, deps) = N::Query::begin_run(
					before_params,
					target_tick,
					&batch.slots,
					&mut 0,
					&mut dyn_params,
				);
				begun.push(BegunRun { out_params, target_tick, before, during, deps });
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
				cancel_phase(&run.phase);
				node.to_release.push(run.deps);
				continue;
			};
			if Out::any_waiting_satisfied(&entry.backend, run.dirty_state) {
				entry.active_run = Some(run);
			} else {
				cancel_phase(&run.phase);
				node.to_release.push(run.deps);
				if Out::should_notify_dirty(&entry.backend) {
					entry.stale_abort = true;
				}
			}
		}

		for begun in begun_list {
			let Some(entry) = node.entries.get_mut(&begun.out_params) else {
				node.to_release.push(begun.deps);
				continue;
			};
			if N::Query::is_before_ready(&begun.before) {
				let (input, before_dirty) = N::Query::take_input(begun.before, &begun.during, begun.target_tick);
				if Out::any_waiting_satisfied(&entry.backend, before_dirty) {
					let context = Out::new_context();
					node.pending_spawns.push(PendingSpawn {
						out_params: begun.out_params.clone(),
						input,
						context: context.clone(),
					});
					entry.active_run = Some(ActiveRun {
						target_tick: begun.target_tick,
						dirty_state: before_dirty,
						deps: begun.deps,
						phase: RunPhase::Running {
							during: begun.during,
							context,
							task: None,
							task_done: false,
							delivered_in_flight: false,
						},
					});
				} else {
					node.to_release.push(begun.deps);
				}
			} else {
				entry.active_run = Some(ActiveRun {
					target_tick: begun.target_tick,
					dirty_state: DirtyState::UpToDate,
					deps: begun.deps,
					phase: RunPhase::WaitingBefore { before: begun.before, during: begun.during },
				});
			}
		}
	}
}

fn spawn_ready_tasks<N: AsyncComputeImpl<Out>, Out: OutputBackend>(
	mut params: ParamSet<(
		Query<(Entity, &mut AsyncComputeNode<N, Out>)>,
		BatchParam<'_, '_, N::SpawnParam>,
	)>,
) {
	let has_pending = params.p0().iter().any(|(_, node)| !node.pending_spawns.is_empty());
	if !has_pending { return; }

	let drained: Vec<(Entity, N, Vec<PendingSpawn<N::Query, Out>>)> = {
		let mut nodes = params.p0();
		nodes
			.iter_mut()
			.filter(|(_, node)| !node.pending_spawns.is_empty())
			.map(|(entity, mut node)| {
				let inner = node.node.take().expect("AsyncComputeNode inner missing");
				let pending = std::mem::take(&mut node.pending_spawns);
				(entity, inner, pending)
			})
			.collect()
	};

	let mut results = Vec::with_capacity(drained.len());
	{
		let mut batch = params.p1();
		for (entity, mut inner, pending) in drained {
			let mut spawned = Vec::with_capacity(pending.len());
			for item in pending {
				let sender = Out::make_sender(&item.context);
				let task = batch.run(|sys_item| inner.spawn(&item.out_params, item.input, sender, sys_item));
				spawned.push((item.out_params, task));
			}
			results.push((entity, inner, spawned));
		}
	}

	let mut nodes = params.p0();
	for (entity, inner, spawned) in results {
		let Ok((_, mut node)) = nodes.get_mut(entity) else { continue };
		node.node = Some(inner);
		for (out_params, task) in spawned {
			if let Some(entry) = node.entries.get_mut(&out_params)
				&& let Some(run) = &mut entry.active_run
				&& let RunPhase::Running { task: slot, .. } = &mut run.phase
			{
				*slot = Some(task);
			}
		}
	}
}

struct PassItem<N: AsyncComputeImpl<Out>, Out: OutputBackend> {
	node_entity: Entity,
	out_params: <Out::Data as DataType>::Params,
	backend: Out::EntryState,
	stale_abort: bool,
	running: Option<(Out::TaskContext, DirtyState)>,
	delivered_in_flight: bool,
	finished: Option<(Out::TaskContext, Out::TaskOutput, DirtyState, bool, <N::Query as NodeQuery>::HeldDeps)>,
	finish_result: Option<(bool, <N::Query as NodeQuery>::HeldDeps)>,
}

fn pass_outputs<N: AsyncComputeImpl<Out>, Out: OutputBackend>(
	mut params: ParamSet<(
		Query<(Entity, &mut AsyncComputeNode<N, Out>)>,
		Out::PasserParam,
	)>,
) {
	let mut items: Vec<PassItem<N, Out>> = Vec::new();
	{
		let mut nodes = params.p0();
		for (node_entity, mut node) in &mut nodes {
			let node = &mut *node;
			let entry_keys: Vec<_> = node.entries.keys().cloned().collect();
			for out_params in entry_keys {
				let Some(entry) = node.entries.get_mut(&out_params) else { continue };
				let stale_abort = std::mem::take(&mut entry.stale_abort);
				let mut running = None;
				let mut finished = None;
				if let Some(mut run) = entry.active_run.take() {
					match &mut run.phase {
						RunPhase::Running { context, task, task_done, .. } => {
							if !*task_done
								&& let Some(t) = task.as_mut()
								&& check_ready(t).is_some()
							{
								*task = None;
								*task_done = true;
							}
							if Out::can_finish(context, *task_done) {
								let RunPhase::Running { context, delivered_in_flight, .. } = run.phase else { unreachable!() };
								let output = Out::take_task_output(&context);
								finished = Some((context, output, run.dirty_state, delivered_in_flight, run.deps));
							} else {
								running = Some((context.clone(), run.dirty_state));
								entry.active_run = Some(run);
							}
						}
						RunPhase::WaitingBefore { .. } => {
							entry.active_run = Some(run);
						}
					}
				}
				if stale_abort || running.is_some() || finished.is_some() {
					items.push(PassItem {
						node_entity,
						out_params,
						backend: std::mem::take(&mut entry.backend),
						stale_abort,
						running,
						delivered_in_flight: false,
						finished,
						finish_result: None,
					});
				}
			}
		}
	}

	if items.is_empty() { return; }

	{
		let mut passer = params.p1();
		for item in &mut items {
			if item.stale_abort {
				Out::on_stale_abort(&mut passer, item.node_entity, &item.out_params, &mut item.backend);
			}
			if let Some((context, run_dirty)) = &item.running {
				item.delivered_in_flight = Out::pump_running(
					&mut passer,
					item.node_entity,
					&item.out_params,
					&mut item.backend,
					context,
					*run_dirty,
				);
			}
			if let Some((context, output, run_dirty, prev_delivered, deps)) = item.finished.take() {
				let delivered = Out::on_finish(
					&mut passer,
					item.node_entity,
					&item.out_params,
					&mut item.backend,
					context,
					output,
					run_dirty,
				) || prev_delivered;
				item.finish_result = Some((delivered, deps));
			}
		}
	}

	let mut nodes = params.p0();
	for item in items {
		let Ok((_, mut node)) = nodes.get_mut(item.node_entity) else { continue };
		let node = &mut *node;
		let Some(entry) = node.entries.get_mut(&item.out_params) else { continue };
		entry.backend = item.backend;
		if item.delivered_in_flight
			&& let Some(run) = &mut entry.active_run
			&& let RunPhase::Running { delivered_in_flight, .. } = &mut run.phase
		{
			*delivered_in_flight = true;
		}
		if let Some((delivered, deps)) = item.finish_result {
			if delivered {
				if let Some(old_deps) = entry.delivered_deps.replace(deps) {
					node.to_release.push(old_deps);
				}
			} else {
				node.to_release.push(deps);
			}
		}
	}
}

#[derive(Resource, Default)]
struct RegisteredAsyncComputeNodes(FxHashSet<TypeId>);

pub(crate) fn add_node_systems<N: AsyncComputeImpl<Out>, Out: OutputBackend>(
	app: &mut App,
	node: N,
) {
	let mut slots = Vec::new();
	N::Query::register_and_spawn_slots(app, &mut slots);
	let _ = N::SpawnParam::init_state(app.world_mut());
	app.world_mut().spawn((
		Name::new(std::any::type_name::<Out::Data>()),
		AsyncComputeNode::<N, Out>::new(node, slots),
	));
	let newly_registered = app
		.world_mut()
		.get_resource_or_init::<RegisteredAsyncComputeNodes>()
		.0
		.insert(TypeId::of::<AsyncComputeNode<N, Out>>());
	if newly_registered {
		Out::register_fulfiller::<N>(app);
		app.add_systems(BileDataSchedule, (
			propagate_dirty::<N, Out>.in_set(BileDataSystemSet::PropagateDirty),
			(update_requests::<N, Out>, spawn_ready_tasks::<N, Out>).chain().in_set(BileDataSystemSet::Request),
			pass_outputs::<N, Out>.in_set(BileDataSystemSet::PassData),
		));
	}
}
