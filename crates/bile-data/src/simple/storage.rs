//! Shared request bookkeeping for in-memory, component and scene data.
use std::cmp::Reverse;

use bevy::{ecs::system::SystemParam, prelude::*};
use rustc_hash::{FxHashMap, FxHashSet};
use small_map::FxSmallMap;
use smallvec::SmallVec;

use super::{api::*, diff};
use crate::{
	CancelSchedule,
	DataType,
	DirtyState,
	DirtyWork,
	IdMap,
	ParamId,
	ParamIdAllocator,
	PassDataSchedule,
	PropagateDirtySchedule,
	RequestSchedule,
	StateTick,
	cancel_range::{CancelRange, cancel_sorted},
	simple::{CancelSet, PassDataSet, PropagateDirtySet, RequestSet},
};

#[derive(Default)]
struct Interest {
	local: Option<ParamId>, // internal requests don't need a reply
	waiting: SmallVec<[DirtyState; 2]>,
	used: SmallVec<[DirtyState; 1]>,
}

impl Interest {
	fn answer(&mut self, state: DirtyState) -> bool {
		let count = self.waiting.partition_point(|&w| w <= state);
		if count == 0 {
			return false;
		}
		// World-backed consumers replace their previous value on refresh.
		if self.local.is_none() {
			self.used.clear();
			self.used.push(self.waiting[count - 1]);
			self.waiting.drain(..count);
			return true;
		}
		// A single answer may cover several independently cancellable holds.
		for tick in self.waiting.drain(..count) {
			if let Err(pos) = self.used.binary_search(&tick) {
				self.used.insert(pos, tick);
			}
		}
		true
	}
}

/// `data` is empty while the value lives in the world. The storage supplies a reader for that case.
pub struct Stored<DT: DataType> {
	pub data: Option<DT::Data>,
	pub dirty_state: DirtyState,
	source: Entity,
}

pub struct Entry<DT: DataType, E> {
	pub extra: E,
	pub pinned: bool, // world-backed values may outlive a failed internal request
	pub stored: Option<Stored<DT>>,
	requesters: FxSmallMap<2, Entity, Interest>,
	fulfillers: FxSmallMap<2, Entity, SmallVec<[DirtyState; 2]>>,
}

impl<DT: DataType, E: Default> Default for Entry<DT, E> {
	fn default() -> Self { Self { pinned: false, extra: default(), stored: None, requesters: default(), fulfillers: default() } }
}

impl<DT: DataType, E> Entry<DT, E> {
	pub fn data(&self, read: impl FnOnce(&E) -> DT::Data) -> Option<DT::Data> {
		Some(self.stored.as_ref()?.data.clone().unwrap_or_else(|| read(&self.extra)))
	}

	pub fn requested_by(&self, entity: Entity) -> bool { self.requesters.get(&entity).is_some() }

	pub fn waiting(&self, entity: Entity) -> bool { self.requesters.get(&entity).is_some_and(|interest| !interest.waiting.is_empty()) }

	fn in_flight(&self, tick: DirtyState) -> bool { self.fulfillers.iter().any(|(_, ticks)| ticks.binary_search(&tick).is_ok()) }

	// A retry must not ask a requester that depends on it, even indirectly through a newer request.
	fn waiting_for(&self, tick: DirtyState) -> SmallVec<[Entity; 2]> {
		let mut found: SmallVec<[Entity; 2]> = SmallVec::new();
		loop {
			let next = self.requesters.iter().find(|(entity, interest)| {
				!found.contains(entity)
					&& interest.waiting.iter().any(|&w| {
						w == tick
							|| w > tick && found.iter().any(|source| self.fulfillers.get(source).is_some_and(|ticks| ticks.binary_search(&w).is_ok()))
					})
			});
			let Some((&entity, _)) = next else { return found };
			found.push(entity);
		}
	}
}

#[derive(Resource)]
pub struct Storage<DT: DataType, E: Send + Sync + 'static = ()> {
	pub params: ParamIdAllocator<DT::Params>,
	pub entries: IdMap<ParamId, Entry<DT, E>>,
	diffs: diff::DiffManager<DT>,
}

impl<DT: DataType, E: Send + Sync + 'static> Default for Storage<DT, E> {
	fn default() -> Self { Self { params: default(), entries: default(), diffs: default() } }
}

impl<DT: DataType> Storage<DT> {
	pub fn get(&self, params: &DT::Params) -> Option<(DirtyState, DT::Data)> {
		let stored = self.entries.get(self.params.id(params)?)?.stored.as_ref()?;
		Some((stored.dirty_state, stored.data.clone()?))
	}
}

#[derive(Resource)]
pub struct Costs<DT: DataType> {
	pub requests: Vec<CostArgs<DT>>,
	pub diffs: Vec<diff::CostArgs<DT>>,
	// A failed source is excluded only for the work it returned.
	retries: FxHashMap<(ParamId, DirtyState), (Entity, FailArgs)>,
	queued: FxHashSet<(ParamId, DirtyState)>,
}

impl<DT: DataType> Default for Costs<DT> {
	fn default() -> Self { Self { requests: default(), diffs: default(), retries: default(), queued: default() } }
}

impl<DT: DataType> Costs<DT> {
	pub fn pending(costs: Res<Self>) -> bool { !costs.requests.is_empty() }
	pub fn has_diffs(costs: Res<Self>) -> bool { !costs.diffs.is_empty() }
}

#[derive(SystemParam)]
pub struct StorageIo<'w, 's, DT: DataType> {
	replies: Query<'w, 's, &'static mut Replies<DT>>,
	fulfillers: Query<'w, 's, (Entity, &'static mut Fulfiller<DT>)>,
	appliers: Query<'w, 's, (Entity, &'static mut diff::Applier<DT>)>,
	costs: ResMut<'w, Costs<DT>>,
	tick: Res<'w, StateTick>,
	work: Res<'w, DirtyWork>,
}

#[derive(SystemParam)]
pub struct Inputs<'w, 's, DT: DataType> {
	requests: Query<'w, 's, (Entity, &'static mut Requests<DT>)>,
	removed: ResMut<'w, Removed<DT>>,
}

pub fn has_cancels<DT: DataType>(requests: Query<&Requests<DT>>, removed: Res<Removed<DT>>) -> bool {
	!removed.0.is_empty() || requests.iter().any(|r| !r.cancels.is_empty())
}

pub fn has_requests<DT: DataType>(requests: Query<&Requests<DT>>) -> bool { requests.iter().any(|r| !r.requests.is_empty()) }

pub fn has_dirty<DT: DataType>(nodes: Query<&Fulfiller<DT>>) -> bool { nodes.iter().any(|n| !n.dirtied.is_empty() || !n.fails.is_empty()) }

pub fn has_passes<DT: DataType>(nodes: Query<&Fulfiller<DT>>, appliers: Query<&diff::Applier<DT>>) -> bool {
	nodes.iter().any(|n| !n.passes.is_empty()) || appliers.iter().any(|a| !a.passes.is_empty())
}

impl<DT: DataType, E: Default + Send + Sync + 'static> Storage<DT, E> {
	pub fn request_internal(&mut self, io: &mut StorageIo<DT>, entity: Entity, request: StorageRequestArgs<DT>) {
		self.request(io, entity, None, request, |_| unreachable!("internal requests don't copy data"));
	}

	fn request(
		&mut self, io: &mut StorageIo<DT>, entity: Entity, local: Option<ParamId>, request: StorageRequestArgs<DT>, read: impl Fn(&E) -> DT::Data,
	) -> ParamId {
		let (id, _) = self.params.allocate(request.params);
		let entry = self.entries.get_or_default(id);
		if entry.requesters.get(&entity).is_none() {
			entry.requesters.insert(entity, Interest { local, ..default() });
		}
		let interest = entry.requesters.get_mut(&entity).unwrap();
		interest.local = local;
		let tick = request.allowed_tick;
		if let Err(pos) = interest.waiting.binary_search(&tick) {
			interest.waiting.insert(pos, tick);
		}
		if let Some(stored) = &entry.stored
			&& interest.answer(stored.dirty_state)
		{
			if let Some(param_id) = local
				&& let Ok(mut replies) = io.replies.get_mut(entity)
			{
				replies.passed.push(PassDataArgs { param_id, dirty_state: stored.dirty_state, data: entry.data(read).unwrap() });
			}
		} else if !entry.in_flight(tick) {
			self.queue(&mut io.costs, id, tick);
		}
		id
	}

	fn queue(&self, costs: &mut Costs<DT>, id: ParamId, tick: DirtyState) {
		if !costs.queued.insert((id, tick)) {
			return;
		}
		let arg = CostArgs { param_id: id, params: self.params.get(id).unwrap().clone(), allowed_tick: tick };
		if self.entries[id].stored.is_some()
			&& let Some(candidate) = self.diffs.candidate(costs.requests.len(), &arg)
		{
			costs.diffs.push(candidate);
		}
		costs.requests.push(arg);
	}

	pub fn cancel(&mut self, io: &mut StorageIo<DT>, entity: Entity, cancel: CancelArgs) { self.cancel_requests(io, entity, cancel, false); }

	fn cancel_requests(&mut self, io: &mut StorageIo<DT>, entity: Entity, cancel: CancelArgs, keep_used: bool) {
		let CancelArgs { param_id, range } = cancel;
		let Some(entry) = self.entries.get_mut(param_id) else { return };
		if let Some(interest) = entry.requesters.get_mut(&entity) {
			interest.waiting.retain(|tick| !range.contains(*tick));
			if !keep_used {
				interest.used.retain(|tick| !range.contains(*tick));
			}
			if interest.waiting.is_empty() && interest.used.is_empty() {
				entry.requesters.remove(&entity);
			}
		} else if !entry.requesters.is_empty() {
			return;
		}
		let send = |entity, range, io: &mut StorageIo<DT>| {
			if let Ok((_, mut inbox)) = io.fulfillers.get_mut(entity) {
				inbox.cancels.push(CancelArgs { param_id, range });
			}
		};
		if entry.requesters.is_empty() {
			for (&source, _) in entry.fulfillers.iter() {
				send(source, CancelRange::ALL, io);
			}
			self.diffs.clear_param(param_id);
			if entry.pinned {
				entry.fulfillers = default();
				return;
			}
			self.entries.remove(param_id);
			self.params.remove(param_id);
			return;
		}
		entry.fulfillers.retain(|&source, ticks| {
			let keep = entry.stored.as_ref().filter(|s| s.source == source).map(|s| s.dirty_state);
			cancel_sorted(
				ticks,
				range,
				keep,
				|tick| !entry.requesters.iter().any(|(_, r)| r.waiting.binary_search(&tick).is_ok()),
				|sub| send(source, sub, io),
			);
			!ticks.is_empty() || keep.is_some()
		});
		self.diffs.cancel(param_id, |wanted| range.contains(*wanted) && !entry.requesters.iter().any(|(_, r)| r.waiting.iter().any(|w| w <= wanted)));
	}

	pub fn receive_cancels(&mut self, io: &mut StorageIo<DT>, mut inputs: Inputs<DT>) {
		for (entity, cancel) in inputs.removed.0.drain(..) {
			self.cancel(io, entity, cancel);
		}
		for (entity, mut column) in &mut inputs.requests {
			for cancel in column.cancels.drain(..) {
				self.cancel(io, entity, cancel);
			}
		}
	}

	pub fn receive_requests(&mut self, io: &mut StorageIo<DT>, mut inputs: Inputs<DT>, read: impl Fn(&E) -> DT::Data) {
		for (entity, mut column) in &mut inputs.requests {
			let column = &mut *column;
			for (local, allowed_tick) in column.requests.drain(..) {
				let params = column.ids.get(local).expect("queued parameter");
				let upstream = self.request(io, entity, Some(local), StorageRequestArgs { params, allowed_tick }, &read);
				column.mapped.insert(local, upstream);
			}
		}
	}

	pub fn receive_passes(&mut self, io: &mut StorageIo<DT>, mut changed: impl FnMut(ParamId)) {
		let mut delivered = Vec::new();
		for (source, mut output) in &mut io.fulfillers {
			for PassDataArgs { param_id, dirty_state, data } in output.passes.drain(..) {
				let Some(entry) = self.entries.get_mut(param_id) else { continue };
				let Some(ticks) = entry.fulfillers.get_mut(&source) else { continue };
				ticks.drain(..ticks.partition_point(|&w| w <= dirty_state));
				if let Some(stored) = &entry.stored
					&& stored.dirty_state >= dirty_state
				{
					if ticks.is_empty() && stored.source != source {
						entry.fulfillers.remove(&source);
					}
					continue;
				}
				if let Some(old) = entry.stored.replace(Stored { data: Some(data), dirty_state, source })
					&& old.source != source
					&& entry.fulfillers.get(&old.source).is_some_and(SmallVec::is_empty)
				{
					entry.fulfillers.remove(&old.source);
				}
				self.diffs.rebase(param_id, dirty_state);
				delivered.push(param_id);
			}
		}
		for (source, mut applier) in &mut io.appliers {
			for pass in applier.passes.drain(..) {
				let Some(stored) = self.entries.get_mut(pass.param_id).and_then(|e| e.stored.as_mut()) else { continue };
				if let Some(state) = self.diffs.accept_pass(source, pass.param_id, pass.last_applied_tick, stored.dirty_state) {
					stored.data = Some(pass.data);
					stored.dirty_state = state;
					delivered.push(pass.param_id);
				}
			}
		}
		delivered.sort_unstable();
		delivered.dedup();
		for id in delivered {
			changed(id);
			let entry = &mut self.entries[id];
			let stored = entry.stored.as_ref().unwrap();
			// SmallMap exposes mutable values through retain. Keep every subscription.
			entry.requesters.retain(|&entity, interest| {
				if interest.answer(stored.dirty_state)
					&& let Some(param_id) = interest.local
					&& let Ok(mut replies) = io.replies.get_mut(entity)
				{
					replies.passed.push(PassDataArgs { param_id, dirty_state: stored.dirty_state, data: stored.data.as_ref().unwrap().clone() });
				}
				true
			});
		}
	}

	/// Failure cutoffs select outstanding requests to retry. An existing snapshot
	/// can only become stale from the current tick onward.
	pub fn receive_dirty(
		&mut self, io: &mut StorageIo<DT>, read: impl Fn(&E) -> DT::Data, apply: Option<fn(&mut DT::Data, &DT::Diff) -> bool>,
		mut changed: impl FnMut(ParamId),
	) {
		let dirtied_tick = io.tick.dirtied_tick();
		let mut notified = false;
		let mut retries = Vec::new();
		for (source, mut output) in &mut io.fulfillers {
			let output = &mut *output;
			output.fails.sort_by_key(|args| (args.param_id, args.oldest));
			output.fails.dedup_by_key(|args| args.param_id);
			for args in output.fails.drain(..) {
				let id = args.param_id;
				let Some(entry) = self.entries.get_mut(id) else { continue };
				let Some(ticks) = entry.fulfillers.get_mut(&source) else { continue };
				ticks.retain(|tick| !args.fails(*tick));
				if ticks.is_empty() {
					entry.fulfillers.remove(&source);
				}
				if entry.stored.as_ref().is_some_and(|stored| stored.source == source) {
					output.dirtied.push(DirtyDataArgs { param_id: id, diff: None });
				}
				for &tick in entry.requesters.iter().flat_map(|(_, interest)| &interest.waiting) {
					if args.fails(tick) && !entry.in_flight(tick) {
						retries.push((source, args, tick));
					}
				}
			}
			for DirtyDataArgs { param_id: id, mut diff } in output.dirtied.drain(..) {
				let Some(entry) = self.entries.get_mut(id) else { continue };
				if let Some(stored) = &mut entry.stored {
					let applied = stored.dirty_state == DirtyState::UpToDate
						&& diff.as_ref().zip(apply).is_some_and(|(diff, apply)| {
							let data = stored.data.get_or_insert_with(|| read(&entry.extra));
							apply(data, diff)
						});
					if !applied {
						stored.dirty_state = stored.dirty_state.min(DirtyState::Dirty(dirtied_tick));
						self.diffs.record_dirty(id, dirtied_tick, diff.as_ref());
					}
					changed(id);
				}
				let mut readers = entry.requesters.iter().filter_map(|(&entity, interest)| Some((entity, interest.local?))).peekable();
				while let Some((entity, param_id)) = readers.next() {
					if let Ok(mut replies) = io.replies.get_mut(entity) {
						let diff = if readers.peek().is_none() { diff.take() } else { diff.clone() };
						replies.dirtied.push(DirtyDataArgs { param_id, diff });
						notified = true;
					}
				}
			}
		}
		if notified {
			io.work.propagate_again();
		}
		for (source, args, tick) in retries {
			if !self.diffs.is_in_flight(args.param_id, tick) {
				self.queue(&mut io.costs, args.param_id, tick);
				io.costs.retries.insert((args.param_id, tick), (source, args));
			}
		}
	}

	/// Drain bids in request order and move the winning request to the source.
	pub fn dispatch(&mut self, io: &mut StorageIo<DT>, read: impl Fn(&E) -> DT::Data, mut failed: impl FnMut(Entity, ParamId)) {
		let mut costs = std::mem::take(&mut *io.costs);
		for (_, node) in &io.fulfillers {
			assert_eq!(node.costs.len(), costs.requests.len(), "expected one cost per request for {}", std::any::type_name::<DT>());
		}
		for (_, node) in &io.appliers {
			assert_eq!(node.costs.len(), costs.diffs.len(), "expected one cost per diff request");
		}

		let mut unfulfilled: FxHashMap<ParamId, (FailArgs, SmallVec<[DirtyState; 2]>)> = default();
		// Diff candidates form an ordered subset of the full request batch.
		let mut diffs = costs.diffs.drain(..).enumerate().peekable();
		let mut bids = costs.requests.drain(..).enumerate().map(|(i, arg)| {
			let diff = diffs.next_if(|(_, candidate)| candidate.index == i);
			(i, arg, diff)
		});
		// Newer assignments must be visible when checking retry dependencies.
		// Leave ordinary batches in place and keep the original bid indices.
		let mut ordered = Vec::new();
		if !costs.retries.is_empty() {
			ordered.extend(bids.by_ref());
			ordered.sort_by_key(|(_, arg, _)| Reverse(arg.allowed_tick));
		}
		for (i, arg, diff) in ordered.into_iter().chain(bids) {
			let (id, tick) = (arg.param_id, arg.allowed_tick);
			let Some(entry) = self.entries.get_mut(id) else { continue };
			let retry = costs.retries.get(&(id, tick));
			if retry.is_some() && !entry.requesters.iter().any(|(_, interest)| interest.waiting.binary_search(&tick).is_ok()) {
				continue;
			}
			let waiting = retry.map(|_| entry.waiting_for(tick)).unwrap_or_default();
			let regular = io
				.fulfillers
				.iter()
				.filter_map(|(entity, node)| {
					if retry.is_some_and(|&(source, _)| source == entity) || waiting.contains(&entity) {
						return None;
					}
					Some((node.costs[i]?, entity))
				})
				.min_by(|a, b| a.0.total_cmp(&b.0));
			if let Some((pos, candidate)) = diff
				&& let Some((cost, entity)) =
					io.appliers.iter().filter_map(|(e, node)| Some((node.costs[pos]?, e))).min_by(|a, b| a.0.total_cmp(&b.0))
				&& regular.is_none_or(|(best, _)| cost < best)
			{
				let data = entry.data(&read).expect("diff candidate has a base");
				let request = self.diffs.start(entity, candidate, data);
				io.appliers.get_mut(entity).unwrap().1.requests.push(request);
			} else if let Some((_, entity)) = regular {
				if let Some(ticks) = entry.fulfillers.get_mut(&entity) {
					if let Err(pos) = ticks.binary_search(&tick) {
						ticks.insert(pos, tick);
					}
				} else {
					entry.fulfillers.insert(entity, smallvec::smallvec![tick]);
				}
				io.fulfillers.get_mut(entity).unwrap().1.requests.push(arg);
			} else if let Some(&(_, args)) = retry {
				unfulfilled.entry(id).or_insert_with(|| (args, SmallVec::new())).1.push(tick);
			} else {
				panic!("No fulfiller of {} can fulfill the request", std::any::type_name::<DT>());
			}
		}
		for (id, (args, ticks)) in unfulfilled {
			let failures: SmallVec<[_; 2]> = self.entries[id]
				.requesters
				.iter()
				.filter_map(|(&entity, interest)| Some((entity, interest.local, args.for_requester(&interest.waiting, &ticks)?)))
				.collect();
			for (entity, local, args) in failures {
				self.cancel_requests(io, entity, CancelArgs { param_id: id, range: CancelRange::after(args.oldest) }, true);
				if let Some(param_id) = local
					&& let Ok(mut replies) = io.replies.get_mut(entity)
				{
					replies.failed.push(FailArgs { param_id, ..args });
				}
				failed(entity, id);
			}
		}
		for (_, mut node) in &mut io.fulfillers {
			node.costs.clear();
		}
		for (_, mut node) in &mut io.appliers {
			node.costs.clear();
		}
		drop(diffs);
		costs.queued.clear();
		costs.retries.clear();
		*io.costs = costs;
	}
}

fn dirty<DT: DataType>(mut storage: ResMut<Storage<DT>>, mut io: StorageIo<DT>) { storage.receive_dirty(&mut io, |_| unreachable!(), None, |_| {}); }

fn passes<DT: DataType>(mut storage: ResMut<Storage<DT>>, mut io: StorageIo<DT>) { storage.receive_passes(&mut io, |_| {}); }

fn cancels<DT: DataType>(mut storage: ResMut<Storage<DT>>, mut io: StorageIo<DT>, inputs: Inputs<DT>) { storage.receive_cancels(&mut io, inputs); }

fn requests<DT: DataType>(mut storage: ResMut<Storage<DT>>, mut io: StorageIo<DT>, inputs: Inputs<DT>) {
	storage.receive_requests(&mut io, inputs, |_| unreachable!());
}

fn dispatch<DT: DataType>(mut storage: ResMut<Storage<DT>>, mut io: StorageIo<DT>) { storage.dispatch(&mut io, |_| unreachable!(), |_, _| {}); }

pub trait BileAddSimpleStorage {
	fn add_simple_storage<DT: DataType>(&mut self) -> &mut Self;
}

impl BileAddSimpleStorage for App {
	fn add_simple_storage<DT: DataType>(&mut self) -> &mut Self {
		super::configure::<DT>(self);
		self.init_resource::<Storage<DT>>()
			.init_resource::<Costs<DT>>()
			.add_systems(PropagateDirtySchedule, dirty::<DT>.in_set(PropagateDirtySet::<DT>::Storage).run_if(has_dirty::<DT>))
			.add_systems(CancelSchedule, cancels::<DT>.in_set(CancelSet::<DT>::Storage).run_if(has_cancels::<DT>))
			.add_systems(
				RequestSchedule,
				(
					requests::<DT>.in_set(RequestSet::<DT>::Receive).run_if(has_requests::<DT>),
					dispatch::<DT>.in_set(RequestSet::<DT>::Dispatch).run_if(Costs::<DT>::pending),
				),
			)
			.add_systems(PassDataSchedule, passes::<DT>.in_set(PassDataSet::<DT>::Storage).run_if(has_passes::<DT>))
	}
}
