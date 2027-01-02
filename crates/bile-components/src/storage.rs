//! Storage for values that move between Bevy entities and the cache.
use bevy::{ecs::system::SystemParam, prelude::*};
use bile_data::{
	DataType,
	DirtyState,
	IdMap,
	ParamId,
	ParamIdAllocator,
	StateTick,
	cancel_range::{CancelRange, cancel_sorted},
	simple::{diff, fulfiller_api as fulfiller, requester_api as requester},
};
use rustc_hash::{FxHashMap, FxHashSet};
use small_map::FxSmallMap;
use smallvec::SmallVec;

pub enum DirtyEvent {
	Changed(ParamId),
	Failed(Entity, ParamId),
}

#[derive(Default)]
struct Interest {
	local: Option<requester::RequesterParamId>, // internal requests don't need a reply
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
	diffs: diff::ParamDiffState<DT>,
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
}

#[derive(Resource)]
pub struct Storage<DT: DataType, E: Send + Sync + 'static> {
	pub params: ParamIdAllocator<DT::Params>,
	pub entries: IdMap<ParamId, Entry<DT, E>>,
	requester_params: FxHashMap<Entity, IdMap<requester::RequesterParamId, ParamId>>,
	queued: FxHashSet<(ParamId, DirtyState)>,
	diff_indices: Vec<usize>,
}

impl<DT: DataType, E: Send + Sync + 'static> Default for Storage<DT, E> {
	fn default() -> Self {
		Self {
			params: default(),
			entries: default(),
			requester_params: default(),
			queued: default(),
			diff_indices: default(),
		}
	}
}

#[derive(SystemParam)]
pub struct CancelIo<'w, 's, DT: DataType> {
	fulfillers: Query<'w, 's, &'static mut fulfiller::Cancels<DT>>,
}

#[derive(SystemParam)]
pub struct RequestIo<'w, 's, DT: DataType> {
	replies: Query<'w, 's, &'static mut requester::Passed<DT>>,
	costs: ResMut<'w, fulfiller::CostRequests<DT>>,
	diff_costs: ResMut<'w, diff::CostRequests<DT>>,
}

#[derive(SystemParam)]
pub struct PassIo<'w, 's, DT: DataType> {
	replies: Query<'w, 's, &'static mut requester::Passed<DT>>,
	fulfillers: Query<'w, 's, (Entity, &'static mut fulfiller::Passes<DT>)>,
	appliers: Query<'w, 's, (Entity, &'static mut diff::Passes<DT>)>,
}

#[derive(SystemParam)]
pub struct DispatchIo<'w, 's, DT: DataType> {
	fulfillers: Query<'w, 's, (Entity, &'static mut fulfiller::Costs<DT>)>,
	appliers: Query<'w, 's, (Entity, &'static mut diff::Costs<DT>)>,
	requests: Query<'w, 's, &'static mut fulfiller::Requests<DT>>,
	diff_requests: Query<'w, 's, &'static mut diff::Requests<DT>>,
	cost_requests: ResMut<'w, fulfiller::CostRequests<DT>>,
	diff_costs: ResMut<'w, diff::CostRequests<DT>>,
}

#[derive(SystemParam)]
pub struct DirtyIo<'w, 's, DT: DataType> {
	replies: Query<'w, 's, &'static mut requester::Dirtied<DT>>,
	failed_replies: Query<'w, 's, &'static mut requester::Failed<DT>>,
	dirties: Query<'w, 's, &'static mut fulfiller::Dirties<DT>>,
	failures: Query<'w, 's, (Entity, &'static mut fulfiller::Failures<DT>)>,
	tick: Res<'w, StateTick>,
}

impl<DT: DataType, E: Default + Send + Sync + 'static> Storage<DT, E> {
	/// Register a component or scene consumer without copying the stored value.
	pub fn request_internal(&mut self, costs: &mut fulfiller::CostRequests<DT>, diff_costs: &mut diff::CostRequests<DT>, entity: Entity, id: ParamId, tick: DirtyState) {
		self.request(costs, diff_costs, entity, None, id, tick);
	}

	fn request(
		&mut self, costs: &mut fulfiller::CostRequests<DT>, diff_costs: &mut diff::CostRequests<DT>, entity: Entity, local: Option<requester::RequesterParamId>, id: ParamId,
		tick: DirtyState,
	) -> Option<DirtyState> {
		let entry = self.entries.get_or_default(id);
		if entry.requesters.get(&entity).is_none() {
			entry.requesters.insert(entity, Interest { local, ..default() });
		}
		let interest = entry.requesters.get_mut(&entity).unwrap();
		interest.local = local;
		if let Err(pos) = interest.waiting.binary_search(&tick) {
			interest.waiting.insert(pos, tick);
		}
		if let Some(stored) = &entry.stored && interest.answer(stored.dirty_state) {
			return Some(stored.dirty_state);
		}
		if !entry.in_flight(tick) {
			self.queue(costs, diff_costs, id, tick);
		}
		None
	}

	fn queue(&mut self, costs: &mut fulfiller::CostRequests<DT>, diff_costs: &mut diff::CostRequests<DT>, id: ParamId, tick: DirtyState) {
		if !self.queued.insert((id, tick)) {
			return;
		}
		let index = costs.len();
		let arg = fulfiller::CostRequestArgs { param_id: id, params: self.params.get(id).unwrap().clone(), allowed_tick: tick };
		if let Some(stored) = &self.entries[id].stored && let Some(candidate) = stored.diffs.candidate(&arg)
		{
			self.diff_indices.push(index);
			diff_costs.push(candidate);
		}
		costs.push(arg);
	}

	pub fn cancel(&mut self, io: &mut CancelIo<DT>, entity: Entity, cancel: fulfiller::CancelArgs) {
		let fulfiller::CancelArgs { param_id, range } = cancel;
		let Some(entry) = self.entries.get_mut(param_id) else { return };
		if let Some(interest) = entry.requesters.get_mut(&entity) {
			interest.waiting.retain(|tick| !range.contains(*tick));
			interest.used.retain(|tick| !range.contains(*tick));
			if interest.waiting.is_empty() && interest.used.is_empty() {
				entry.requesters.remove(&entity);
			}
		} else if !entry.requesters.is_empty() {
			return;
		}
		let send = |entity, range, io: &mut CancelIo<DT>| {
			if let Ok(mut inbox) = io.fulfillers.get_mut(entity) {
				inbox.push(fulfiller::CancelArgs { param_id, range });
			}
		};
		if entry.requesters.is_empty() {
			for (&source, _) in entry.fulfillers.iter() {
				send(source, CancelRange::ALL, io);
			}
			if entry.pinned {
				entry.fulfillers = default();
				if let Some(stored) = &mut entry.stored {
					stored.diffs.clear();
				}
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
		if let Some(stored) = &mut entry.stored {
			stored.diffs.cancel(|wanted| range.contains(*wanted) && !entry.requesters.iter().any(|(_, r)| r.waiting.first().is_some_and(|w| w <= wanted)));
		}
	}

	pub fn receive_cancels(&mut self, io: &mut CancelIo<DT>, cancels: &mut Query<(Entity, &mut requester::Cancels<DT>)>) {
		for (entity, mut column) in cancels {
			for requester::CancelArgs { param_id: local, range } in column.drain(..) {
				let param_id = {
					let Some(mapped) = self.requester_params.get_mut(&entity) else { continue };
					let param_id = if range.is_all() { mapped.remove(local) } else { mapped.get(local).copied() };
					if mapped.is_empty() {
						self.requester_params.remove(&entity);
					}
					param_id
				};
				if let Some(param_id) = param_id {
					self.cancel(io, entity, fulfiller::CancelArgs { param_id, range });
				}
			}
		}
	}

	pub fn receive_requests(&mut self, io: &mut RequestIo<DT>, requests: &mut Query<(Entity, &mut requester::Requests<DT>)>, read: impl Fn(&E) -> DT::Data) {
		for (entity, mut column) in requests {
			for requester::RequestArgs { param_id: local, params, allowed_tick } in column.drain(..) {
				let (id, _) = self.params.allocate(&params);
				self.requester_params.entry(entity).or_default().insert(local, id);
				if let Some(dirty_state) = self.request(&mut io.costs, &mut io.diff_costs, entity, Some(local), id, allowed_tick)
					&& let Ok(mut replies) = io.replies.get_mut(entity)
				{
					let data = self.entries[id].data(&read).expect("cached answer");
					replies.push(requester::PassDataArgs { param_id: local, dirty_state, data });
				}
			}
		}
	}

	pub fn receive_passes(&mut self, io: &mut PassIo<DT>, mut changed: impl FnMut(ParamId)) {
		let mut delivered = Vec::new();
		for (source, mut output) in &mut io.fulfillers {
			for fulfiller::PassDataArgs { param_id, dirty_state, data } in output.drain(..) {
				let Some(entry) = self.entries.get_mut(param_id) else { continue };
				let Some(ticks) = entry.fulfillers.get_mut(&source) else { continue };
				ticks.drain(..ticks.partition_point(|&w| w <= dirty_state));
				if let Some(stored) = &entry.stored && stored.dirty_state >= dirty_state
				{
					if ticks.is_empty() && stored.source != source {
						entry.fulfillers.remove(&source);
					}
					continue;
				}
				if let Some(stored) = &mut entry.stored {
					if stored.source != source && entry.fulfillers.get(&stored.source).is_some_and(SmallVec::is_empty) {
						entry.fulfillers.remove(&stored.source);
					}
					stored.data = Some(data);
					stored.dirty_state = dirty_state;
					stored.source = source;
					stored.diffs.rebase(dirty_state);
				} else {
					entry.stored = Some(Stored { data: Some(data), dirty_state, source, diffs: default() });
				}
				delivered.push(param_id);
			}
		}
		for (source, mut applier) in &mut io.appliers {
			for pass in applier.drain(..) {
				let Some(stored) = self.entries.get_mut(pass.param_id).and_then(|e| e.stored.as_mut()) else { continue };
				if let Some(state) = stored.diffs.accept_pass(source, pass.last_applied_tick, stored.dirty_state) {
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
					replies.push(requester::PassDataArgs { param_id, dirty_state: stored.dirty_state, data: stored.data.as_ref().unwrap().clone() });
				}
				true
			});
		}
	}

	/// Invalidations and failures apply from the current tick onward. Storage does not retry failed requests;
	/// it dirties any snapshot from the failed source and notifies affected waiting requesters.
	pub fn receive_dirty(
		&mut self, io: &mut DirtyIo<DT>, read: impl Fn(&E) -> DT::Data, apply: Option<fn(&mut DT::Data, &DT::Diff) -> bool>,
		mut notify: impl FnMut(DirtyEvent),
	) {
		let dirtied_tick = io.tick.dirtied_tick();
		for mut output in &mut io.dirties {
			for fulfiller::DirtyDataArgs { param_id: id, mut diff } in output.drain(..) {
				let Some(entry) = self.entries.get_mut(id) else { continue };
				if let Some(stored) = &mut entry.stored {
					let applied = stored.dirty_state == DirtyState::UpToDate && diff.as_ref().zip(apply).is_some_and(|(diff, apply)| {
							let data = stored.data.get_or_insert_with(|| read(&entry.extra));
							apply(data, diff)
						});
					if !applied {
						stored.dirty_state = stored.dirty_state.min(DirtyState::Dirty(dirtied_tick));
						stored.diffs.record_dirty(dirtied_tick, diff.as_ref());
					}
					notify(DirtyEvent::Changed(id));
				}
				let mut readers = entry.requesters.iter().filter_map(|(&entity, interest)| Some((entity, interest.local?))).peekable();
				while let Some((entity, param_id)) = readers.next() {
					if let Ok(mut replies) = io.replies.get_mut(entity) {
						let diff = if readers.peek().is_none() { diff.take() } else { diff.clone() };
						replies.push(requester::DirtyDataArgs { param_id, diff });
					}
				}
			}
		}
		for (source, mut failures) in &mut io.failures {
			failures.sort_by_key(|args| (args.param_id, args.oldest));
			failures.dedup_by_key(|args| args.param_id);
			for args in failures.drain(..) {
				let id = args.param_id;
				let Some(entry) = self.entries.get_mut(id) else { continue };
				let Some(ticks) = entry.fulfillers.get_mut(&source) else { continue };
				ticks.retain(|tick| !args.oldest.is_none_or(|t| *tick > t));
				if ticks.is_empty() {
					entry.fulfillers.remove(&source);
				}
				if let Some(stored) = &mut entry.stored
					&& stored.source == source
				{
					stored.dirty_state = stored.dirty_state.min(DirtyState::Dirty(dirtied_tick));
					stored.diffs.record_dirty(dirtied_tick, None);
					notify(DirtyEvent::Changed(id));
					for (&entity, interest) in entry.requesters.iter() {
						if let Some(param_id) = interest.local
							&& let Ok(mut replies) = io.replies.get_mut(entity)
						{
							replies.push(requester::DirtyDataArgs { param_id, diff: None });
						}
					}
				}
				let stored_diffs = entry.stored.as_ref().map(|s| &s.diffs);
				let fulfillers = &entry.fulfillers;
				entry.requesters.retain(|&entity, interest| {
					let mut first_failed: Option<DirtyState> = None;
					interest.waiting.retain(|&mut w| {
						let in_flight = fulfillers.iter().any(|(_, ticks)| ticks.binary_search(&w).is_ok())
							|| stored_diffs.is_some_and(|diffs| diffs.is_in_flight(w));
						if args.oldest.is_none_or(|t| w > t) && !in_flight {
							first_failed = Some(first_failed.map_or(w, |old| old.min(w)));
							false
						} else {
							true
						}
					});
					if let Some(first_failed) = first_failed {
						let max_kept_below = interest
							.waiting
							.iter()
							.filter_map(|&w| match w {
								DirtyState::Dirty(t) if w < first_failed => Some(t),
								_ => None,
							})
							.max();
						let oldest = args.oldest.max(max_kept_below);
						if let Some(param_id) = interest.local
							&& let Ok(mut out) = io.failed_replies.get_mut(entity)
						{
							out.push(requester::FailArgs { param_id, oldest });
						}
						notify(DirtyEvent::Failed(entity, id));
					}
					!interest.waiting.is_empty() || !interest.used.is_empty()
				});
			}
		}
	}

	/// Drain bids in request order and move the winning request to the source.
	pub fn dispatch(&mut self, io: &mut DispatchIo<DT>, read: impl Fn(&E) -> DT::Data) {
		let cost_requests = &mut *io.cost_requests;
		let diff_costs = &mut *io.diff_costs;
		for (_, node) in &io.fulfillers {
			assert_eq!(node.len(), cost_requests.len(), "expected one cost per request for {}", std::any::type_name::<DT>());
		}
		for (_, node) in &io.appliers {
			assert_eq!(node.len(), diff_costs.len(), "expected one cost per diff request");
		}

		self.queued.clear();
		let mut diff_slots = self.diff_indices.drain(..).enumerate().peekable();
		let mut diff_candidates = diff_costs.drain(..);
		for (i, arg) in cost_requests.drain(..).enumerate() {
			let diff = diff_slots.next_if(|&(_, slot)| slot == i).map(|(pos, _)| (pos, diff_candidates.next().unwrap()));
			let (id, tick) = (arg.param_id, arg.allowed_tick);
			let Some(entry) = self.entries.get_mut(id) else { continue };
			let regular = io
				.fulfillers
				.iter()
				.filter_map(|(entity, node)| Some((node[i]?, entity)))
				.min_by(|a, b| a.0.total_cmp(&b.0));
			if let Some((pos, candidate)) = diff
				&& let Some((cost, entity)) = io.appliers.iter().filter_map(|(e, node)| Some((node[pos]?, e))).min_by(|a, b| a.0.total_cmp(&b.0))
				&& regular.is_none_or(|(best, _)| cost < best)
			{
				let data = entry.data(&read).expect("diff candidate has a base");
				let request = entry.stored.as_mut().expect("diff candidate has a base").diffs.start(entity, candidate, data);
				io.diff_requests.get_mut(entity).unwrap().push(request);
			} else if let Some((_, entity)) = regular {
				if let Some(ticks) = entry.fulfillers.get_mut(&entity) {
					if let Err(pos) = ticks.binary_search(&tick) {
						ticks.insert(pos, tick);
					}
				} else {
					entry.fulfillers.insert(entity, smallvec::smallvec![tick]);
				}
				io.requests.get_mut(entity).unwrap().push(fulfiller::RequestArgs { param_id: arg.param_id, params: arg.params, allowed_tick: arg.allowed_tick });
			} else {
				panic!("No fulfiller of {} can fulfill the request", std::any::type_name::<DT>());
			}
		}
		for (_, mut node) in &mut io.fulfillers {
			node.clear();
		}
		for (_, mut node) in &mut io.appliers {
			node.clear();
		}
	}
}
