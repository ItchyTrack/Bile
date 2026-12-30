//! Diff appliers bid alongside full-data fulfillers. Only the winner gets a copy of the base data.
use crate::{BileNotifier, DataType, DirtyState, ParamId, PreBileTickSchedule, bile_column, bile_resource_column, id::IdMap, setup::DirtiedTick};
use bevy::prelude::*;
use smallvec::SmallVec;

pub struct CostArgs<DT: DataType> {
	pub param_id: ParamId,
	pub params: DT::Params,
	pub allowed_tick: DirtyState,
	pub diffs: SmallVec<[DT::Diff; 1]>,
	pub(crate) last_applied_tick: DirtiedTick,
}
bile_resource_column!(CostRequests<DT>, CostArgs<DT>);

bile_column!(Costs<DT>, Option<f32>);

pub struct DiffApplyArgs<DT: DataType> {
	pub param_id: ParamId,
	pub params: DT::Params,
	pub data: DT::Data,
	pub diffs: SmallVec<[DT::Diff; 1]>,
	pub last_applied_tick: DirtiedTick,
}
bile_column!(Requests<DT>, DiffApplyArgs<DT>);

pub struct StorageDiffPassDataArgs<DT: DataType> {
	pub param_id: ParamId,
	pub last_applied_tick: DirtiedTick,
	pub data: DT::Data,
}
bile_column!(Passes<DT>, StorageDiffPassDataArgs<DT>);

pub fn notify_passes<DT: DataType>(items: Query<&Passes<DT>>, mut work: BileNotifier) {
	if items.iter().any(|i| !i.is_empty()) { work.notify(); }
}

pub struct DiffApiPlugin<DT: DataType>(std::marker::PhantomData<fn() -> DT>);

impl<DT: DataType> Default for DiffApiPlugin<DT> {
	fn default() -> Self { Self(std::marker::PhantomData) }
}

impl<DT: DataType> Plugin for DiffApiPlugin<DT> {
	fn build(&self, app: &mut App) {
		app.init_resource::<CostRequests<DT>>()
			.add_systems(PreBileTickSchedule, notify_passes::<DT>);
	}
}

struct InFlight {
	fulfiller: Entity,
	wanted: DirtyState,
	last_applied_tick: DirtiedTick,
	applied_len: usize, // Number of diffs that it applies, from the front of `diffs`. More diffs with the same tick can arrive later
}

struct DiffEntry<DT: DataType> {
	in_flight: SmallVec<[InFlight; 2]>,
	diffs: Vec<(DirtiedTick, DT::Diff)>,            // Unapplied diffs by tick, in arrival order
	breaks: Vec<(usize, DirtiedTick, DirtiedTick)>, // Diff-less dirties as (index in diffs, oldest tick, newest tick)
}

impl<DT: DataType> DiffEntry<DT> {
	/// The dirty state of the data after the first `count` diffs are applied.
	fn state_after(&self, count: usize) -> DirtyState {
		let breaks = self.breaks.iter().filter(|&&(idx, ..)| idx >= count).map(|&(_, first, _)| first);
		let first = self.diffs[count..].iter().map(|&(tick, _)| tick).chain(breaks).min();
		first.map_or(DirtyState::UpToDate, DirtyState::Dirty)
	}

	fn drop_diffs(&mut self, count: usize) {
		self.diffs.drain(..count);
		for in_flight in &mut self.in_flight {
			in_flight.applied_len = in_flight.applied_len.saturating_sub(count);
		}
	}
}

impl<DT: DataType> Default for DiffEntry<DT> {
	fn default() -> Self { Self { in_flight: SmallVec::new(), diffs: Vec::new(), breaks: Vec::new() } }
}

pub struct DiffManager<DT: DataType> {
	entries: IdMap<ParamId, DiffEntry<DT>>,
}

impl<DT: DataType> Default for DiffManager<DT> {
	fn default() -> Self { Self { entries: IdMap::default() } }
}

impl<DT: DataType> DiffManager<DT> {
	pub fn record_dirty(&mut self, param_id: ParamId, dirtied_tick: DirtiedTick, diff: Option<&DT::Diff>) {
		let entry = self.entries.get_or_default(param_id);
		if let Some(diff) = diff {
			entry.diffs.push((dirtied_tick, diff.clone()));
		} else if let Some((_, first, last)) = entry.breaks.last_mut().filter(|(idx, ..)| *idx == entry.diffs.len()) {
			(*first, *last) = (dirtied_tick.min(*first), dirtied_tick.max(*last));
		} else {
			entry.breaks.push((entry.diffs.len(), dirtied_tick, dirtied_tick));
		}
	}

	pub fn rebase(&mut self, param_id: ParamId, dirty_state: DirtyState) {
		let DirtyState::Dirty(tick) = dirty_state else {
			return self.clear_param(param_id);
		};
		let entry = self.entries.get_or_default(param_id);
		entry.in_flight.retain(|in_flight| in_flight.wanted > dirty_state);
		let drop_count = entry.diffs.partition_point(|&(t, _)| t < tick);
		entry.drop_diffs(drop_count);
		entry.breaks.retain_mut(|(idx, _, last)| {
			*idx = idx.saturating_sub(drop_count);
			*last >= tick
		});
		if entry.state_after(0) > dirty_state {
			entry.breaks.insert(0, (0, tick, tick));
		}
	}

	/// Checks if diffs are being applied for a request that is at least as fresh as `allowed_tick`, and the result still will be.
	pub fn is_in_flight(&self, param_id: ParamId, allowed_tick: DirtyState) -> bool {
		self.entries.get(param_id).is_some_and(|entry| {
			entry.in_flight.iter().any(|in_flight| in_flight.wanted.min(entry.state_after(in_flight.applied_len)) >= allowed_tick)
		})
	}

	pub fn cancel(&mut self, param_id: ParamId, unwaited: impl Fn(&DirtyState) -> bool) {
		let Some(entry) = self.entries.get_mut(param_id) else {
			return;
		};
		entry.in_flight.retain(|in_flight| !unwaited(&in_flight.wanted));
	}

	pub fn clear_param(&mut self, param_id: ParamId) { self.entries.remove(param_id); }

	pub fn accept_pass(
		&mut self, fulfiller: Entity, param_id: ParamId, last_applied_tick: DirtiedTick, stored_dirty_state: DirtyState,
	) -> Option<DirtyState> {
		let entry = self.entries.get_mut(param_id)?;
		let req_pos =
			entry.in_flight.iter().position(|in_flight| in_flight.fulfiller == fulfiller && in_flight.last_applied_tick == last_applied_tick)?;
		let drop_count = entry.in_flight.remove(req_pos).applied_len;
		if drop_count == 0 {
			return None;
		}
		let dirty_state = entry.state_after(drop_count);
		if stored_dirty_state > dirty_state {
			return None;
		}
		entry.drop_diffs(drop_count);
		entry.breaks.retain_mut(|(idx, ..)| {
			if *idx < drop_count {
				false
			} else {
				*idx -= drop_count;
				true
			}
		});
		Some(dirty_state)
	}

	pub fn candidate(&self, arg: &super::fulfiller_api::CostArgs<DT>) -> Option<CostArgs<DT>> {
		let entry = self.entries.get(arg.param_id)?;
		let count = entry.breaks.first().map_or(entry.diffs.len(), |&(idx, ..)| idx);
		if count == 0 || !entry.state_after(count).satisfies(arg.allowed_tick) {
			return None;
		}
		Some(CostArgs {
			param_id: arg.param_id,
			params: arg.params.clone(),
			allowed_tick: arg.allowed_tick,
			diffs: entry.diffs[..count].iter().map(|(_, diff)| diff.clone()).collect(),
			last_applied_tick: entry.diffs[count - 1].0,
		})
	}

	pub fn start(&mut self, fulfiller: Entity, candidate: CostArgs<DT>, data: DT::Data) -> DiffApplyArgs<DT> {
		let CostArgs { param_id, params, allowed_tick, last_applied_tick, diffs, .. } = candidate;
		self.entries[param_id].in_flight.push(InFlight { fulfiller, wanted: allowed_tick, last_applied_tick, applied_len: diffs.len() });
		DiffApplyArgs { param_id, params, data, diffs, last_applied_tick }
	}
}
