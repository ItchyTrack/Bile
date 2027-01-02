//! Diff appliers bid alongside full-data fulfillers. Only the winner gets a copy of the base data.
use crate::{DataType, DirtyState, ParamId, bile_column, bile_resource_column, DirtiedTick};
use bevy::prelude::*;
use smallvec::SmallVec;

pub struct CostRequestArgs<DT: DataType> {
	pub param_id: ParamId,
	pub params: DT::Params,
	pub allowed_tick: DirtyState,
	pub diffs: SmallVec<[DT::Diff; 1]>,
	pub(crate) last_applied_tick: DirtiedTick,
}
bile_resource_column!(CostRequests<DT>, CostRequestArgs<DT>);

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

pub struct DiffApiPlugin<DT: DataType>(std::marker::PhantomData<fn() -> DT>);

impl<DT: DataType> Default for DiffApiPlugin<DT> {
	fn default() -> Self { Self(std::marker::PhantomData) }
}

impl<DT: DataType> Plugin for DiffApiPlugin<DT> {
	fn build(&self, app: &mut App) {
		app.init_resource::<CostRequests<DT>>();
	}
}

struct InFlight {
	fulfiller: Entity,
	wanted: DirtyState,
	last_applied_tick: DirtiedTick,
	applied_len: usize, // Number of diffs that it applies, from the front of `diffs`. More diffs with the same tick can arrive later
}

pub struct ParamDiffState<DT: DataType> {
	in_flight: SmallVec<[InFlight; 2]>,
	diffs: Vec<(DirtiedTick, DT::Diff)>,            // Unapplied diffs by tick, in arrival order
	breaks: Vec<(usize, DirtiedTick, DirtiedTick)>, // Diff-less dirties as (index in diffs, oldest tick, newest tick)
}

impl<DT: DataType> Default for ParamDiffState<DT> {
	fn default() -> Self { Self { in_flight: SmallVec::new(), diffs: Vec::new(), breaks: Vec::new() } }
}

impl<DT: DataType> ParamDiffState<DT> {
	/// The dirty state of the data after the first `count` diffs are applied.
	fn state_after(&self, count: usize) -> DirtyState {
		let diff = self.diffs.get(count).map(|&(tick, _)| tick);
		let brk = self.breaks.get(self.breaks.partition_point(|&(idx, ..)| idx < count)).map(|&(_, first, _)| first);
		diff.into_iter().chain(brk).min().map_or(DirtyState::UpToDate, DirtyState::Dirty)
	}

	fn drop_diffs(&mut self, count: usize) {
		self.diffs.drain(..count);
		for in_flight in &mut self.in_flight {
			in_flight.applied_len = in_flight.applied_len.saturating_sub(count);
		}
	}

	pub fn record_dirty(&mut self, dirtied_tick: DirtiedTick, diff: Option<&DT::Diff>) {
		if let Some(diff) = diff {
			self.diffs.push((dirtied_tick, diff.clone()));
		} else if let Some((_, first, last)) = self.breaks.last_mut().filter(|(idx, ..)| *idx == self.diffs.len()) {
			(*first, *last) = (dirtied_tick.min(*first), dirtied_tick.max(*last));
		} else {
			self.breaks.push((self.diffs.len(), dirtied_tick, dirtied_tick));
		}
	}

	pub fn rebase(&mut self, dirty_state: DirtyState) {
		let DirtyState::Dirty(tick) = dirty_state else {
			return self.clear();
		};
		self.in_flight.retain(|in_flight| in_flight.wanted > dirty_state);
		let drop_count = self.diffs.partition_point(|&(t, _)| t < tick);
		self.drop_diffs(drop_count);
		self.breaks.retain_mut(|(idx, _, last)| {
			*idx = idx.saturating_sub(drop_count);
			*last >= tick
		});
		if self.state_after(0) > dirty_state {
			self.breaks.insert(0, (0, tick, tick));
		}
	}

	/// Checks if diffs are being applied for a request that is at least as fresh as `allowed_tick`, and the result still will be.
	pub fn is_in_flight(&self, allowed_tick: DirtyState) -> bool {
		self.in_flight.iter().any(|in_flight| in_flight.wanted.min(self.state_after(in_flight.applied_len)) >= allowed_tick)
	}

	pub fn cancel(&mut self, unwaited: impl Fn(&DirtyState) -> bool) {
		self.in_flight.retain(|in_flight| !unwaited(&in_flight.wanted));
	}

	pub fn clear(&mut self) {
		self.in_flight.clear();
		self.diffs.clear();
		self.breaks.clear();
	}

	pub fn accept_pass(&mut self, fulfiller: Entity, last_applied_tick: DirtiedTick, stored_dirty_state: DirtyState) -> Option<DirtyState> {
		let req_pos =
			self.in_flight.iter().position(|in_flight| in_flight.fulfiller == fulfiller && in_flight.last_applied_tick == last_applied_tick)?;
		let drop_count = self.in_flight.swap_remove(req_pos).applied_len;
		if drop_count == 0 {
			return None;
		}
		let dirty_state = self.state_after(drop_count);
		if stored_dirty_state > dirty_state {
			return None;
		}
		self.drop_diffs(drop_count);
		self.breaks.retain_mut(|(idx, ..)| {
			if *idx < drop_count {
				false
			} else {
				*idx -= drop_count;
				true
			}
		});
		Some(dirty_state)
	}

	pub fn candidate(&self, arg: &super::fulfiller_api::CostRequestArgs<DT>) -> Option<CostRequestArgs<DT>> {
		let count = self.breaks.first().map_or(self.diffs.len(), |&(idx, ..)| idx);
		if count == 0 || !self.state_after(count).satisfies(arg.allowed_tick) {
			return None;
		}
		Some(CostRequestArgs {
			param_id: arg.param_id,
			params: arg.params.clone(),
			allowed_tick: arg.allowed_tick,
			diffs: self.diffs[..count].iter().map(|(_, diff)| diff.clone()).collect(),
			last_applied_tick: self.diffs[count - 1].0,
		})
	}

	pub fn start(&mut self, fulfiller: Entity, candidate: CostRequestArgs<DT>, data: DT::Data) -> DiffApplyArgs<DT> {
		let CostRequestArgs { param_id, params, allowed_tick, last_applied_tick, diffs, .. } = candidate;
		self.in_flight.push(InFlight { fulfiller, wanted: allowed_tick, last_applied_tick, applied_len: diffs.len() });
		DiffApplyArgs { param_id, params, data, diffs, last_applied_tick }
	}
}
