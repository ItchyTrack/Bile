use std::ops::{Bound, RangeBounds};

use crate::DirtyState;

pub fn in_cancel_range(dirty_state: DirtyState, latest: DirtyState, oldest: Option<u64>) -> bool {
	cancel_range(latest, oldest).contains(&dirty_state)
}

pub fn cancel_range(latest: DirtyState, oldest: Option<u64>) -> (Bound<DirtyState>, Bound<DirtyState>) {
	(oldest.map_or(Bound::Unbounded, |oldest| Bound::Included(DirtyState::Dirty { tick: oldest })), Bound::Included(latest))
}

// Invokes `on_range` with each unheld sub-range of `[oldest, latest]` skipping `held`
pub fn for_each_unheld_range(
	held: impl IntoIterator<Item = DirtyState>,
	latest: DirtyState,
	oldest: Option<u64>,
	mut on_range: impl FnMut(DirtyState, Option<u64>),
) {
	// UpToDate is the tick after the last tick
	let position = |state: DirtyState| match state { DirtyState::Dirty { tick } => tick as u128, DirtyState::UpToDate => u64::MAX as u128 + 1 };
	let state = |position: u128| if position > u64::MAX as u128 { DirtyState::UpToDate } else { DirtyState::Dirty { tick: position as u64 } };
	let mut iter = held.into_iter().filter(|&held| in_cancel_range(held, latest, oldest)).map(position);
	let mut start = oldest.unwrap_or(0) as u128;
	let end = position(latest) + 1;
	let Some(first) = iter.next() else {
		if start < end {
			on_range(latest, (start > 0).then(|| start.min(u64::MAX as u128) as u64));
		}
		return;
	};
	let Some(second) = iter.next() else {
		if start < first {
			on_range(state(first - 1), (start > 0).then(|| start.min(u64::MAX as u128) as u64));
		}
		start = first + 1;
		if start < end {
			on_range(latest, (start > 0).then(|| start.min(u64::MAX as u128) as u64));
		}
		return;
	};
	let mut held = Vec::new();
	held.push(first);
	held.push(second);
	held.extend(iter);
	held.sort_unstable();
	held.dedup();
	for end in held.into_iter().chain([end]) {
		if start < end {
			on_range(state(end - 1), (start > 0).then(|| start.min(u64::MAX as u128) as u64));
		}
		start = end + 1;
	}
}

// Removes held from [latest, oldest] returning a vector of bounds
pub fn unheld_ranges(held: impl IntoIterator<Item = DirtyState>, latest: DirtyState, oldest: Option<u64>) -> Vec<(DirtyState, Option<u64>)> {
	let mut ranges = Vec::new();
	for_each_unheld_range(held, latest, oldest, |latest, oldest| ranges.push((latest, oldest)));
	ranges
}
