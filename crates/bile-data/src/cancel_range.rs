use std::ops::{Bound, RangeBounds};

use crate::{DirtyState, setup::DirtiedTick};

pub fn in_cancel_range(dirty_state: DirtyState, latest: DirtyState, oldest: Option<DirtiedTick>) -> bool {
	cancel_range(latest, oldest).contains(&dirty_state)
}

pub fn cancel_range(latest: DirtyState, oldest: Option<DirtiedTick>) -> (Bound<DirtyState>, Bound<DirtyState>) {
	(oldest.map_or(Bound::Unbounded, |oldest| Bound::Excluded(DirtyState::Dirty(oldest))), Bound::Included(latest))
}

// Invokes `on_range` with each unheld sub-range of `(oldest, latest]` skipping `held`
pub fn for_each_unheld_range(
	held: impl IntoIterator<Item = DirtyState>,
	latest: DirtyState,
	oldest: Option<DirtiedTick>,
	mut on_range: impl FnMut(DirtyState, Option<DirtiedTick>),
) {
	// UpToDate is the tick after the last tick; -1 represents unbounded below.
	let position = |state: DirtyState| match state { DirtyState::Dirty(tick) => tick.0 as i128, DirtyState::UpToDate => u64::MAX as i128 + 1 };
	let state = |position: i128| if position > u64::MAX as i128 { DirtyState::UpToDate } else { DirtyState::Dirty(DirtiedTick(position as u64)) };
	let oldest_bound = |start: i128| (start >= 0).then(|| DirtiedTick(start as u64));
	let mut iter = held.into_iter().filter(|&held| in_cancel_range(held, latest, oldest)).map(position);
	let mut start = oldest.map_or(-1, |oldest| oldest.0 as i128);
	let end = position(latest);
	let Some(first) = iter.next() else {
		if start < end {
			on_range(latest, oldest_bound(start));
		}
		return;
	};
	let Some(second) = iter.next() else {
		if start + 1 < first {
			on_range(state(first - 1), oldest_bound(start));
		}
		start = first;
		if start < end {
			on_range(latest, oldest_bound(start));
		}
		return;
	};
	let mut held = Vec::new();
	held.push(first);
	held.push(second);
	held.extend(iter);
	held.sort_unstable();
	held.dedup();
	for stop in held.into_iter().chain([end + 1]) {
		if start + 1 < stop {
			on_range(state(stop - 1), oldest_bound(start));
		}
		start = stop;
	}
}

// Removes held from `(oldest, latest]` returning a vector of bounds
pub fn unheld_ranges(held: impl IntoIterator<Item = DirtyState>, latest: DirtyState, oldest: Option<DirtiedTick>) -> Vec<(DirtyState, Option<DirtiedTick>)> {
	let mut ranges = Vec::new();
	for_each_unheld_range(held, latest, oldest, |latest, oldest| ranges.push((latest, oldest)));
	ranges
}

#[cfg(test)]
mod tests {
	use super::*;

	const D0: DirtyState = DirtyState::Dirty(DirtiedTick(0));
	const D4: DirtyState = DirtyState::Dirty(DirtiedTick(4));
	const D5: DirtyState = DirtyState::Dirty(DirtiedTick(5));
	const D6: DirtyState = DirtyState::Dirty(DirtiedTick(6));
	const D7: DirtyState = DirtyState::Dirty(DirtiedTick(7));
	const DMAX: DirtyState = DirtyState::Dirty(DirtiedTick(u64::MAX));
	const MAX_MINUS_1: DirtyState = DirtyState::Dirty(DirtiedTick(u64::MAX - 1));
	const UP_TO_DATE: DirtyState = DirtyState::UpToDate;

	#[test]
	fn in_cancel_range_excludes_oldest_tick() {
		assert!(!in_cancel_range(D4, UP_TO_DATE, Some(DirtiedTick(5))));
		assert!(!in_cancel_range(D5, UP_TO_DATE, Some(DirtiedTick(5))));
		assert!(in_cancel_range(D6, UP_TO_DATE, Some(DirtiedTick(5))));
		assert!(in_cancel_range(UP_TO_DATE, UP_TO_DATE, Some(DirtiedTick(5))));
		assert!(!in_cancel_range(D6, D5, Some(DirtiedTick(5))));
		assert!(!in_cancel_range(D5, D5, Some(DirtiedTick(5))));
		assert!(in_cancel_range(D6, D6, Some(DirtiedTick(5))));
		assert!(!in_cancel_range(D0, UP_TO_DATE, Some(DirtiedTick(0))));
		assert!(in_cancel_range(D4, UP_TO_DATE, Some(DirtiedTick(0))));
		assert!(!in_cancel_range(DMAX, UP_TO_DATE, Some(DirtiedTick(u64::MAX))));
		assert!(in_cancel_range(UP_TO_DATE, UP_TO_DATE, Some(DirtiedTick(u64::MAX))));
		assert!(in_cancel_range(D0, UP_TO_DATE, None));
	}

	#[test]
	fn unheld_ranges_handles_boundaries() {
		assert_eq!(unheld_ranges([], UP_TO_DATE, None), vec![(UP_TO_DATE, None)]);
		assert_eq!(unheld_ranges([D0], UP_TO_DATE, None), vec![(UP_TO_DATE, Some(DirtiedTick(0)))]);
		assert_eq!(unheld_ranges([D5], UP_TO_DATE, None), vec![(D4, None), (UP_TO_DATE, Some(DirtiedTick(5)))]);
		assert_eq!(unheld_ranges([D5, D6], UP_TO_DATE, None), vec![(D4, None), (UP_TO_DATE, Some(DirtiedTick(6)))]);
		assert_eq!(unheld_ranges([D5, D7], UP_TO_DATE, None), vec![(D4, None), (D6, Some(DirtiedTick(5))), (UP_TO_DATE, Some(DirtiedTick(7)))]);
		assert_eq!(unheld_ranges([DMAX], UP_TO_DATE, None), vec![(MAX_MINUS_1, None), (UP_TO_DATE, Some(DirtiedTick(u64::MAX)))]);
		assert_eq!(unheld_ranges([UP_TO_DATE], UP_TO_DATE, None), vec![(DMAX, None)]);
		assert_eq!(unheld_ranges([], D5, Some(DirtiedTick(5))), vec![]);
		assert_eq!(unheld_ranges([], D4, Some(DirtiedTick(5))), vec![]);
		assert_eq!(unheld_ranges([D5], D6, Some(DirtiedTick(5))), vec![(D6, Some(DirtiedTick(5)))]);
		assert_eq!(unheld_ranges([], D0, Some(DirtiedTick(0))), vec![]);
		assert_eq!(unheld_ranges([], UP_TO_DATE, Some(DirtiedTick(u64::MAX))), vec![(UP_TO_DATE, Some(DirtiedTick(u64::MAX)))]);
	}
}
