use smallvec::SmallVec;

use crate::{DirtyState, setup::DirtiedTick};

/// Open interval `(oldest, latest)` of [`DirtyState`] values to cancel.
///
/// - `oldest`: `None` is unbounded below; `Some(tick)` cancels states strictly newer than `tick`.
/// - `latest`: `None` is unbounded above (includes `UpToDate`); `Some(state)` cancels states strictly older than `state`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CancelRange {
	pub oldest: Option<DirtiedTick>,
	pub latest: Option<DirtyState>,
}

impl CancelRange {
	pub const ALL: Self = Self { oldest: None, latest: None };

	pub fn after(oldest: Option<DirtiedTick>) -> Self {
		Self { oldest, latest: None }
	}

	pub fn contains(self, state: DirtyState) -> bool {
		self.oldest.is_none_or(|oldest| state > oldest)
			&& self.latest.is_none_or(|latest| state < latest)
	}

	pub fn is_empty(self) -> bool {
		match (self.oldest, self.latest) {
			(_, Some(DirtyState::Dirty(DirtiedTick(0)))) => true,
			(Some(oldest), Some(DirtyState::Dirty(latest))) => latest.0.saturating_sub(oldest.0) <= 1,
			_ => false,
		}
	}

	pub fn is_all(self) -> bool {
		self.oldest.is_none() && self.latest.is_none()
	}
}

/// Returns the widest [`CancelRange`] containing `target` that avoids `held`,
/// or `None` if `target` itself is still in `held`.
pub fn unheld_range_around(
	held: impl IntoIterator<Item = DirtyState>,
	target: DirtyState,
) -> Option<CancelRange> {
	let mut oldest: Option<DirtiedTick> = None;
	let mut latest: Option<DirtyState> = None;
	for state in held {
		if state == target {
			return None;
		}
		if let DirtyState::Dirty(tick) = state
			&& state < target
		{
			oldest = oldest.max(Some(tick));
		} else if state > target && latest.is_none_or(|l| state < l) {
			latest = Some(state);
		}
	}
	Some(CancelRange { oldest, latest })
}

/// Removes entries in `range` from a sorted, deduplicated `passed_on` list when
/// `should_cancel(state)` returns `true` (except `keep`, which is always retained and acts as a
/// held boundary), and invokes `on_range` with each maximal sub-range of `range` that avoids
/// every kept entry and contains at least one removed entry.
pub fn cancel_sorted<const N: usize>(
	passed_on: &mut SmallVec<[DirtyState; N]>,
	range: CancelRange,
	keep: Option<DirtyState>,
	mut should_cancel: impl FnMut(DirtyState) -> bool,
	mut on_range: impl FnMut(CancelRange),
) {
	let mut cur_oldest = range.oldest;
	let mut has_cancelled = false;
	let mut keep = keep.filter(|&k| range.contains(k));
	passed_on.retain(|&mut tick| {
		if !range.contains(tick) {
			return true;
		}
		if let Some(k) = keep
			&& k < tick
		{
			if has_cancelled {
				on_range(CancelRange { oldest: cur_oldest, latest: Some(k) });
			}
			keep = None;
			if let DirtyState::Dirty(t) = k {
				cur_oldest = Some(t);
			}
			has_cancelled = false;
		}
		let is_keep = keep == Some(tick);
		if is_keep {
			keep = None;
		}
		if !is_keep && should_cancel(tick) {
			has_cancelled = true;
			return false;
		}
		if has_cancelled {
			on_range(CancelRange { oldest: cur_oldest, latest: Some(tick) });
		}
		has_cancelled = false;
		if let DirtyState::Dirty(t) = tick {
			cur_oldest = Some(t);
		}
		true
	});
	if let Some(k) = keep {
		if has_cancelled {
			on_range(CancelRange { oldest: cur_oldest, latest: Some(k) });
		}
	} else if has_cancelled {
		on_range(CancelRange { oldest: cur_oldest, latest: range.latest });
	}
}

/// Invokes `on_range` with each unheld sub-range of `range` skipping `held`.
pub fn for_each_unheld_range(
	held: impl IntoIterator<Item = DirtyState>,
	range: CancelRange,
	mut on_range: impl FnMut(CancelRange),
) {
	if range.is_empty() {
		return;
	}
	let mut sorted: SmallVec<[DirtyState; 4]> = held
		.into_iter()
		.filter(|&state| range.contains(state))
		.collect();
	if sorted.is_empty() {
		on_range(range);
		return;
	}
	if sorted.len() > 1 {
		sorted.sort_unstable();
		sorted.dedup();
	}
	let mut oldest = range.oldest;
	for stop in sorted {
		let sub = CancelRange { oldest, latest: Some(stop) };
		if !sub.is_empty() {
			on_range(sub);
		}
		match stop {
			DirtyState::Dirty(tick) => oldest = Some(tick),
			DirtyState::UpToDate => return,
		}
	}
	let tail = CancelRange { oldest, latest: range.latest };
	if !tail.is_empty() {
		on_range(tail);
	}
}

#[cfg(test)]
mod tests {
	use smallvec::smallvec;

	use super::*;

	const D0: DirtyState = DirtyState::Dirty(DirtiedTick(0));
	const D2: DirtyState = DirtyState::Dirty(DirtiedTick(2));
	const D3: DirtyState = DirtyState::Dirty(DirtiedTick(3));
	const D4: DirtyState = DirtyState::Dirty(DirtiedTick(4));
	const D5: DirtyState = DirtyState::Dirty(DirtiedTick(5));
	const D6: DirtyState = DirtyState::Dirty(DirtiedTick(6));
	const D7: DirtyState = DirtyState::Dirty(DirtiedTick(7));
	const UP_TO_DATE: DirtyState = DirtyState::UpToDate;

	fn between(oldest: Option<u64>, latest: Option<DirtyState>) -> CancelRange {
		CancelRange { oldest: oldest.map(DirtiedTick), latest }
	}

	fn collect_unheld(held: impl IntoIterator<Item = DirtyState>, range: CancelRange) -> Vec<CancelRange> {
		let mut ranges = Vec::new();
		for_each_unheld_range(held, range, |sub| ranges.push(sub));
		ranges
	}

	fn run_cancel_sorted(
		passed_on: &mut SmallVec<[DirtyState; 2]>,
		range: CancelRange,
		keep: Option<DirtyState>,
		cancel: &[DirtyState],
	) -> Vec<CancelRange> {
		let mut ranges = Vec::new();
		cancel_sorted(passed_on, range, keep, |s| cancel.contains(&s), |sub| ranges.push(sub));
		ranges
	}

	#[test]
	fn contains_and_is_empty_handle_boundaries() {
		assert!(!CancelRange::ALL.is_empty());
		assert!(CancelRange::ALL.is_all());
		assert!(CancelRange::ALL.contains(D0));
		assert!(CancelRange::ALL.contains(UP_TO_DATE));

		let after_5 = CancelRange::after(Some(DirtiedTick(5)));
		assert!(!after_5.is_empty());
		assert!(!after_5.contains(D4));
		assert!(!after_5.contains(D5));
		assert!(after_5.contains(D6));
		assert!(after_5.contains(UP_TO_DATE));

		let before_up_to_date = between(Some(5), Some(UP_TO_DATE));
		assert!(!before_up_to_date.is_empty());
		assert!(before_up_to_date.contains(D6));
		assert!(!before_up_to_date.contains(UP_TO_DATE));

		assert!(between(None, Some(D0)).is_empty());
		assert!(between(Some(4), Some(D5)).is_empty());
		assert!(!between(Some(4), Some(D6)).is_empty());
		assert!(between(Some(5), Some(D5)).is_empty());
		assert!(between(Some(6), Some(D5)).is_empty());
	}

	#[test]
	fn unheld_ranges_handles_boundaries() {
		assert_eq!(collect_unheld([], CancelRange::ALL), vec![CancelRange::ALL]);
		assert_eq!(collect_unheld([D0], CancelRange::ALL), vec![between(Some(0), None)]);
		assert_eq!(collect_unheld([D5], CancelRange::ALL), vec![between(None, Some(D5)), between(Some(5), None)]);
		assert_eq!(collect_unheld([D5, D6], CancelRange::ALL), vec![between(None, Some(D5)), between(Some(6), None)]);
		assert_eq!(
			collect_unheld([D5, D7], CancelRange::ALL),
			vec![between(None, Some(D5)), between(Some(5), Some(D7)), between(Some(7), None)],
		);
		assert_eq!(collect_unheld([UP_TO_DATE], CancelRange::ALL), vec![between(None, Some(UP_TO_DATE))]);
		assert_eq!(collect_unheld([], between(Some(5), Some(D6))), vec![]);
		assert_eq!(collect_unheld([], between(Some(5), Some(D5))), vec![]);
		assert_eq!(collect_unheld([D5], between(Some(5), Some(D7))), vec![between(Some(5), Some(D7))]);
		assert_eq!(collect_unheld([], between(None, Some(D0))), vec![]);
	}

	#[test]
	fn unheld_range_around_finds_tightest_gap() {
		assert_eq!(unheld_range_around([], D5), Some(CancelRange::ALL));
		assert_eq!(unheld_range_around([D5], D5), None);
		assert_eq!(unheld_range_around([D0, D7], D5), Some(between(Some(0), Some(D7))));
		assert_eq!(unheld_range_around([D7, D2, UP_TO_DATE, D3], D5), Some(between(Some(3), Some(D7))));
		assert_eq!(unheld_range_around([UP_TO_DATE], D5), Some(between(None, Some(UP_TO_DATE))));
		assert_eq!(unheld_range_around([D5], UP_TO_DATE), Some(between(Some(5), None)));
		assert_eq!(unheld_range_around([D2], D0), Some(between(None, Some(D2))));
	}

	#[test]
	fn cancel_sorted_respects_held_and_keep() {
		// keep between cancelled ticks (not present in passed_on)
		let mut p = smallvec![D2, D6];
		assert_eq!(
			run_cancel_sorted(&mut p, CancelRange::ALL, Some(D4), &[D2, D6]),
			vec![between(None, Some(D4)), between(Some(4), None)],
		);
		assert!(p.is_empty());

		// keep present in passed_on and marked cancellable must still be retained
		let mut p = smallvec![D4, D6];
		assert_eq!(run_cancel_sorted(&mut p, CancelRange::ALL, Some(D4), &[D4, D6]), vec![between(Some(4), None)]);
		assert_eq!(p.as_slice(), &[D4]);

		// keep after all cancelled ticks
		let mut p = smallvec![D2, D3];
		assert_eq!(run_cancel_sorted(&mut p, between(None, Some(D6)), Some(D4), &[D2, D3]), vec![between(None, Some(D4))]);
		assert!(p.is_empty());

		// keep == UpToDate
		let mut p = smallvec![D5];
		assert_eq!(run_cancel_sorted(&mut p, CancelRange::ALL, Some(UP_TO_DATE), &[D5]), vec![between(None, Some(UP_TO_DATE))]);
		assert!(p.is_empty());

		// gap without cancelled ticks is not emitted
		let mut p = smallvec![D2, D6];
		assert_eq!(run_cancel_sorted(&mut p, CancelRange::ALL, None, &[D6]), vec![between(Some(2), None)]);
		assert_eq!(p.as_slice(), &[D2]);

		// no cancelled ticks emits nothing
		let mut p = smallvec![D2, D6];
		assert_eq!(run_cancel_sorted(&mut p, CancelRange::ALL, None, &[]), vec![]);
		assert_eq!(p.as_slice(), &[D2, D6]);

		// keep == D0
		let mut p = smallvec![D0, D2];
		assert_eq!(run_cancel_sorted(&mut p, CancelRange::ALL, Some(D0), &[D0, D2]), vec![between(Some(0), None)]);
		assert_eq!(p.as_slice(), &[D0]);

		// out-of-range ticks are untouched
		let mut p = smallvec![D2, D4, D7];
		let range = between(Some(3), Some(D7));
		assert_eq!(run_cancel_sorted(&mut p, range, None, &[D2, D4, D7]), vec![range]);
		assert_eq!(p.as_slice(), &[D2, D7]);

		// empty range
		let mut p = smallvec![D5];
		assert_eq!(run_cancel_sorted(&mut p, between(Some(5), Some(D6)), None, &[D5]), vec![]);
		assert_eq!(p.as_slice(), &[D5]);

		// held UpToDate after cancelled tick
		let mut p = smallvec![D4, UP_TO_DATE];
		assert_eq!(run_cancel_sorted(&mut p, CancelRange::ALL, None, &[D4]), vec![between(None, Some(UP_TO_DATE))]);
		assert_eq!(p.as_slice(), &[UP_TO_DATE]);
	}
}
