//! Cost requests and their matching bids for the simple API.
use std::cmp::Reverse;

use bevy::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};

use super::{
	api::{CostArgs, FailArgs},
	diff,
};
use crate::{DataType, DirtyState, ParamId};

#[derive(Resource)]
pub struct Costs<DT: DataType> {
	pub requests: Vec<CostArgs<DT>>,
	// Each diff candidate indexes this same request batch. Both drain together in bid order.
	pub diffs: Vec<diff::CostArgs<DT>>,
	// A failed source is excluded only for the work it returned.
	retries: FxHashMap<(ParamId, DirtyState), (Entity, FailArgs)>,
	queued: FxHashSet<(ParamId, DirtyState)>,
}

impl<DT: DataType> Default for Costs<DT> {
	fn default() -> Self { Self { requests: default(), diffs: default(), retries: default(), queued: default() } }
}

/// A request and the positions of its bids in the fulfiller and diff columns.
pub struct Bid<DT: DataType> {
	pub index: usize,
	pub request: CostArgs<DT>,
	pub diff: Option<(usize, diff::CostArgs<DT>)>,
	pub retry: Option<(Entity, FailArgs)>,
}

impl<DT: DataType> Costs<DT> {
	pub fn pending(costs: Res<Self>) -> bool { !costs.requests.is_empty() }
	pub fn has_diffs(costs: Res<Self>) -> bool { !costs.diffs.is_empty() }

	pub fn queue(&mut self, id: ParamId, params: &DT::Params, tick: DirtyState, diffs: Option<&diff::DiffManager<DT>>) {
		if !self.queued.insert((id, tick)) {
			return;
		}
		let arg = CostArgs { param_id: id, params: params.clone(), allowed_tick: tick };
		if let Some(candidate) = diffs.and_then(|diffs| diffs.candidate(self.requests.len(), &arg)) {
			self.diffs.push(candidate);
		}
		self.requests.push(arg);
	}

	pub fn exclude_failed(&mut self, source: Entity, args: FailArgs, tick: DirtyState) { self.retries.insert((args.param_id, tick), (source, args)); }

	/// Newer assignments must be visible when checking retry dependencies.
	/// Ordinary batches stay in place and all bids keep their original indices.
	pub fn drain(&mut self) -> impl Iterator<Item = Bid<DT>> {
		self.queued.clear();
		let has_retries = !self.retries.is_empty();
		let mut diffs = self.diffs.drain(..).enumerate().peekable();
		let retries = &mut self.retries;
		let mut bids = self.requests.drain(..).enumerate().map(move |(index, request)| {
			let diff = diffs.next_if(|(_, candidate)| candidate.index == index);
			let retry = retries.remove(&(request.param_id, request.allowed_tick));
			Bid { index, request, diff, retry }
		});
		let mut ordered = Vec::new();
		if has_retries {
			ordered.extend(bids.by_ref());
			ordered.sort_by_key(|bid| Reverse(bid.request.allowed_tick));
		}
		ordered.into_iter().chain(bids)
	}
}
