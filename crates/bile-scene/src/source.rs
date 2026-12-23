use std::collections::BTreeSet;

use bevy::prelude::*;
use bile_data::{
	DataType, DirtyState, IdMap, ParamId, StateTick,
	btree_drain,
	cancel_range::in_cancel_range,
	simple::api as simple_api,
	streaming::{
		api::{CancelArgs, DirtyDataArgs, RequestArgs, StoragePushArgs, StreamId},
		gather::{DataDirtier, DataPasser},
	},
};
use bile_math::{NonZeroRegion, aabb_of_transformed_aabb};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::SceneNodeId;

/// Asks which nodes there are in a part of the world.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SceneNodeRequest {
	/// In world space.
	pub region: NonZeroRegion,
	/// No unloaded node in the region has bounds with a longer side than this. With 0 there are none in it. Only when an
	/// edit moves an unloaded node there, it can be listed until its source knows what to split it into.
	pub max_size: u32,
}

impl SceneNodeRequest {
	pub fn overlaps(&self, world_transform: &Transform, bounds: NonZeroRegion) -> bool {
		let (min, max) = bounds.to_aabb();
		let (min, max) = aabb_of_transformed_aabb(world_transform, min, max);
		let (region_min, region_max) = self.region.to_aabb();
		min.cmplt(region_max).all() && max.cmpgt(region_min).all()
	}
}

/// The nodes that overlap the region of a request. Gathered from every source, each lists the nodes that it owns and that
/// have no parent, and everything in them. What is in a node of another source it finds with [`SceneChildrenData`].
///
/// A source has one tree of nodes that it shows to all the requests, so its unloaded nodes have to be small enough for
/// every request they overlap, not only for the one they are listed for. When a new request splits an unloaded node, the
/// other requests get the change as diffs.
///
/// The parents of a node do not have to be listed, and loaded nodes outside of the region can be.
pub struct SceneNodesData;

impl DataType for SceneNodesData {
	type Params = SceneNodeRequest;
	type Data = SceneNodeId;
	type Diff = SceneNodesDiff;
}

/// The nodes directly in a node, or what an unloaded node is split into. Gathered from every source, but only the one
/// that owns the node lists something.
pub struct SceneChildrenData;

impl DataType for SceneChildrenData {
	type Params = SceneNodeId;
	type Data = SceneNodeId;
	type Diff = SceneNodesDiff;
}

/// Data that is a list of nodes.
pub trait SceneNodeList: DataType<Data = SceneNodeId, Diff = SceneNodesDiff> {}

impl<T: DataType<Data = SceneNodeId, Diff = SceneNodesDiff>> SceneNodeList for T {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SceneNodesDiff {
	Added(SceneNodeId),
	Removed(SceneNodeId),
}

/// A single node, owned by one source at a time. `None` if it was deleted.
///
/// Only the source changes it, see [`SceneStore`](crate::store::SceneStore) for how to edit a node.
///
/// The ownership is only of the node itself. What takes it from another source has to ask for the [`SceneChildrenData`]
/// before, and for this data after it, or it does not know what is in the node and who to tell about changes.
pub struct SceneNodeData;

impl DataType for SceneNodeData {
	type Params = SceneNodeId;
	type Data = Option<SceneNodeEntry>;
	type Diff = SceneNodeDiff;
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SceneNodeEntry {
	/// Never an unloaded node.
	pub parent: Option<SceneNodeId>,
	/// Relative to the parent, never scaled.
	pub transform: Transform,
	/// Includes the children, also those that are not loaded. If one can change without an edit, then also where it can be
	/// after that, because nothing follows it while it is not loaded.
	pub bounds: NonZeroRegion,
	/// See [`UnloadedNode`](crate::UnloadedNode).
	pub unloaded: bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum SceneNodeDiff {
	Parent(Option<SceneNodeId>),
	Transform(Transform),
	Bounds(NonZeroRegion),
	Unloaded(bool),
}

impl SceneNodeEntry {
	/// The bounds relative to the parent.
	pub fn bounds_in_parent(&self) -> NonZeroRegion {
		let (min, max) = self.bounds.to_aabb();
		let (min, max) = aabb_of_transformed_aabb(&self.transform, min, max);
		NonZeroRegion::from_aabb_enclosing(min, max)
	}

	pub fn apply(&mut self, diff: SceneNodeDiff) {
		match diff {
			SceneNodeDiff::Parent(parent) => self.parent = parent,
			SceneNodeDiff::Transform(transform) => self.transform = transform,
			SceneNodeDiff::Bounds(bounds) => self.bounds = bounds,
			SceneNodeDiff::Unloaded(unloaded) => self.unloaded = unloaded,
		}
	}
}

/// The data with everything that has happened until now. Unlike [`DirtyState::UpToDate`] this is also passed while the
/// data is changed all the time.
pub(crate) fn as_of_now(tick: &StateTick) -> DirtyState {
	DirtyState::Dirty { tick: tick.current_tick() + 1 }
}

// ============================ Listing ============================

/// The requests for lists of nodes that a source got, and what it lists for them.
pub struct NodeListings<T: SceneNodeList> {
	listings: FxHashMap<ParamId, Listing<T>>,
	changed: bool, // since the last update
}

struct Listing<T: SceneNodeList> {
	params: T::Params,
	allowed_ticks: BTreeSet<DirtyState>, // of the requests that were not canceled
	unanswered: Vec<(StreamId, DirtyState)>,
	listed: Option<FxHashSet<SceneNodeId>>, // None until the first complete update
}

/// What a source lists for a request.
pub struct FoundNodes {
	pub nodes: FxHashSet<SceneNodeId>,
	/// If not, a new request is not answered yet.
	pub complete: bool,
}

impl FromIterator<SceneNodeId> for FoundNodes {
	fn from_iter<I: IntoIterator<Item = SceneNodeId>>(nodes: I) -> Self {
		Self { nodes: nodes.into_iter().collect(), complete: true }
	}
}

impl<T: SceneNodeList> Default for NodeListings<T> {
	fn default() -> Self {
		Self { listings: FxHashMap::default(), changed: false }
	}
}

impl<T: SceneNodeList> NodeListings<T> {
	pub fn request(&mut self, requests: &[RequestArgs<T>]) {
		self.changed = true;
		for RequestArgs { stream_id, param_id, params, allowed_tick } in requests {
			let listing = self.listings.entry(*param_id)
				.or_insert_with(|| Listing { params: params.clone(), allowed_ticks: BTreeSet::new(), unanswered: Vec::new(), listed: None });
			listing.allowed_ticks.insert(*allowed_tick);
			listing.unanswered.push((*stream_id, *allowed_tick));
		}
	}

	pub fn cancel(&mut self, cancels: &[CancelArgs]) {
		self.changed = true;
		for &CancelArgs { param_id, latest, oldest } in cancels {
			let Some(Listing { allowed_ticks, unanswered, .. }) = self.listings.get_mut(&param_id) else { continue };
			allowed_ticks.retain(|&allowed_tick| !in_cancel_range(allowed_tick, latest, oldest));
			unanswered.retain(|&(_, allowed_tick)| !in_cancel_range(allowed_tick, latest, oldest));
			if allowed_ticks.is_empty() { self.listings.remove(&param_id); }
		}
	}

	/// The source has to comply with all of these at once.
	pub fn requests(&self) -> impl Iterator<Item = &T::Params> {
		self.listings.values().map(|listing| &listing.params)
	}

	/// If there are other requests than in the last update.
	pub fn changed(&self) -> bool {
		self.changed
	}

	/// Lists what `find_nodes` finds now, and tells the requests that were answered before what is different. Has to be
	/// in [`PropagateDirty`](bile_data::BileDataSystemSet::PropagateDirty), so that all requests see a change at once.
	pub fn update(&mut self, dirtier: &mut DataDirtier<T>, mut find_nodes: impl FnMut(&T::Params) -> FoundNodes) {
		self.changed = false;
		let mut diffs = Vec::new();
		for (&param_id, Listing { params, listed, .. }) in &mut self.listings {
			let FoundNodes { nodes: found, complete } = find_nodes(params);
			if let Some(listed) = listed {
				diffs.extend(found.difference(listed).map(|&id| (param_id, SceneNodesDiff::Added(id))));
				diffs.extend(listed.difference(&found).map(|&id| (param_id, SceneNodesDiff::Removed(id))));
			} else if !complete {
				continue;
			}
			*listed = Some(found);
		}
		if diffs.is_empty() { return; }
		let last_clean_tick = dirtier.current_tick();
		let dirtied: Vec<_> = diffs.iter().map(|(param_id, diff)| DirtyDataArgs { param_id: *param_id, last_clean_tick, diff: Some(diff) }).collect();
		dirtier.mark_dirty(&dirtied);
	}

	/// Answers the requests that were complete in the last update.
	pub fn answer(&mut self, source: Entity, passer: &mut DataPasser<T>) {
		let mut pushes = Vec::new();
		let mut finishes = Vec::new();
		for Listing { unanswered, listed, .. } in self.listings.values_mut() {
			let Some(listed) = listed else { continue };
			for (stream_id, _) in unanswered.drain(..) {
				pushes.extend(listed.iter().map(|&data| StoragePushArgs { stream_id, dirty_state: DirtyState::UpToDate, data }));
				finishes.push(stream_id);
			}
		}
		if finishes.is_empty() { return; }
		passer.push(source, &mut pushes);
		passer.finish(source, &finishes);
	}
}

// ============================ Reading ============================

/// The requests for the data of nodes that a source got.
#[derive(Default)]
pub struct NodeReaders {
	readers: FxHashMap<SceneNodeId, Reader>,
	by_param: IdMap<ParamId, SceneNodeId>,
}

struct Reader {
	param_id: ParamId,
	waiting: BTreeSet<DirtyState>,
	used: bool, // what was answered can be used until everything is canceled
	given: bool, // to another source, which only waits for the data
}

impl NodeReaders {
	pub fn request(&mut self, requests: &mut Vec<simple_api::RequestArgs<SceneNodeData>>) {
		for simple_api::RequestArgs { param_id, params: id, allowed_tick } in requests.drain(..) {
			let reader = self.readers.entry(id).or_insert_with(|| Reader { param_id, waiting: BTreeSet::new(), used: false, given: false });
			if reader.param_id != param_id {
				self.by_param.remove(reader.param_id);
				reader.param_id = param_id;
			}
			reader.waiting.insert(allowed_tick);
			reader.given = false;
			self.by_param.insert(param_id, id);
		}
	}

	pub fn cancel(&mut self, cancels: &[simple_api::CancelArgs]) {
		for &simple_api::CancelArgs { param_id, latest, oldest } in cancels {
			let Some(&id) = self.by_param.get(param_id) else { continue };
			let Some(Reader { waiting, used, .. }) = self.readers.get_mut(&id) else { continue };
			waiting.retain(|&allowed_tick| !in_cancel_range(allowed_tick, latest, oldest));
			if latest == DirtyState::UpToDate && oldest.is_none() { *used = false; }
			if waiting.is_empty() && !*used { self.remove(id); }
		}
	}

	/// Records that an active reader already holds this node after an ownership transfer.
	pub fn gain(&mut self, id: SceneNodeId, param_id: ParamId) {
		let reader = self.readers.entry(id).or_insert_with(|| Reader { param_id, waiting: BTreeSet::new(), used: true, given: false });
		if reader.param_id != param_id {
			self.by_param.remove(reader.param_id);
			reader.param_id = param_id;
		}
		reader.used = true;
		reader.given = false;
		self.by_param.insert(param_id, id);
	}

	/// Has to be called when the source loses the nodes. They are only read until the new source has the data.
	pub fn give(&mut self, ids: &[&SceneNodeId]) {
		for id in ids {
			let Some(reader) = self.readers.get_mut(id) else { continue };
			reader.waiting.retain(|&allowed_tick| allowed_tick == DirtyState::UpToDate);
			reader.given = true;
		}
	}

	/// If something uses or waits for the data that this source has.
	pub fn contains(&self, id: SceneNodeId) -> bool {
		self.readers.get(&id).is_some_and(|reader| !reader.given)
	}

	pub fn iter(&self) -> impl Iterator<Item = (SceneNodeId, ParamId)> {
		self.readers.iter().map(|(&id, reader)| (id, reader.param_id))
	}

	/// The nodes that something waits for, with the freshest state it needs.
	pub fn waiting(&self) -> impl Iterator<Item = (SceneNodeId, DirtyState)> {
		self.readers.iter().filter_map(|(&id, reader)| Some((id, *reader.waiting.last()?)))
	}

	/// Answers the requests that the data is fresh enough for.
	pub fn answer(
		&mut self,
		source: Entity,
		passer: &mut simple_api::DataPasser<SceneNodeData>,
		mut data: impl FnMut(SceneNodeId) -> Option<(Option<SceneNodeEntry>, DirtyState)>,
	) {
		let mut passes = Vec::new();
		let mut done = Vec::new();
		for (&id, Reader { param_id, waiting, used, given }) in &mut self.readers {
			if waiting.is_empty() { continue; }
			let Some((data, dirty_state)) = data(id) else { continue };
			if btree_drain::set_drain_range(waiting, ..=dirty_state).last().is_none() { continue; }
			*used = true;
			passes.push(simple_api::StoragePassDataArgs { param_id: *param_id, dirty_state, data });
			if *given { done.push(id); }
		}
		for id in done { self.remove(id); }
		if !passes.is_empty() { passer.pass_data(source, &mut passes); }
	}

	fn remove(&mut self, id: SceneNodeId) {
		if let Some(reader) = self.readers.remove(&id) { self.by_param.remove(reader.param_id); }
	}
}
