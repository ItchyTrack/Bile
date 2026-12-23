use std::collections::VecDeque;

use bevy::prelude::*;
use bile_data::{
	BileDataSchedule, BileDataSystemSet, DirtyState, ParamId,
	simple::{
		api::{self as simple_api, SimpleFulfillerAPI},
		ownership::{
			api::{DataTransferer, GainOwnershipArgs, SimpleOwnershipFulfillerAPI, TransferArgs},
			storage::BileRegisterOwnershipFulfiller,
		},
	},
	streaming::{
		api as streaming_api,
		gather::{self, BileRegisterGather, ProducingNodeAPI},
	},
};
use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::{NodeListings, SceneLoaderPlugin, SceneNodeData, SceneNodeDiff, SceneNodeEntry, SceneNodeId, SceneNodesData, held::HeldNodes};

/// The source of the nodes that were edited. An edit takes the ownership of the node from the source that had it, which
/// then does not list it anymore. The nodes are only kept in memory.
#[derive(Component, Default)]
#[require(HeldNodes)]
pub struct SceneStore {
	nodes: FxHashMap<SceneNodeId, StoredNode>,
	edits: VecDeque<(SceneNodeId, Edit)>, // in order, they wait for the first one's node
	listings: NodeListings,
	requested: Vec<(ParamId, SceneNodeId)>,
	given: FxHashMap<SceneNodeId, Option<SceneNodeEntry>>, // the new source still has to get the data
}

#[derive(Default)]
struct StoredNode {
	data: Option<Option<SceneNodeEntry>>, // None until the other source has given it
	world_transform: Option<Transform>, // the last known one, None if it is gone
}

enum Edit {
	Change(SceneNodeDiff),
	Delete,
}

/// The nodes have to be in a source, and must not be unloaded.
impl SceneStore {
	pub fn set_transform(&mut self, id: SceneNodeId, transform: Transform) {
		self.edits.push_back((id, Edit::Change(SceneNodeDiff::Transform(transform))));
	}

	/// The `transform` is relative to the new parent, which must not be inside of the node.
	pub fn change_parent(&mut self, id: SceneNodeId, parent: Option<SceneNodeId>, transform: Transform) {
		self.edits.push_back((id, Edit::Change(SceneNodeDiff::Parent(parent))));
		self.set_transform(id, transform);
	}

	/// Also removes the children, except for those that changed parents before.
	pub fn delete(&mut self, id: SceneNodeId) {
		self.edits.push_back((id, Edit::Delete));
	}
}

// ============================ Source ============================

impl ProducingNodeAPI<SceneNodesData> for SceneStore {
	fn request(&mut self, requests: &[streaming_api::RequestArgs<SceneNodesData>]) {
		self.listings.request(requests);
	}

	fn cancel(&mut self, cancels: &[streaming_api::CancelArgs]) {
		self.listings.cancel(cancels);
	}
}

impl SimpleFulfillerAPI<SceneNodeData> for SceneStore {
	fn cost(&self, requests: &[simple_api::CostArgs<'_, SceneNodeData>]) -> SmallVec<[Option<f32>; 4]> {
		requests.iter()
			.map(|request| self.nodes.get(request.params).is_some_and(|node| node.data.is_some()).then_some(1.0))
			.collect()
	}

	fn request(&mut self, requests: &mut Vec<simple_api::RequestArgs<SceneNodeData>>) {
		self.requested.extend(requests.drain(..).map(|request| (request.param_id, request.params)));
	}

	fn cancel(&mut self, _: &[simple_api::CancelArgs]) {} // Every request is answered in the same update
}

impl SimpleOwnershipFulfillerAPI<SceneNodeData> for SceneStore {
	fn lose_ownership(&mut self, params: &[&SceneNodeId]) {
		for &&id in params {
			if let Some(data) = self.nodes.remove(&id).and_then(|node| node.data) { self.given.insert(id, data); }
		}
	}

	fn gain_ownership(&mut self, gains: &mut Vec<GainOwnershipArgs<SceneNodeData>>) {
		for gain in gains.drain(..) {
			self.nodes.entry(gain.params).or_default().data = Some(gain.data.flatten());
		}
	}
}

fn apply_edits(
	mut params: ParamSet<(
		Single<(Entity, &mut SceneStore, &mut HeldNodes)>,
		DataTransferer<SceneNodeData>,
		simple_api::DataDirtier<SceneNodeData>,
	)>,
) {
	let (store_entity, mut store, mut held) = params.p0().into_inner();
	let SceneStore { nodes, edits, .. } = &mut *store;

	let mut transfers = Vec::new();
	edits.retain(|&(id, _)| {
		if nodes.contains_key(&id) || held.world_transform(id).is_none() { return true; }
		let Some(entry) = held.entry(id) else { return false };
		if entry.unloaded {
			warn!("{id:?} can not be edited, it is unloaded");
			return false;
		}
		nodes.insert(id, StoredNode::default());
		transfers.push(TransferArgs { to: store_entity, params: id });
		true
	});

	let mut diffs: Vec<(ParamId, Option<SceneNodeDiff>)> = Vec::new();
	while let Some((id, _)) = edits.front()
		&& let Some(StoredNode { data: Some(data), .. }) = nodes.get_mut(id)
		&& let Some(param_id) = held.param_id(*id)
		&& let Some((_, edit)) = edits.pop_front()
	{
		let Some(entry) = data else { continue };
		match edit {
			Edit::Change(diff) => {
				entry.apply(diff);
				diffs.push((param_id, Some(diff)));
			}
			Edit::Delete => {
				*data = None;
				diffs.push((param_id, None));
			}
		}
	}
	held.wanted = nodes.keys().copied().chain(edits.iter().map(|&(id, _)| id)).collect();

	if !transfers.is_empty() { params.p1().transfer(&mut transfers); }
	if !diffs.is_empty() {
		let mut dirtier = params.p2();
		let last_clean_tick = dirtier.current_tick();
		let dirtied: Vec<_> = diffs.iter().map(|(param_id, diff)| simple_api::DirtyDataArgs { param_id: *param_id, last_clean_tick, diff: diff.as_ref() }).collect();
		dirtier.mark_dirty(&dirtied);
	}
}

fn update_lists(store: Single<(&mut SceneStore, &HeldNodes)>, mut dirtier: gather::DataDirtier<SceneNodesData>) {
	let (mut store, held) = store.into_inner();
	let SceneStore { nodes, listings, .. } = &mut *store;
	for (&id, node) in nodes.iter_mut() {
		if let Some(world_transform) = held.world_transform(id) { node.world_transform = world_transform; }
	}
	listings.update(&mut dirtier, |request| {
		nodes.iter()
			.filter(|&(&id, node)| {
				let entry = node.data.unwrap_or_else(|| held.entry(id));
				node.world_transform.zip(entry).is_some_and(|(world_transform, entry)| request.overlaps(&world_transform, entry.bounds))
			})
			.map(|(&id, _)| id)
			.collect()
	});
}

fn pass_lists(store: Single<(Entity, &mut SceneStore)>, mut passer: gather::DataPasser<SceneNodesData>) {
	let (entity, mut store) = store.into_inner();
	store.listings.answer(entity, &mut passer);
}

fn pass_nodes(store: Single<(Entity, &mut SceneStore)>, mut passer: simple_api::DataPasser<SceneNodeData>) {
	let (entity, mut store) = store.into_inner();
	let mut passes = Vec::new();
	for (param_id, id) in std::mem::take(&mut store.requested) {
		let Some(data) = store.given.remove(&id).or_else(|| store.nodes.get(&id)?.data) else { continue };
		passes.push(simple_api::StoragePassDataArgs { param_id, dirty_state: DirtyState::UpToDate, data });
	}
	if !passes.is_empty() { passer.pass_data(entity, &mut passes); }
}

/// Adds a [`SceneStore`], so that nodes can be edited.
#[derive(Default)]
pub struct SceneStorePlugin;

impl Plugin for SceneStorePlugin {
	fn build(&self, app: &mut App) {
		if !app.is_plugin_added::<SceneLoaderPlugin>() {
			app.add_plugins(SceneLoaderPlugin);
		}
		app.register_producer_gather::<SceneNodesData, SceneStore>()
			.register_ownership_fulfiller::<SceneNodeData, SceneStore>()
			.add_systems(BileDataSchedule, (
				(apply_edits, update_lists).chain().in_set(BileDataSystemSet::PropagateDirty),
				(pass_lists, pass_nodes).in_set(BileDataSystemSet::PassData),
			));
		app.world_mut().spawn((Name::new("SceneStore"), SceneStore::default()));
	}
}
