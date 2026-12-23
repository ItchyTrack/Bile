use std::sync::atomic::{AtomicU64, Ordering};

use bevy::prelude::*;
use bevy_trait_query::RegisterExt;
use bile_components::{AddComponentData, ComponentData, Want, WantCommands};
use bile_data::{
	BileDataPlugin, BileDataSchedule, BileDataSystemSet, DataType, DirtyState, IdMap, ParamId,
	cancel_range::in_cancel_range,
	dyn_system_params::{DynParam, RegisterDynParam},
	simple::{
		self,
		api as simple_api,
		diff::{self as diff_api, BileRegisterDiff, DiffApplyingNode, DiffApplyArgs},
	},
	streaming::{
		api as streaming_api,
		gather::{self, BileRegisterGather, ProducingNodeAPI},
		storage::BileAddStreamingStorage,
	},
};
use bile_math::NonZeroRegion;
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;

use crate::{DerivedNodeBounds, NodeBounds, RootSceneBvh, update_scene_bvhs};

static NEXT_SCENE_NODE_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Component, Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SceneNodeId(pub u64);

impl SceneNodeId {
	pub fn new() -> Self {
		Self(NEXT_SCENE_NODE_ID.fetch_add(1, Ordering::Relaxed))
	}

	pub const fn from_raw(id: u64) -> Self {
		Self(id)
	}
}

impl Default for SceneNodeId {
	fn default() -> Self {
		Self::new()
	}
}

#[derive(Resource, Default, Debug)]
pub struct SceneNodeIndex {
	by_id: FxHashMap<SceneNodeId, Entity>,
	by_entity: FxHashMap<Entity, SceneNodeId>,
}

impl SceneNodeIndex {
	pub fn entity(&self, id: SceneNodeId) -> Option<Entity> {
		self.by_id.get(&id).copied()
	}

	pub fn id(&self, entity: Entity) -> Option<SceneNodeId> {
		self.by_entity.get(&entity).copied()
	}

	fn insert(&mut self, entity: Entity, id: SceneNodeId) {
		if let Some(previous) = self.by_entity.insert(entity, id)
			&& previous != id
		{
			self.by_id.remove(&previous);
		}
		self.by_id.insert(id, entity);
	}

	fn remove(&mut self, entity: Entity) {
		if let Some(id) = self.by_entity.remove(&entity) {
			if self.by_id.get(&id) == Some(&entity) {
				self.by_id.remove(&id);
			}
		}
	}
}

fn on_add_scene_node_id(
	add: On<Add<SceneNodeId>>,
	ids: Query<&SceneNodeId>,
	mut index: ResMut<SceneNodeIndex>,
) {
	if let Ok(&id) = ids.get(add.entity) {
		index.insert(add.entity, id);
	}
}

fn on_remove_scene_node_id(
	remove: On<Remove<SceneNodeId>>,
	mut index: ResMut<SceneNodeIndex>,
) {
	index.remove(remove.entity);
}

#[derive(Component, Default, Debug)]
#[require(Transform, crate::SceneBvh)]
pub struct SceneNode;

/// A [`SceneNode`] with something in it that is not loaded. It has no children, and its [`NodeBounds`] cover what is not loaded.
#[derive(Component, Default, Debug)]
#[require(SceneNode)]
pub struct UnloadedNode;

/// What comes out of this [`UnloadedNode`] moves together with it. A parent is added for them and the node,
/// otherwise they are added next to the node. Only used at the time the first nodes come out of it.
#[derive(Component, Default, Debug)]
pub struct KeepChildren;

/// Per-source bounds streamed for a leaf [`SceneNodeId`], merged into [`NodeBoundsData`].
pub struct NodeBoundsParts;

impl DataType for NodeBoundsParts {
	type Params = SceneNodeId;
	type Data = NonZeroRegion;
	type Diff = NonZeroRegion;
}

/// Merged [`NodeBounds`] for a leaf [`SceneNode`], managed as a component via `bile-components`.
pub struct NodeBoundsData;

impl DataType for NodeBoundsData {
	type Params = SceneNodeId;
	type Data = Option<NodeBounds>;
	type Diff = NonZeroRegion;
}

impl ComponentData for NodeBoundsData {
	type Component = NodeBounds;
}

#[derive(Component, Default)]
struct EmptyNodeBoundsProducer {
	pending: Vec<(streaming_api::StreamId, ParamId, DirtyState)>,
}

impl ProducingNodeAPI<NodeBoundsParts> for EmptyNodeBoundsProducer {
	fn request(&mut self, requests: &[streaming_api::RequestArgs<NodeBoundsParts>]) {
		for req in requests {
			self.pending.push((req.stream_id, req.param_id, req.allowed_tick));
		}
	}

	fn cancel(&mut self, cancels: &[streaming_api::CancelArgs]) {
		for cancel in cancels {
			self.pending.retain(|&(_, pending_param_id, allowed)| pending_param_id != cancel.param_id || !in_cancel_range(allowed, cancel.latest, cancel.oldest));
		}
	}
}

fn pass_empty_node_bounds_parts(
	producer: Single<(Entity, &mut EmptyNodeBoundsProducer)>,
	mut passer: gather::DataPasser<NodeBoundsParts>,
) {
	let (entity, mut producer) = producer.into_inner();
	let pending = std::mem::take(&mut producer.pending);
	if pending.is_empty() { return; }
	let finishes: SmallVec<[streaming_api::StreamId; 8]> = pending.iter()
		.map(|&(stream_id, _, _)| stream_id)
		.collect();
	passer.finish(entity, &finishes);
}

struct PartGathering {
	stream: streaming_api::StreamId,
	parts_param_id: ParamId,
	merged: Option<NonZeroRegion>,
	stale: bool,
	finished: bool,
	delivered: bool,
}

#[derive(Component)]
struct LeafNodeBoundsMerger {
	self_entity: Entity,
	gathering: FxHashMap<SceneNodeId, PartGathering>,
	data_param_ids: FxHashMap<SceneNodeId, ParamId>,
	data_by_param: IdMap<ParamId, SceneNodeId>,
	parts_by_param: IdMap<ParamId, SceneNodeId>,
	wanted: FxHashMap<SceneNodeId, DirtyState>,
	needs_restart: Vec<SceneNodeId>,
	diff_passes: Vec<diff_api::StorageDiffPassDataArgs<NodeBoundsData>>,
}

impl LeafNodeBoundsMerger {
	fn new(self_entity: Entity) -> Self {
		Self {
			self_entity,
			gathering: FxHashMap::default(),
			data_param_ids: FxHashMap::default(),
			data_by_param: IdMap::default(),
			parts_by_param: IdMap::default(),
			wanted: FxHashMap::default(),
			needs_restart: Vec::new(),
			diff_passes: Vec::new(),
		}
	}
}

struct MergerFulfillerParams;

impl DynParam<simple_api::FulfillerParams<NodeBoundsData>> for MergerFulfillerParams {
	type Param = streaming_api::Requester<'static, 'static, NodeBoundsParts>;
}

struct MergerRequesterParams;

impl DynParam<streaming_api::RequesterParams<NodeBoundsParts>> for MergerRequesterParams {
	type Param = ParamSet<
		'static,
		'static,
		(
			simple::api::DataPasser<'static, 'static, NodeBoundsData>,
			simple::api::DataDirtier<'static, 'static, NodeBoundsData>,
		),
	>;
}

impl simple_api::FulfillerAPI<NodeBoundsData> for LeafNodeBoundsMerger {
	fn cost(&self, _fulfiller_params: &mut simple_api::DynFulfillerParams<NodeBoundsData>, requests: &[simple_api::CostArgs<'_, NodeBoundsData>]) -> SmallVec<[Option<f32>; 4]> {
		smallvec::smallvec![Some(1.0); requests.len()]
	}

	fn request(&mut self, fulfiller_params: &mut simple_api::DynFulfillerParams<NodeBoundsData>, requests: &mut Vec<simple_api::RequestArgs<NodeBoundsData>>) {
		let mut cancelled: SmallVec<[ParamId; 8]> = SmallVec::new();
		let mut to_request: SmallVec<[SceneNodeId; 8]> = SmallVec::new();
		for simple_api::RequestArgs { param_id: data_param_id, params: id, allowed_tick } in requests.drain(..) {
			if let Some(prev) = self.data_param_ids.insert(id, data_param_id) && prev != data_param_id {
				self.data_by_param.remove(prev);
			}
			self.data_by_param.insert(data_param_id, id);
			if let Some(old) = self.gathering.remove(&id) {
				self.parts_by_param.remove(old.parts_param_id);
				cancelled.push(old.parts_param_id);
			}
			self.wanted.insert(id, allowed_tick);
			to_request.push(id);
		}
		if to_request.is_empty() && cancelled.is_empty() { return; }
		let mut requester = fulfiller_params.get::<MergerFulfillerParams>();
		if !cancelled.is_empty() {
			let cancel_args: SmallVec<[streaming_api::CancelArgs; 8]> = cancelled.iter()
				.map(|&param_id| streaming_api::CancelArgs { param_id, latest: DirtyState::UpToDate, oldest: None })
				.collect();
			requester.cancel(self.self_entity, &cancel_args);
		}
		if !to_request.is_empty() {
			let streams = {
				let req_args: SmallVec<[streaming_api::StorageRequestArgs<'_, NodeBoundsParts>; 8]> = to_request.iter()
					.map(|id| streaming_api::StorageRequestArgs { params: id, allowed_tick: DirtyState::UpToDate })
					.collect();
				requester.request(self.self_entity, &req_args)
			};
			for (id, (stream, parts_param_id)) in to_request.into_iter().zip(streams) {
				self.parts_by_param.insert(parts_param_id, id);
				self.gathering.insert(id, PartGathering {
					stream,
					parts_param_id,
					merged: None,
					stale: false,
					finished: false,
					delivered: false,
				});
			}
		}
	}

	fn cancel(&mut self, fulfiller_params: &mut simple_api::DynFulfillerParams<NodeBoundsData>, cancels: &[simple_api::CancelArgs]) {
		let mut cancelled: SmallVec<[ParamId; 8]> = SmallVec::new();
		for &simple_api::CancelArgs { param_id: data_param_id, latest, oldest } in cancels {
			let Some(&id) = self.data_by_param.get(data_param_id) else { continue; };
			if self.wanted.get(&id).is_some_and(|&allowed| in_cancel_range(allowed, latest, oldest)) {
				self.wanted.remove(&id);
			}
			if !self.wanted.contains_key(&id) && in_cancel_range(DirtyState::UpToDate, latest, oldest) {
				if let Some(old) = self.gathering.remove(&id) {
					self.parts_by_param.remove(old.parts_param_id);
					cancelled.push(old.parts_param_id);
				}
				self.needs_restart.retain(|&pending| pending != id);
				self.data_param_ids.remove(&id);
				self.data_by_param.remove(data_param_id);
			}
		}
		if !cancelled.is_empty() {
			let cancel_args: SmallVec<[streaming_api::CancelArgs; 8]> = cancelled.iter()
				.map(|&param_id| streaming_api::CancelArgs { param_id, latest: DirtyState::UpToDate, oldest: None })
				.collect();
			fulfiller_params.get::<MergerFulfillerParams>().cancel(self.self_entity, &cancel_args);
		}
	}
}

impl DiffApplyingNode<NodeBoundsData> for LeafNodeBoundsMerger {
	fn diff_cost(&self, requests: &[diff_api::CostArgs<'_, NodeBoundsData>]) -> SmallVec<[Option<f32>; 4]> {
		smallvec::smallvec![Some(0.5); requests.len()]
	}

	fn apply(&mut self, requests: &mut Vec<DiffApplyArgs<NodeBoundsData>>) {
		for DiffApplyArgs { param_id, mut data, diffs, last_applied_tick, .. } in requests.drain(..) {
			for region in diffs {
				match &mut data {
					Some(bounds) => { bounds.expand(region); }
					None => data = Some(NodeBounds::new(region)),
				}
			}
			self.diff_passes.push(diff_api::StorageDiffPassDataArgs { param_id, last_applied_tick, data });
		}
	}
}

impl streaming_api::RequesterAPI<NodeBoundsParts> for LeafNodeBoundsMerger {
	fn push(
		&mut self,
		_requester_params: &mut streaming_api::DynRequesterParams<NodeBoundsParts>,
		pushes: &mut Vec<streaming_api::PushArgs<NodeBoundsParts>>,
	) {
		for streaming_api::PushArgs { stream_id, param_id: parts_param_id, dirty_state, data: region } in pushes.drain(..) {
			let Some(&id) = self.parts_by_param.get(parts_param_id) else { continue };
			let Some(gathering) = self.gathering.get_mut(&id).filter(|g| g.stream == stream_id && !g.finished) else { continue };
			gathering.stale |= dirty_state != DirtyState::UpToDate;
			gathering.merged = Some(match gathering.merged {
				Some(merged) => NodeBounds::union_region(merged, region),
				None => region,
			});
		}
	}

	fn finish(&mut self, requester_params: &mut streaming_api::DynRequesterParams<NodeBoundsParts>, finishes: &[streaming_api::FinishArgs]) {
		let mut finished_data: SmallVec<[(ParamId, Option<NodeBounds>); 8]> = SmallVec::new();
		for &streaming_api::FinishArgs { stream_id, param_id: parts_param_id } in finishes {
			let Some(&id) = self.parts_by_param.get(parts_param_id) else { continue };
			let Some(gathering) = self.gathering.get_mut(&id).filter(|g| g.stream == stream_id && !g.finished) else { continue };
			gathering.finished = true;
			if gathering.stale {
				self.needs_restart.push(id);
				continue;
			}
			gathering.delivered = true;
			let merged = gathering.merged.map(NodeBounds::new);
			if self.wanted.remove(&id).is_some()
				&& let Some(&data_param_id) = self.data_param_ids.get(&id)
			{
				finished_data.push((data_param_id, merged));
			}
		}
		if !finished_data.is_empty() {
			let mut passes: Vec<simple_api::StoragePassDataArgs<NodeBoundsData>> = finished_data.into_iter()
				.map(|(param_id, data)| simple_api::StoragePassDataArgs {
					param_id,
					dirty_state: DirtyState::UpToDate,
					data,
				})
				.collect();
			requester_params.get::<MergerRequesterParams>().p0().pass_data(self.self_entity, &mut passes);
			passes.clear();
		}
	}

	fn dirty_data(
		&mut self,
		requester_params: &mut streaming_api::DynRequesterParams<NodeBoundsParts>,
		dirtied: &[streaming_api::DirtyDataArgs<'_, NodeBoundsParts>],
	) {
		let mut to_dirty: SmallVec<[simple::api::DirtyDataArgs<'_, NodeBoundsData>; 8]> = SmallVec::new();
		for &streaming_api::DirtyDataArgs { param_id: parts_param_id, last_clean_tick, diff } in dirtied {
			let Some(&id) = self.parts_by_param.get(parts_param_id) else { continue };
			let Some(gathering) = self.gathering.get_mut(&id) else { continue };
			if gathering.delivered {
				if diff.is_none() {
					gathering.stale = true;
				}
				if let Some(&data_param_id) = self.data_param_ids.get(&id) {
					to_dirty.push(simple::api::DirtyDataArgs { param_id: data_param_id, last_clean_tick, diff });
				}
			} else {
				gathering.stale = true;
			}
		}
		if !to_dirty.is_empty() {
			requester_params.get::<MergerRequesterParams>().p1().mark_dirty(&to_dirty);
		}
	}
}

fn restart_stale_leaf_bounds(
	merger: Single<&mut LeafNodeBoundsMerger>,
	mut requester: streaming_api::Requester<NodeBoundsParts>,
) {
	let mut merger = merger.into_inner();
	let needs_restart = std::mem::take(&mut merger.needs_restart);
	if needs_restart.is_empty() { return; }
	let mut cancelled: SmallVec<[ParamId; 8]> = SmallVec::new();
	let mut to_request: SmallVec<[SceneNodeId; 8]> = SmallVec::new();
	for id in needs_restart {
		if !merger.wanted.contains_key(&id) { continue; }
		if let Some(old) = merger.gathering.remove(&id) {
			merger.parts_by_param.remove(old.parts_param_id);
			cancelled.push(old.parts_param_id);
		}
		to_request.push(id);
	}
	if !cancelled.is_empty() {
		let cancel_args: SmallVec<[streaming_api::CancelArgs; 8]> = cancelled.iter()
			.map(|&param_id| streaming_api::CancelArgs { param_id, latest: DirtyState::UpToDate, oldest: None })
			.collect();
		requester.cancel(merger.self_entity, &cancel_args);
	}
	if !to_request.is_empty() {
		let streams = {
			let req_args: SmallVec<[streaming_api::StorageRequestArgs<'_, NodeBoundsParts>; 8]> = to_request.iter()
				.map(|id| streaming_api::StorageRequestArgs { params: id, allowed_tick: DirtyState::UpToDate })
				.collect();
			requester.request(merger.self_entity, &req_args)
		};
		for (id, (stream, parts_param_id)) in to_request.into_iter().zip(streams) {
			merger.parts_by_param.insert(parts_param_id, id);
			merger.gathering.insert(id, PartGathering {
				stream,
				parts_param_id,
				merged: None,
				stale: false,
				finished: false,
				delivered: false,
			});
		}
	}
}

fn update_leaf_bounds_wants(
	mut commands: Commands,
	scene_nodes: Query<(), With<SceneNode>>,
	candidates: Query<(Entity, &SceneNodeId, Option<&Children>, Option<&Want<NodeBoundsData>>, Has<NodeBounds>, Has<DerivedNodeBounds>), With<SceneNode>>,
	mut removed_ids: RemovedComponents<SceneNodeId>,
	with_want: Query<(), With<Want<NodeBoundsData>>>,
) {
	for entity in removed_ids.read() {
		if with_want.contains(entity) {
			commands.entity(entity).unwant::<NodeBoundsData>();
		}
	}
	for (entity, id, children, want, has_bounds, has_derived) in &candidates {
		let has_scene_children = children.is_some_and(|children| children.iter().any(|child| scene_nodes.contains(child)));
		if has_scene_children {
			if want.is_some() {
				commands.entity(entity).unwant::<NodeBoundsData>();
			}
		} else if let Some(want) = want {
			if want.params() != id {
				commands.entity(entity).unwant::<NodeBoundsData>();
			}
		} else if !has_bounds && !has_derived {
			commands.entity(entity).want::<NodeBoundsData>(*id);
		}
	}
}

fn pass_diff_bounds(
	mut merger: Single<&mut LeafNodeBoundsMerger>,
	mut passer: diff_api::DataPasser<NodeBoundsData>,
) {
	if !merger.diff_passes.is_empty() {
		passer.pass_data(&mut merger.diff_passes);
		merger.diff_passes.clear();
	}
}

#[derive(Default)]
pub struct SceneNodePlugin;

impl Plugin for SceneNodePlugin {
	fn build(&self, app: &mut App) {
		if !app.is_plugin_added::<BileDataPlugin>() {
			app.add_plugins(BileDataPlugin);
		}
		app.init_resource::<RootSceneBvh>()
			.init_resource::<SceneNodeIndex>()
			.add_observer(on_add_scene_node_id)
			.add_observer(on_remove_scene_node_id)
			.add_streaming_storage::<NodeBoundsParts>()
			.add_component_data::<NodeBoundsData>()
			.register_producer_gather::<NodeBoundsParts, EmptyNodeBoundsProducer>()
			.register_component_as::<dyn simple_api::FulfillerAPI<NodeBoundsData>, LeafNodeBoundsMerger>()
			.register_component_as::<dyn streaming_api::RequesterAPI<NodeBoundsParts>, LeafNodeBoundsMerger>()
			.register_diff_applier::<NodeBoundsData, LeafNodeBoundsMerger>()
			.register_dyn_param::<simple_api::FulfillerParams<NodeBoundsData>, MergerFulfillerParams>()
			.register_dyn_param::<streaming_api::RequesterParams<NodeBoundsParts>, MergerRequesterParams>()
			.add_systems(
				BileDataSchedule,
				(
					update_leaf_bounds_wants.in_set(BileDataSystemSet::PropagateDirty),
					restart_stale_leaf_bounds.in_set(BileDataSystemSet::Request),
					pass_empty_node_bounds_parts.in_set(BileDataSystemSet::PassData),
					pass_diff_bounds.in_set(BileDataSystemSet::PassData),
					update_scene_bvhs.in_set(BileDataSystemSet::UpdateStateTick),
				),
			);

		app.world_mut().spawn((Name::new("EmptyNodeBoundsProducer"), EmptyNodeBoundsProducer::default()));
		let merger = app.world_mut().spawn(Name::new("LeafNodeBoundsMerger")).id();
		app.world_mut().entity_mut(merger).insert(LeafNodeBoundsMerger::new(merger));
	}
}
