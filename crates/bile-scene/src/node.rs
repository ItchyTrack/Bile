use std::sync::atomic::{AtomicU64, Ordering};

use bevy::prelude::*;
use bevy_trait_query::RegisterExt;
use bile_components::{AddComponentData, ComponentData, Want, WantCommands};
use bile_data::{
	BileDataPlugin, BileDataSchedule, BileDataSystemSet, DataType, DirtyState, Request,
	cancel_range::in_cancel_range,
	dyn_system_params::{DynParam, RegisterDynParam},
	simple::{
		self,
		api::{CancelArgs as SimpleCancelArgs, DynFulfillerParams, FulfillerAPI, FulfillerParams, StoragePassDataArgs},
		diff::{BileRegisterDiff, DiffApplyingNode, DiffApplyArgs, DiffCostArgs},
	},
	streaming::{
		api::{CancelArgs as StreamingCancelArgs, DirtyDataArgs as StreamingDirtyDataArgs, DynRequesterParams, FinishArgs, PushArgs, Requester, RequesterAPI, RequesterParams, StreamId, StreamRequestArgs},
		gather::{self, BileRegisterGather, GatherFinishArgs, ProducingNodeAPI},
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
	pending: Vec<(StreamId, SceneNodeId, DirtyState)>,
}

impl ProducingNodeAPI<NodeBoundsParts> for EmptyNodeBoundsProducer {
	fn request(&mut self, requests: &[StreamRequestArgs<NodeBoundsParts>]) {
		for req in requests {
			self.pending.push((req.stream_id, req.request.params, req.request.allowed_tick));
		}
	}

	fn cancel(&mut self, cancels: &[StreamingCancelArgs<'_, NodeBoundsParts>]) {
		for cancel in cancels {
			self.pending.retain(|&(_, pending_id, allowed)| pending_id != *cancel.params || !in_cancel_range(allowed, cancel.latest, cancel.oldest));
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
	let finishes: SmallVec<[GatherFinishArgs<NodeBoundsParts>; 8]> = pending.iter()
		.map(|(stream_id, id, _)| GatherFinishArgs { source_entity: entity, stream_id: *stream_id, params: id })
		.collect();
	passer.finish(&finishes);
}

struct PartGathering {
	stream: StreamId,
	merged: Option<NonZeroRegion>,
	stale: bool,
	finished: bool,
	delivered: bool,
}

#[derive(Component)]
struct LeafNodeBoundsMerger {
	self_entity: Entity,
	gathering: FxHashMap<SceneNodeId, PartGathering>,
	wanted: FxHashMap<SceneNodeId, DirtyState>,
	needs_restart: Vec<SceneNodeId>,
}

impl LeafNodeBoundsMerger {
	fn new(self_entity: Entity) -> Self {
		Self {
			self_entity,
			gathering: FxHashMap::default(),
			wanted: FxHashMap::default(),
			needs_restart: Vec::new(),
		}
	}
}

struct MergerFulfillerParams;

impl DynParam<FulfillerParams<NodeBoundsData>> for MergerFulfillerParams {
	type Param = Requester<'static, 'static, NodeBoundsParts>;
}

struct MergerRequesterParams;

impl DynParam<RequesterParams<NodeBoundsParts>> for MergerRequesterParams {
	type Param = ParamSet<
		'static,
		'static,
		(
			simple::api::DataPasser<'static, 'static, NodeBoundsData>,
			simple::api::DataDirtier<'static, 'static, NodeBoundsData>,
		),
	>;
}

impl FulfillerAPI<NodeBoundsData> for LeafNodeBoundsMerger {
	fn cost(&self, _fulfiller_params: &mut DynFulfillerParams<NodeBoundsData>, requests: &[Request<NodeBoundsData>]) -> SmallVec<[Option<f32>; 4]> {
		smallvec::smallvec![Some(1.0); requests.len()]
	}

	fn request(&mut self, fulfiller_params: &mut DynFulfillerParams<NodeBoundsData>, requests: &mut [Option<Request<NodeBoundsData>>]) {
		let mut cancelled: SmallVec<[SceneNodeId; 8]> = SmallVec::new();
		let mut to_request: SmallVec<[Request<NodeBoundsParts>; 8]> = SmallVec::new();
		for request in requests {
			let Some(request) = request.take() else { continue };
			let id = request.params;
			if self.gathering.remove(&id).is_some() {
				cancelled.push(id);
			}
			self.wanted.insert(id, request.allowed_tick);
			to_request.push(Request::new(id, DirtyState::UpToDate));
		}
		if to_request.is_empty() && cancelled.is_empty() { return; }
		let mut requester = fulfiller_params.get::<MergerFulfillerParams>();
		if !cancelled.is_empty() {
			let cancel_args: SmallVec<[StreamingCancelArgs<'_, NodeBoundsParts>; 8]> = cancelled.iter()
				.map(|id| StreamingCancelArgs { params: id, latest: DirtyState::UpToDate, oldest: None })
				.collect();
			requester.cancel(self.self_entity, &cancel_args);
		}
		if !to_request.is_empty() {
			let streams = requester.request(self.self_entity, &to_request);
			for (req, stream) in to_request.into_iter().zip(streams) {
				self.gathering.insert(req.params, PartGathering {
					stream,
					merged: None,
					stale: false,
					finished: false,
					delivered: false,
				});
			}
		}
	}

	fn cancel(&mut self, fulfiller_params: &mut DynFulfillerParams<NodeBoundsData>, cancels: &[SimpleCancelArgs<'_, NodeBoundsData>]) {
		let mut cancelled: SmallVec<[SceneNodeId; 8]> = SmallVec::new();
		for &SimpleCancelArgs { params: id, latest, oldest } in cancels {
			if self.wanted.get(id).is_some_and(|&allowed| in_cancel_range(allowed, latest, oldest)) {
				self.wanted.remove(id);
			}
			if !self.wanted.contains_key(id) && in_cancel_range(DirtyState::UpToDate, latest, oldest) {
				if self.gathering.remove(id).is_some() {
					cancelled.push(*id);
				}
				self.needs_restart.retain(|pending| pending != id);
			}
		}
		if !cancelled.is_empty() {
			let cancel_args: SmallVec<[StreamingCancelArgs<'_, NodeBoundsParts>; 8]> = cancelled.iter()
				.map(|id| StreamingCancelArgs { params: id, latest: DirtyState::UpToDate, oldest: None })
				.collect();
			fulfiller_params.get::<MergerFulfillerParams>().cancel(self.self_entity, &cancel_args);
		}
	}
}

impl DiffApplyingNode<NodeBoundsData> for LeafNodeBoundsMerger {
	fn diff_cost(&self, requests: &[DiffCostArgs<'_, NodeBoundsData>]) -> SmallVec<[Option<f32>; 4]> {
		smallvec::smallvec![Some(0.5); requests.len()]
	}

	fn apply(&mut self, requests: &mut [Option<DiffApplyArgs<'_, NodeBoundsData>>]) -> SmallVec<[bool; 4]> {
		let mut out = SmallVec::with_capacity(requests.len());
		for req in requests {
			let Some(DiffApplyArgs { data, diffs, .. }) = req.take() else {
				out.push(false);
				continue;
			};
			for region in diffs {
				match data {
					Some(bounds) => { bounds.expand(region); }
					None => *data = Some(NodeBounds::new(region)),
				}
			}
			out.push(true);
		}
		out
	}
}

impl RequesterAPI<NodeBoundsParts> for LeafNodeBoundsMerger {
	fn push(
		&mut self,
		_requester_params: &mut DynRequesterParams<NodeBoundsParts>,
		pushes: &mut [Option<PushArgs<'_, NodeBoundsParts>>],
	) {
		for push in pushes {
			let Some(PushArgs { stream_id, params: id, dirty_state, data: region }) = push.take() else { continue };
			let Some(gathering) = self.gathering.get_mut(id).filter(|g| g.stream == stream_id && !g.finished) else { continue };
			gathering.stale |= dirty_state != DirtyState::UpToDate;
			gathering.merged = Some(match gathering.merged {
				Some(merged) => NodeBounds::union_region(merged, region),
				None => region,
			});
		}
	}

	fn finish(&mut self, requester_params: &mut DynRequesterParams<NodeBoundsParts>, finishes: &[FinishArgs<'_, NodeBoundsParts>]) {
		let mut finished_ids: SmallVec<[SceneNodeId; 8]> = SmallVec::new();
		let mut finished_data: SmallVec<[Option<Option<NodeBounds>>; 8]> = SmallVec::new();
		for &FinishArgs { stream_id, params: id } in finishes {
			let Some(gathering) = self.gathering.get_mut(id).filter(|g| g.stream == stream_id && !g.finished) else { continue };
			gathering.finished = true;
			if gathering.stale {
				self.needs_restart.push(*id);
				continue;
			}
			gathering.delivered = true;
			let merged = gathering.merged.map(NodeBounds::new);
			if self.wanted.remove(id).is_some() {
				finished_ids.push(*id);
				finished_data.push(Some(merged));
			}
		}
		if !finished_ids.is_empty() {
			let mut passes: SmallVec<[Option<StoragePassDataArgs<'_, NodeBoundsData>>; 8]> = finished_ids.iter()
				.zip(finished_data.iter_mut())
				.map(|(id, data)| Some(StoragePassDataArgs {
					fulfiller: self.self_entity,
					params: id,
					dirty_state: DirtyState::UpToDate,
					data: data.take().expect("Matched finish data"),
				}))
				.collect();
			requester_params.get::<MergerRequesterParams>().p0().pass_data(&mut passes);
		}
	}

	fn dirty_data(
		&mut self,
		requester_params: &mut DynRequesterParams<NodeBoundsParts>,
		dirtied: &[StreamingDirtyDataArgs<'_, NodeBoundsParts>],
	) {
		let mut to_dirty: SmallVec<[simple::api::DirtyDataArgs<'_, NodeBoundsData>; 8]> = SmallVec::new();
		for &StreamingDirtyDataArgs { params: id, last_clean_tick, diff } in dirtied {
			let Some(gathering) = self.gathering.get_mut(id) else { continue };
			if gathering.delivered {
				if diff.is_none() {
					gathering.stale = true;
				}
				to_dirty.push(simple::api::DirtyDataArgs { params: id, last_clean_tick, diff });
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
	mut requester: Requester<NodeBoundsParts>,
) {
	let mut merger = merger.into_inner();
	let needs_restart = std::mem::take(&mut merger.needs_restart);
	if needs_restart.is_empty() { return; }
	let mut cancelled: SmallVec<[SceneNodeId; 8]> = SmallVec::new();
	let mut to_request: SmallVec<[Request<NodeBoundsParts>; 8]> = SmallVec::new();
	for id in needs_restart {
		if !merger.wanted.contains_key(&id) { continue; }
		if merger.gathering.remove(&id).is_some() {
			cancelled.push(id);
		}
		to_request.push(Request::new(id, DirtyState::UpToDate));
	}
	if !cancelled.is_empty() {
		let cancel_args: SmallVec<[StreamingCancelArgs<'_, NodeBoundsParts>; 8]> = cancelled.iter()
			.map(|id| StreamingCancelArgs { params: id, latest: DirtyState::UpToDate, oldest: None })
			.collect();
		requester.cancel(merger.self_entity, &cancel_args);
	}
	if !to_request.is_empty() {
		let streams = requester.request(merger.self_entity, &to_request);
		for (req, stream) in to_request.into_iter().zip(streams) {
			merger.gathering.insert(req.params, PartGathering {
				stream,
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
			.register_component_as::<dyn FulfillerAPI<NodeBoundsData>, LeafNodeBoundsMerger>()
			.register_component_as::<dyn RequesterAPI<NodeBoundsParts>, LeafNodeBoundsMerger>()
			.register_diff_applier::<NodeBoundsData, LeafNodeBoundsMerger>()
			.register_dyn_param::<FulfillerParams<NodeBoundsData>, MergerFulfillerParams>()
			.register_dyn_param::<RequesterParams<NodeBoundsParts>, MergerRequesterParams>()
			.add_systems(
				BileDataSchedule,
				(
					update_leaf_bounds_wants.in_set(BileDataSystemSet::PropagateDirty),
					restart_stale_leaf_bounds.in_set(BileDataSystemSet::Request),
					pass_empty_node_bounds_parts.in_set(BileDataSystemSet::PassData),
					update_scene_bvhs.in_set(BileDataSystemSet::UpdateStateTick),
				),
			);

		app.world_mut().spawn((Name::new("EmptyNodeBoundsProducer"), EmptyNodeBoundsProducer::default()));
		let merger = app.world_mut().spawn(Name::new("LeafNodeBoundsMerger")).id();
		app.world_mut().entity_mut(merger).insert(LeafNodeBoundsMerger::new(merger));
	}
}
