use std::collections::HashSet;

use bevy::prelude::*;
use bile_data::{DirtyState, IdAllocator, ParamIdAllocator, cancel_range::CancelRange, simple::api as simple_api, streaming::api as streaming_api};
use bile_scene::{SceneChildrenData, SceneNodeData, SceneNodeId, SceneNodesData, SceneNodesDiff};

use crate::setup::{Request, scene_request};

// ============================ Nodes ============================

/// Counts what it is told about the nodes it requested.
#[derive(Component, Default)]
pub struct Reader {
	ids: ParamIdAllocator<SceneNodeId>,
	pub dirtied: usize,
}

impl Reader {
	pub(super) fn pass_data(&mut self, _: &[simple_api::PassDataArgs<SceneNodeData>]) {}
	pub(super) fn dirty_data(&mut self, dirtied: &[simple_api::RequesterDirtyDataArgs<SceneNodeData>]) { self.dirtied += dirtied.len(); }
	pub(super) fn fail(&mut self, _: &[simple_api::RequesterFailArgs]) {
		unreachable!("Every node has a source");
	}
}

pub fn read(app: &mut App, reader: Entity, id: SceneNodeId, allowed_tick: DirtyState) -> simple_api::RequesterParamId {
	let (id_for_request, _) = app.world_mut().get_mut::<Reader>(reader).unwrap().ids.allocate(&id);
	let param_id = simple_api::RequesterParamId(id_for_request);
	app.world_mut().get_mut::<simple_api::Requests<SceneNodeData>>(reader).unwrap().requests.push(simple_api::StorageRequestArgs {
		param_id,
		params: id,
		allowed_tick,
	});
	bile_data::flush(app.world_mut());
	param_id
}

pub fn cancel_read(app: &mut App, reader: Entity, param_id: simple_api::RequesterParamId) {
	app.world_mut().get_mut::<Reader>(reader).unwrap().ids.remove(param_id.0);
	app.world_mut().get_mut::<simple_api::Cancels<SceneNodeData>>(reader).unwrap().cancels.push(simple_api::RequesterCancelArgs {
		param_id,
		range: CancelRange::ALL,
	});
	bile_data::flush(app.world_mut());
}

// ============================ Lists ============================

#[derive(Component, Default)]
pub struct ListReader {
	ids: IdAllocator<streaming_api::RequesterParamId>,
	stream_ids: IdAllocator<streaming_api::RequesterStreamId>,
	listed: HashSet<SceneNodeId>,
	pub ever_listed: HashSet<SceneNodeId>,
	dirtied: usize,
	stale: bool, // if it has to be requested again
}

impl ListReader {
	pub(super) fn push(&mut self, pushes: &mut Vec<streaming_api::PushArgs<SceneNodesData>>) {
		for push in pushes.drain(..) {
			self.listed.insert(push.data);
			self.ever_listed.insert(push.data);
			self.stale |= push.dirty_state != DirtyState::UpToDate;
		}
	}
	pub(super) fn finish(&mut self, _: &[streaming_api::FinishArgs]) {}
	pub(super) fn dirty_data(&mut self, dirtied: &[streaming_api::RequesterDirtyDataArgs<SceneNodesData>]) {
		self.dirtied += dirtied.len();
		for dirtied in dirtied {
			match dirtied.diff {
				Some(SceneNodesDiff::Added(id)) => {
					self.listed.insert(id);
					self.ever_listed.insert(id);
				}
				Some(SceneNodesDiff::Removed(id)) => {
					self.listed.remove(&id);
				}
				None => self.stale = true,
			}
		}
	}
}

pub fn read_list(app: &mut App, request: Request) -> Entity {
	let mut list_reader = ListReader::default();
	let param_id = list_reader.ids.alloc();
	let stream_id = list_reader.stream_ids.alloc();
	let reader = app.world_mut().spawn(list_reader).id();
	let params = scene_request(request);
	app.world_mut().get_mut::<streaming_api::Requests<SceneNodesData>>(reader).unwrap().requests.push(streaming_api::StorageRequestArgs {
		stream_id,
		param_id,
		params,
		allowed_tick: DirtyState::UpToDate,
	});
	bile_data::flush(app.world_mut());
	reader
}

/// What is listed, how often it was dirtied, and if it has to be requested again.
pub fn list_result(app: &App, reader: Entity) -> (Vec<SceneNodeId>, usize, bool) {
	let ListReader { listed, dirtied, stale, .. } = app.world().get(reader).unwrap();
	let mut listed: Vec<_> = listed.iter().copied().collect();
	listed.sort();
	(listed, *dirtied, *stale)
}

// ============================ Children ============================

#[derive(Component, Default)]
pub struct ChildrenReader {
	ids: IdAllocator<streaming_api::RequesterParamId>,
	stream_ids: IdAllocator<streaming_api::RequesterStreamId>,
	children: HashSet<SceneNodeId>,
	dirtied: usize,
	stale: bool,
}

impl ChildrenReader {
	pub(super) fn push(&mut self, pushes: &mut Vec<streaming_api::PushArgs<SceneChildrenData>>) {
		for push in pushes.drain(..) {
			self.children.insert(push.data);
			self.stale |= push.dirty_state != DirtyState::UpToDate;
		}
	}
	pub(super) fn finish(&mut self, _: &[streaming_api::FinishArgs]) {}
	pub(super) fn dirty_data(&mut self, dirtied: &[streaming_api::RequesterDirtyDataArgs<SceneChildrenData>]) {
		self.dirtied += dirtied.len();
		for dirtied in dirtied {
			match dirtied.diff {
				Some(SceneNodesDiff::Added(id)) => {
					self.children.insert(id);
				}
				Some(SceneNodesDiff::Removed(id)) => {
					self.children.remove(&id);
				}
				None => self.stale = true,
			}
		}
	}
}

pub fn read_children(app: &mut App, id: SceneNodeId, allowed_tick: DirtyState) -> Entity {
	let mut children_reader = ChildrenReader::default();
	let param_id = children_reader.ids.alloc();
	let stream_id = children_reader.stream_ids.alloc();
	let reader = app.world_mut().spawn(children_reader).id();
	app.world_mut().get_mut::<streaming_api::Requests<SceneChildrenData>>(reader).unwrap().requests.push(streaming_api::StorageRequestArgs {
		stream_id,
		param_id,
		params: id,
		allowed_tick,
	});
	bile_data::flush(app.world_mut());
	reader
}

/// The children, how often they were dirtied, and if they have to be requested again.
pub fn children_result(app: &App, reader: Entity) -> (Vec<SceneNodeId>, usize, bool) {
	let ChildrenReader { children, dirtied, stale, .. } = app.world().get(reader).unwrap();
	let mut children: Vec<_> = children.iter().copied().collect();
	children.sort();
	(children, *dirtied, *stale)
}
