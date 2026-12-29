use std::collections::HashSet;

use bevy::prelude::*;
use bile_data::{DirtyState, ParamId, cancel_range::CancelRange, simple::api as simple_api, streaming::api as streaming_api};
use bile_scene::{SceneChildrenData, SceneNodeData, SceneNodeId, SceneNodesData, SceneNodesDiff};

use crate::setup::{Request, scene_request};

// ============================ Nodes ============================

/// Counts what it is told about the nodes it requested.
#[derive(Component, Default)]
pub struct Reader {
	pub dirtied: usize,
}

impl Reader {
	pub(super) fn pass_data(&mut self, _: &[simple_api::PassDataArgs<SceneNodeData>]) {}
	pub(super) fn dirty_data(&mut self, dirtied: &[simple_api::DirtyDataArgs<SceneNodeData>]) { self.dirtied += dirtied.len(); }
	pub(super) fn fail(&mut self, _: &[simple_api::FailArgs]) {
		unreachable!("Every node has a source");
	}
}

pub fn read(app: &mut App, reader: Entity, id: SceneNodeId, allowed_tick: DirtyState) -> ParamId {
	let id = app.world_mut().get_mut::<simple_api::Requests<SceneNodeData>>(reader).unwrap().request(simple_api::StorageRequestArgs { params: &id, allowed_tick });
	bile_data::flush(app.world_mut());
	id
}

pub fn cancel_read(app: &mut App, reader: Entity, param_id: ParamId) {
	let (mut requests, mut output) = app.world_mut().query::<(&mut simple_api::Requests<SceneNodeData>, &mut simple_api::Cancels<SceneNodeData>)>().get_mut(app.world_mut(), reader).unwrap();
	requests.cancel(&mut output, &[simple_api::CancelArgs { param_id, range: CancelRange::ALL }]);
	bile_data::flush(app.world_mut());
}

// ============================ Lists ============================

#[derive(Component, Default)]
pub struct ListReader {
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
	pub(super) fn dirty_data(&mut self, dirtied: &[streaming_api::DirtyDataArgs<SceneNodesData>]) {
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
	let reader = app.world_mut().spawn(ListReader::default()).id();
	let params = scene_request(request);
	app.world_mut().get_mut::<streaming_api::Requests<SceneNodesData>>(reader).unwrap().request(&streaming_api::StorageRequestArgs { params: &params, allowed_tick: DirtyState::UpToDate });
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
	pub(super) fn dirty_data(&mut self, dirtied: &[streaming_api::DirtyDataArgs<SceneChildrenData>]) {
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
	let reader = app.world_mut().spawn(ChildrenReader::default()).id();
	app.world_mut().get_mut::<streaming_api::Requests<SceneChildrenData>>(reader).unwrap().request(&streaming_api::StorageRequestArgs { params: &id, allowed_tick });
	bile_data::flush(app.world_mut());
	reader
}

/// The children, how often they were dirtied, and if they have to be requested again.
pub fn children_result(app: &App, reader: Entity) -> (Vec<SceneNodeId>, usize, bool) {
	let ChildrenReader { children, dirtied, stale } = app.world().get(reader).unwrap();
	let mut children: Vec<_> = children.iter().copied().collect();
	children.sort();
	(children, *dirtied, *stale)
}
