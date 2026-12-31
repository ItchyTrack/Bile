//! Edits scene nodes. The store takes the ownership of the nodes that an edit changes, and is their source from then on.
//!
//! - `edits` finds the nodes that an edit changes, and applies the edit when the store owns all of them.
//! - `ownership` takes nodes from other sources, and loses nodes to other sources.
//! - `nodes` changes the stored nodes.
//! - `groups` groups nodes by their position, so that a group can be listed as one unloaded node.
//! - `search` finds the nodes for a request.
//! - `source` answers the requests to the store.
//! - `foreign` requests the nodes of other sources that the store has to know.

use bevy::prelude::*;
use bile_data::{
	BileDataSet,
	DirtyState,
	IdMap,
	ParamId,
	PreStateUpdateSchedule,
	PropagateDirtySchedule,
	simple::{self, ownership::OwnershipSet, requester_api as simple_api},
	streaming::{self, fulfiller_api::StreamId, requester_api as streaming_api},
};
use bile_math::NonZeroRegion;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

mod edits;
mod foreign;
mod groups;
mod nodes;
mod ownership;
mod search;
mod source;

use self::{
	edits::apply_edits,
	foreign::{ForeignChildren, ForeignNodes, cancel_foreign_children, cancel_foreign_nodes, request_foreign_children, request_foreign_nodes},
	groups::NodeGroups,
	ownership::take_nodes,
	search::{ListedNodes, Needed},
	source::{dirty_nodes, pass_children_lists, pass_lists, pass_nodes, update_children_lists, update_lists},
};
use crate::{SceneLoaderPlugin, SceneNodeDiff, SceneNodeEntry, SceneNodeId, SceneNodeRequest};

/// The source of the nodes that were edited. The nodes are only kept in memory.
///
/// To edit a node, the store takes the ownership of the node and of its ancestors, because their bounds include it. If the
/// edit changes the parent, then it also takes the new parent and the ancestors of that. The children of a stored node can
/// still belong to other sources, the store only keeps their ids and where they are.
///
/// Before the store takes a node it requests the children of the node. It applies the edit after the previous owners have
/// passed the taken nodes. If one can not, then the store uses the data that it took the node with.
#[derive(Component, Default)]
#[require(ForeignNodes, ForeignChildren)]
pub struct SceneStore {
	nodes: FxHashMap<SceneNodeId, StoredNode>,
	groups: NodeGroups, // of the stored nodes and all their children, also those of other sources
	edits: Vec<(SceneNodeId, Edit)>, // not applied yet. Edits that change the same nodes are applied in order
	needed: Needed, // to prepare the edits
	missing: Vec<Vec<SceneNodeId>>, // the nodes that have to be taken, for each edit
	lists: IdMap<ParamId, NodesList>,
	children_lists: IdMap<ParamId, ChildrenList>,
	readers: FxHashMap<SceneNodeId, Reader>,
	readers_by_param: IdMap<ParamId, SceneNodeId>,
	waiting: FxHashSet<SceneNodeId>, // the nodes with a reader that is waiting
	diffs: Diffs, // for the readers
	awaited: FxHashMap<SceneNodeId, DirtyState>, // the taken nodes that the store still waits for, with the dirty state that it requested
	lost: Vec<LostNode>,
	handoff: FxHashMap<SceneNodeId, (Option<SceneNodeEntry>, DirtyState, Option<DirtyState>)>, // lost this tick, dropped after PassData if unrequested
	changed: bool, // if nodes changed, so the lists have to be updated
	requests_changed: bool, // if the requests for lists changed, each can split unloaded nodes for all others
}

/// Changes that the readers were not told yet. `None` if the node or group does not exist anymore.
type Diffs = Vec<(SceneNodeId, Option<SceneNodeDiff>)>;

struct StoredNode {
	entry: Option<SceneNodeEntry>, // None if it was deleted
	initial_bounds: NonZeroRegion, // that it was stored with. The bounds in the entry include these, and the children where they are now
	passing_failed: bool, // if the previous owner could not pass it, so the entry can be old
}

/// A node that another source has taken, but that still has to be passed for requests from before that.
struct LostNode {
	id: SceneNodeId,
	param_id: ParamId,
	entry: Option<SceneNodeEntry>,
	dirty_state: DirtyState, // to pass it with, dirty from the first tick of the new owner on
	awaited: Option<DirtyState>, // like SceneStore::awaited, if the node was lost while the store still waited for it
}

/// A request for [`SceneNodesData`].
struct NodesList {
	request: SceneNodeRequest,
	allowed_ticks: SmallVec<[DirtyState; 1]>, // what was not canceled
	unanswered: SmallVec<[StreamId; 1]>,
	listed: Option<ListedNodes>, // None if nodes of other sources have to be known first
	must_dirty: bool, // if the next update_lists has to dirty it without a diff
	lost: Option<(SceneNodeId, DirtyState)>, // a node that was lost before the streams were answered, makes the answer dirty
}

/// A request for [`SceneChildrenData`]. When the store takes a node, it also continues the request for the children of it.
struct ChildrenList {
	id: SceneNodeId,
	allowed_ticks: SmallVec<[DirtyState; 1]>, // what was not canceled
	unanswered: SmallVec<[StreamId; 1]>,
	listed: FxHashSet<SceneNodeId>,
	dirty_state: DirtyState, // to pass the children with. If the node was lost, dirty from the first tick of the new owner on
}

/// The requests for the [`SceneNodeData`] of a node.
struct Reader {
	param_id: ParamId,
	waiting: SmallVec<[DirtyState; 1]>,
	used: bool, // if data was passed and is not canceled, so it has to be dirtied
}

#[derive(Clone, Copy)]
enum Edit {
	Transform(Transform),
	Parent(Option<SceneNodeId>, Transform),
	Delete,
}

/// A source has to own the edited nodes and their ancestors, and none of them can be an unloaded node. The same goes for a new
/// parent.
impl SceneStore {
	/// The `transform` is relative to the parent. It can not have a scale.
	pub fn set_transform(&mut self, id: SceneNodeId, transform: Transform) {
		self.edits.push((id, Edit::Transform(transform)));
	}

	/// The `transform` is relative to the new parent. It can not have a scale. The new parent must not be the node itself or one of
	/// its descendants.
	pub fn change_parent(&mut self, id: SceneNodeId, parent: Option<SceneNodeId>, transform: Transform) {
		self.edits.push((id, Edit::Parent(parent, transform)));
	}

	/// Also removes the descendants from the scene, but those that other sources own keep their [`SceneNodeData`]. To keep one in
	/// the scene, change its parent before this.
	pub fn delete(&mut self, id: SceneNodeId) {
		self.edits.push((id, Edit::Delete));
	}
}

/// Adds a [`SceneStore`], so that nodes can be edited.
#[derive(Default)]
pub struct SceneStorePlugin;

impl Plugin for SceneStorePlugin {
	fn build(&self, app: &mut App) {
		if !app.is_plugin_added::<SceneLoaderPlugin>() {
			app.add_plugins(SceneLoaderPlugin);
		}
		SceneStore::register(app);
		app.register_required_components::<ForeignNodes, simple_api::Requests<crate::SceneNodeData>>()
			.register_required_components::<ForeignNodes, simple_api::Cancels<crate::SceneNodeData>>()
			.register_required_components::<ForeignNodes, simple_api::Dirtied<crate::SceneNodeData>>()
			.register_required_components::<ForeignNodes, simple_api::Passed<crate::SceneNodeData>>()
			.register_required_components::<ForeignNodes, simple_api::Failed<crate::SceneNodeData>>()
			.register_required_components::<ForeignChildren, streaming_api::Requests<crate::SceneChildrenData>>()
			.register_required_components::<ForeignChildren, streaming_api::Cancels<crate::SceneChildrenData>>()
			.register_required_components::<ForeignChildren, streaming_api::Dirtied<crate::SceneChildrenData>>()
			.register_required_components::<ForeignChildren, streaming_api::Pushed<crate::SceneChildrenData>>()
			.register_required_components::<ForeignChildren, streaming_api::Finished<crate::SceneChildrenData>>()
			.add_systems(
				Update,
				(
					(|mut nodes: Query<(&mut ForeignNodes, &mut simple_api::Passed<crate::SceneNodeData>, &mut simple_api::Failed<crate::SceneNodeData>)>| {
						for (mut node, mut data, mut end) in &mut nodes {
							if !data.is_empty() {
								node.pass_data(&*data);
								data.clear();
							}
							if !end.is_empty() {
								node.fail(&*end);
								end.clear();
							}
						}
					})
					.in_set(BileDataSet)
					.after(simple::DataSet::<crate::SceneNodeData>::PassData)
					.run_if(|nodes: Query<(&simple_api::Passed<crate::SceneNodeData>, &simple_api::Failed<crate::SceneNodeData>), With<ForeignNodes>>| {
						nodes.iter().any(|(a, b)| !a.is_empty() || !b.is_empty())
					}),
					(|mut nodes: Query<(&mut ForeignChildren, &mut streaming_api::Pushed<crate::SceneChildrenData>, &mut streaming_api::Finished<crate::SceneChildrenData>)>| {
						for (mut node, mut data, mut end) in &mut nodes {
							if !data.is_empty() {
								node.push(&mut *data);
							}
							if !end.is_empty() {
								node.finish(&*end);
								end.clear();
							}
						}
					})
					.in_set(BileDataSet)
					.after(streaming::DataSet::<crate::SceneChildrenData>::PassData)
					.run_if(|nodes: Query<(&streaming_api::Pushed<crate::SceneChildrenData>, &streaming_api::Finished<crate::SceneChildrenData>), With<ForeignChildren>>| {
						nodes.iter().any(|(a, b)| !a.is_empty() || !b.is_empty())
					}),
				),
			)
			.add_systems(
				PropagateDirtySchedule,
				(
					(|mut nodes: Query<(&mut ForeignNodes, &mut simple_api::Dirtied<crate::SceneNodeData>)>| {
						for (mut node, mut data) in &mut nodes {
							if !data.is_empty() {
								node.dirty_data(&*data);
								data.clear();
							}
						}
					})
					.run_if(|nodes: Query<&simple_api::Dirtied<crate::SceneNodeData>, With<ForeignNodes>>| {
						nodes.iter().any(|r| !r.is_empty())
					}),
					(|mut nodes: Query<(&mut ForeignChildren, &mut streaming_api::Dirtied<crate::SceneChildrenData>)>| {
						for (mut node, mut data) in &mut nodes {
							if !data.is_empty() {
								node.dirty_data(&*data);
								data.clear();
							}
						}
					})
					.run_if(|nodes: Query<&streaming_api::Dirtied<crate::SceneChildrenData>, With<ForeignChildren>>| {
						nodes.iter().any(|r| !r.is_empty())
					}),
				),
			);
		app.add_systems(
			PreStateUpdateSchedule,
			(
				take_nodes.in_set(OwnershipSet::<crate::SceneNodeData>::default()),
				(update_lists, update_children_lists, dirty_nodes)
					.chain()
					.after(crate::SceneSourceTransfer),
			),
		)
		.add_systems(
			Update,
			(
				apply_edits.before(bile_data::run_state_update),
				cancel_foreign_nodes
					.in_set(BileDataSet)
					.before(simple::DataSet::<crate::SceneNodeData>::Cancel),
				cancel_foreign_children
					.in_set(BileDataSet)
					.before(streaming::DataSet::<crate::SceneChildrenData>::Cancel),
				request_foreign_nodes
					.in_set(BileDataSet)
					.after(cancel_foreign_nodes)
					.before(simple::DataSet::<crate::SceneNodeData>::RequestCosts),
				request_foreign_children
					.in_set(BileDataSet)
					.after(cancel_foreign_children)
					.before(streaming::DataSet::<crate::SceneChildrenData>::RequestCosts),
				pass_lists
					.in_set(BileDataSet)
					.after(crate::SceneSourceHandle)
					.before(bile_data::streaming::gather::collect::<crate::SceneNodesData>),
				pass_children_lists
					.in_set(BileDataSet)
					.after(crate::SceneSourceHandle)
					.before(streaming::DataSet::<crate::SceneChildrenData>::PassData),
				pass_nodes
					.in_set(BileDataSet)
					.after(crate::SceneSourceHandle)
					.before(simple::DataSet::<crate::SceneNodeData>::PassData),
			),
		);
		app.world_mut().spawn((Name::new("SceneStore"), SceneStore::default()));
	}
}
