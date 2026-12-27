//! Edits scene nodes, and keeps those that were edited.
//!
//! - `edits` finds out what an edit changes, and applies it when the store has all of that.
//! - `ownership` takes these nodes from the sources that had them, and gives them to others.
//! - `nodes` changes the stored nodes. `groups` has them by where they are, to show them as unloaded nodes.
//! - `search` finds the nodes for a request, `source` answers it.
//! - `foreign` requests what the store has to know about the nodes of other sources.

use bevy::prelude::*;
use bevy_trait_query::RegisterExt;
use bile_data::{
	BileDataSchedule, BileDataSystemSet, DirtyState, IdMap, ParamId,
	dyn_system_params::RegisterDynParam,
	simple::{
		api as simple_api,
		ownership::{BileRegisterOwnershipFulfiller, OwnershipFulfillerParams},
	},
	streaming::{
		api::{self as streaming_api, StreamId},
		gather::BileRegisterGather,
	},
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

use crate::{SceneChildrenData, SceneLoaderPlugin, SceneNodeData, SceneNodeDiff, SceneNodeEntry, SceneNodeId, SceneNodeRequest, SceneNodesData};
use self::{
	edits::apply_edits,
	foreign::{ForeignChildren, ForeignNodes, cancel_foreign_children, cancel_foreign_nodes, request_foreign_children, request_foreign_nodes},
	groups::NodeGroups,
	ownership::{StoreOwnershipParams, take_nodes},
	search::{ListedNodes, Needed},
	source::{dirty_nodes, pass_children_lists, pass_lists, pass_nodes, update_children_lists, update_lists},
};

/// The source of the nodes that were edited. The nodes are only kept in memory.
///
/// An edit takes the ownership of the node from the source that had it, and of its ancestors because their bounds include
/// it. The nodes in a stored node stay with their source, the store only knows their ids and where they are.
///
/// It asks what is in a node before it takes it, and applies the edits when the previous owner has passed the node.
#[derive(Component, Default)]
#[require(ForeignNodes, ForeignChildren)]
pub struct SceneStore {
	nodes: FxHashMap<SceneNodeId, StoredNode>,
	groups: NodeGroups, // the stored nodes and all their children, also those of other sources
	edits: Vec<(SceneNodeId, Edit)>, // those that change the same nodes are applied in order
	needed: Needed, // for the edits
	missing: Vec<Vec<SceneNodeId>>, // what has to be taken for each of the edits
	lists: IdMap<ParamId, NodesList>,
	children_lists: IdMap<ParamId, ChildrenList>,
	readers: FxHashMap<SceneNodeId, Reader>,
	readers_by_param: IdMap<ParamId, SceneNodeId>,
	waiting: FxHashSet<SceneNodeId>, // the nodes with readers that wait
	diffs: Diffs, // of the edits, and of the bounds and groups that changed with them
	awaited: FxHashMap<SceneNodeId, DirtyState>, // the stored nodes that the previous owner has to pass, at least this fresh
	given: Vec<GivenNode>,
	changed: bool, // since the lists were updated
	requests_changed: bool, // also since then, what one request splits is split for all of them
}

/// What the readers do not know yet. `None` if the node is gone.
type Diffs = Vec<(SceneNodeId, Option<SceneNodeDiff>)>;

struct StoredNode {
	entry: Option<SceneNodeEntry>, // None if it was deleted
	own_bounds: NonZeroRegion, // the ones it had when it was stored, the entry's also include where the children are now
	outdated: bool, // if the previous owner failed to pass it, the entry can be older than that of other nodes
}

/// A node that another source took, until it is passed for the requests from before that.
struct GivenNode {
	id: SceneNodeId,
	param_id: ParamId,
	entry: Option<SceneNodeEntry>,
	dirty_state: DirtyState, // since then it belongs to the other source
	awaited: Option<DirtyState>, // if it was taken again before the store got it
}

/// A request for [`SceneNodesData`].
struct NodesList {
	request: SceneNodeRequest,
	allowed_ticks: SmallVec<[DirtyState; 1]>, // what was not canceled
	unanswered: SmallVec<[StreamId; 1]>,
	listed: Option<ListedNodes>, // None if something has to be known first
	outdated: bool, // if it has to be requested again
	given: Option<(SceneNodeId, DirtyState)>, // to another source while a stream was not answered, it is passed as dirty
}

/// A request for [`SceneChildrenData`]. The ones for a node that is taken from another source are continued here.
struct ChildrenList {
	id: SceneNodeId,
	allowed_ticks: SmallVec<[DirtyState; 1]>, // what was not canceled
	unanswered: SmallVec<[StreamId; 1]>,
	listed: FxHashSet<SceneNodeId>,
	dirty_state: DirtyState, // of the answers, dirty since the node was given to another source
}

/// The requests for the [`SceneNodeData`] of a node.
struct Reader {
	param_id: ParamId,
	waiting: SmallVec<[DirtyState; 1]>,
	used: bool, // the data that was passed, until everything is canceled
}

#[derive(Clone, Copy)]
enum Edit {
	Transform(Transform),
	Parent(Option<SceneNodeId>, Transform),
	Delete,
}

/// The nodes have to be in a source, and must not be unloaded.
impl SceneStore {
	/// The `transform` is relative to the parent. It can not have a scale.
	pub fn set_transform(&mut self, id: SceneNodeId, transform: Transform) {
		self.edits.push((id, Edit::Transform(transform)));
	}

	/// The `transform` is relative to the new parent, which must not be inside of the node.
	pub fn change_parent(&mut self, id: SceneNodeId, parent: Option<SceneNodeId>, transform: Transform) {
		self.edits.push((id, Edit::Parent(parent, transform)));
	}

	/// Also removes the children, except for those that changed parents before.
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
		app.register_producer_gather::<SceneNodesData, SceneStore>()
			.register_component_as::<dyn streaming_api::FulfillerAPI<SceneChildrenData>, SceneStore>()
			.register_ownership_fulfiller::<SceneNodeData, SceneStore>()
			.register_dyn_param::<OwnershipFulfillerParams<SceneNodeData>, StoreOwnershipParams>()
			.register_component_as::<dyn streaming_api::RequesterAPI<SceneChildrenData>, ForeignChildren>()
			.register_component_as::<dyn simple_api::RequesterAPI<SceneNodeData>, ForeignNodes>()
			.add_systems(BileDataSchedule, (
				(apply_edits, update_lists, update_children_lists, dirty_nodes).chain().in_set(BileDataSystemSet::PropagateDirty),
				take_nodes.after(BileDataSystemSet::PropagateDirty).before(BileDataSystemSet::Cancel),
				(cancel_foreign_nodes, cancel_foreign_children).in_set(BileDataSystemSet::Cancel),
				(request_foreign_nodes, request_foreign_children).chain().in_set(BileDataSystemSet::Request),
				(pass_lists, pass_children_lists, pass_nodes).in_set(BileDataSystemSet::PassData),
			));
		app.world_mut().spawn((Name::new("SceneStore"), SceneStore::default()));
	}
}
