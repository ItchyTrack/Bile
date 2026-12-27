use bevy::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{SceneNodeAllocator, SceneNodeEntry, SceneNodeId, SceneNodeRequest, SceneNodes};
use super::{Edit, SceneStore, foreign::{ForeignChildren, ForeignNodes}, nodes::all_have_parent, search::{ListedNodes, Needed, Search}};

/// How far the preparation of an edit is.
enum Preparation {
	Unknown, // it is not known yet which nodes the edit changes
	Waiting, // for data from other sources
	Missing(Vec<SceneNodeId>), // these nodes can be taken now
	Done, // the store owns all nodes that the edit changes
	Impossible(&'static str),
}

/// The new parents from edits that are not applied yet.
type ChangedParents = FxHashMap<SceneNodeId, Option<SceneNodeId>>;

impl SceneStore {
	fn prepare(
		&self,
		needed: &mut Needed,
		scene: &SceneNodes,
		foreign: &ForeignNodes,
		children: &ForeignChildren,
		changed_parents: &ChangedParents,
		changes: &mut FxHashSet<SceneNodeId>,
		(id, edit): (SceneNodeId, Edit),
	) -> Preparation {
		let mut waiting = false;
		let mut missing: Vec<(SceneNodeId, SceneNodeEntry)> = Vec::new();
		if let Edit::Transform(transform) | Edit::Parent(_, transform) = edit && !transform.scale.abs_diff_eq(Vec3::ONE, 1e-5) {
			return Preparation::Impossible("scene nodes are not scaled");
		}
		let new_parent = if let Edit::Parent(parent, _) = edit { parent } else { None };
		for (start, is_new_parent) in [(Some(id), false), (new_parent, true)] {
			let mut next = start;
			let mut visited = FxHashSet::default();
			while let Some(ancestor) = next {
				if !visited.insert(ancestor) || (is_new_parent && ancestor == id) {
					waiting |= changes.iter().any(|&id| self.is_dirty(scene, id));
					return if waiting { Preparation::Waiting } else { Preparation::Impossible("it would be inside of itself") };
				}
				changes.insert(ancestor);
				let stored = self.nodes.get(&ancestor);
				if stored.is_none() { needed.nodes.insert(ancestor); }
				let entry = match stored {
					Some(node) => {
						waiting |= self.awaited.contains_key(&ancestor);
						node.entry
					}
					None => match scene.data(ancestor) {
						Some(data) => data,
						None => return Preparation::Unknown,
					},
				};
				let Some(entry) = entry else { return Preparation::Impossible("it was deleted") };
				if entry.unloaded { return Preparation::Impossible("it is unloaded"); }
				if stored.is_none() && !missing.iter().any(|&(id, _)| id == ancestor) { missing.push((ancestor, entry)); }
				next = changed_parents.get(&ancestor).copied().unwrap_or(entry.parent);
			}
		}
		if missing.is_empty() { return if waiting { Preparation::Waiting } else { Preparation::Done }; }

		// The store has to list the taken nodes and their descendants right away. So before it takes the nodes, it has to know their
		// children, and all descendants that the current requests list
		for &(id, _) in &missing {
			needed.children.insert(id);
			let Some(children) = children.get(id) else {
				waiting = true;
				continue;
			};
			needed.nodes.extend(children);
			waiting |= !all_have_parent(scene, children, id);
		}
		let requests: Vec<SceneNodeRequest> = self.lists.iter().map(|(_, list)| list.request).collect();
		for &(id, entry) in &missing {
			let Some(parent_transform) = self.world_transform(entry.parent) else { continue }; // an ancestor is missing too, the search from there includes it
			for &request in &requests {
				let mut search = Search {
					store: self, scene, foreign, children, all_requests: &requests, request, listed_groups: &FxHashSet::default(), needed: &mut *needed,
					found: ListedNodes::default(), complete: true,
				};
				search.visit_node(id, None, &parent_transform);
				waiting |= !search.complete;
			}
		}
		if waiting { return Preparation::Waiting; }
		Preparation::Missing(missing.into_iter().map(|(id, _)| id).collect())
	}
}

pub(super) fn apply_edits(
	store: Single<(&mut SceneStore, &mut ForeignNodes, &mut ForeignChildren)>,
	scene: SceneNodes,
	mut allocator: ResMut<SceneNodeAllocator>,
) {
	let (mut store, mut foreign, mut children) = store.into_inner();
	let store = &mut *store;
	store.finish_taking(&scene, &std::mem::take(&mut foreign.failed), &mut allocator);
	if std::mem::take(&mut foreign.changed) {
		store.follow_children(&foreign, &scene, &mut allocator);
		store.changed = true;
	}
	store.changed |= std::mem::take(&mut children.changed) | !store.edits.is_empty();

	let mut needed = Needed::default();
	let mut changed_parents = ChangedParents::default();
	let mut waiting: Option<FxHashSet<SceneNodeId>> = Some(FxHashSet::default()); // the nodes that the waiting edits change, None if not known
	for (id, edit) in std::mem::take(&mut store.edits) {
		let mut changes = FxHashSet::default();
		let preparation = store.prepare(&mut needed, &scene, &foreign, &children, &changed_parents, &mut changes, (id, edit));
		let is_next = waiting.as_ref().is_some_and(|waiting| waiting.is_disjoint(&changes));
		match preparation {
			Preparation::Done if is_next => {
				store.apply(id, edit, &mut allocator);
				continue;
			}
			Preparation::Impossible(reason) if is_next => {
				warn!("{id:?} can not be edited, {reason}");
				continue;
			}
			Preparation::Unknown | Preparation::Impossible(_) => waiting = None,
			Preparation::Missing(missing) => store.missing.push(missing),
			Preparation::Waiting | Preparation::Done => {}
		}
		if let Some(waiting) = &mut waiting { waiting.extend(changes); }
		if let Edit::Parent(parent, _) = edit { changed_parents.insert(id, parent); }
		store.edits.push((id, edit));
	}
	store.needed = needed;
}
