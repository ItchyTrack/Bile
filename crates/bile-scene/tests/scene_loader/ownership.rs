//! Nodes that the store takes from their source, and gives back to it.

use bevy::prelude::*;
use bile_data::{DirtyState, setup::DirtiedTick};

use crate::{readers::{Reader, children_result, list_result, read, read_children, read_list}, setup::*};

#[test]
fn stored_nodes_can_be_given_back() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	for x in [50.0, 60.0] {
		store(&mut app).set_transform(*HOUSE, at(x));
		settle(&mut app);
		assert_given(&mut app, &[*HOUSE]);
		give_back(&mut app, *HOUSE);
		settle(&mut app);
		assert_given(&mut app, &[]);
		assert_eq!((source(&mut app).entries[&*HOUSE].transform.translation.x, loaded(&mut app)), (x, vec![*HOUSE, *DOOR, *TREE]));
		assert_eq!(world_x(&app, *DOOR), x + 5.0);
	}
}

#[test]
fn nodes_can_be_edited_right_after_they_are_given_back() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	store(&mut app).set_transform(*HOUSE, at(50.0));
	settle(&mut app);
	give_back(&mut app, *HOUSE);
	app.update();
	assert_given(&mut app, &[]);
	store(&mut app).set_transform(*HOUSE, at(60.0));
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	assert_eq!((loaded(&mut app), world_x(&app, *DOOR)), (vec![*HOUSE, *DOOR, *TREE], 65.0));
}

// ============================ While something is passed ============================

#[test]
fn nodes_can_be_taken_before_the_lists_are_passed() {
	for slow_children in [false, true] {
		let mut app = app();
		request_nodes(&mut app, &[*HOUSE]);
		settle(&mut app);
		(source(&mut app).slow_lists, source(&mut app).slow_children) = (true, slow_children);
		request(&mut app, &[(0, 200, 0)]);
		store(&mut app).set_transform(*HOUSE, at(50.0));
		settle(&mut app);
		source(&mut app).slow_lists = false;
		settle(&mut app);
		source(&mut app).slow_children = false;
		settle(&mut app);
		assert_given(&mut app, &[*HOUSE]);
		assert_eq!((loaded(&mut app), x(&app, *HOUSE)), (vec![*HOUSE, *DOOR, *TREE], 50.0));
	}
}

#[test]
fn nodes_can_be_taken_again_before_they_are_passed() {
	let mut app = app();
	request_nodes(&mut app, &[*HOUSE]);
	settle(&mut app);
	source(&mut app).entries.get_mut(&*HOUSE).unwrap().bounds = region(0, 45);
	hold_back(&mut app, *HOUSE);
	store(&mut app).set_transform(*HOUSE, at(50.0));
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	give_back(&mut app, *HOUSE);
	settle(&mut app); // the store takes it again for the edit
	assert_given(&mut app, &[*HOUSE]);
	assert_eq!((x(&app, *HOUSE), bounds(&app, *HOUSE)), (10.0, (0, 30)));
	source(&mut app).slow.clear();
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	assert_eq!((x(&app, *HOUSE), bounds(&app, *HOUSE)), (50.0, (0, 45)));
}

#[test]
fn taken_nodes_can_be_passed_one_after_the_other() {
	for first in [*HOUSE, *DOOR] {
		let mut app = app();
		take_swapped_house_and_door(&mut app);
		source(&mut app).slow.remove(&first);
		settle(&mut app);
		assert_eq!(loaded(&mut app), [*HOUSE, *DOOR]);
		source(&mut app).slow.clear();
		settle(&mut app);
		assert_eq!((world_x(&app, *DOOR), world_x(&app, *HOUSE), bounds(&app, *DOOR)), (50.0, 55.0, (0, 40)));
		assert_eq!(parent(&app, *HOUSE), node(&app, *DOOR));
	}
}

/// What is stored has each of them in the other one.
#[test]
fn nodes_can_be_edited_when_only_some_of_the_new_parents_were_passed() {
	let mut app = app();
	swap_house_and_door(&mut app);
	source(&mut app).slow.remove(&*HOUSE);
	settle(&mut app);
	store(&mut app).change_parent(*DOOR, None, at(50.0));
	settle(&mut app);
	assert_given(&mut app, &[]);
	store(&mut app).set_transform(*HOUSE, at(7.0));
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE, *DOOR]);
	assert_eq!(loaded(&mut app), [*HOUSE, *DOOR]);
	source(&mut app).slow.clear();
	settle(&mut app);
	assert_eq!((world_x(&app, *DOOR), world_x(&app, *HOUSE)), (50.0, 57.0));
	assert_eq!([*HOUSE, *DOOR].map(|id| parent(&app, id)), [node(&app, *DOOR), None]);
}

/// The source has listed the children before it passes them, the store has to know both.
#[test]
fn nodes_are_taken_when_their_new_children_are_passed() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	hold_back(&mut app, *TREE);
	let mut changed = source(&mut app);
	changed.entries.insert(*TREE, entry(Some(*HOUSE), 10.0, 5, false));
	changed.children.extend([(*EAST, vec![]), (*HOUSE, vec![*DOOR, *TREE])]);
	store(&mut app).set_transform(*HOUSE, at(50.0));
	settle(&mut app);
	assert_given(&mut app, &[]);
	source(&mut app).slow.clear();
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	assert_eq!((loaded(&mut app), world_x(&app, *TREE)), (vec![*HOUSE, *DOOR, *TREE], 60.0));
}

// ============================ Lists ============================

/// The lists of the source are already from after the node moved, but the store does not know where it is.
#[test]
fn nodes_that_move_while_they_are_taken_are_listed() {
	for (listed_x, source_x, store_x) in [(151, 165.0, 150.0), (166, 165.0, 175.0)] {
		let mut app = app();
		load(&mut app, &[(listed_x, 1, 0)]);
		let reader = app.world_mut().spawn(Reader::default()).id();
		read(&mut app, reader, *TREE, DirtyState::UpToDate);
		settle(&mut app);
		hold_back(&mut app, *TREE);
		source(&mut app).entries.get_mut(&*TREE).unwrap().transform = at(source_x);
		settle(&mut app);
		store(&mut app).set_transform(*TREE, at(store_x));
		settle(&mut app);
		assert_given(&mut app, &[*TREE]);
		source(&mut app).slow.clear();
		settle(&mut app);
		assert_eq!(loaded(&mut app), if store_x == 150.0 { vec![*TREE] } else { vec![] });
	}
}

#[test]
fn nodes_that_were_moved_out_of_another_one_are_not_listed_in_it_again() {
	let mut app = app();
	load(&mut app, &[(0, 100, 0)]);
	let list = read_list(&mut app, (60, 1, 0));
	let children = read_children(&mut app, *HOUSE, DirtyState::UpToDate);
	settle(&mut app);
	hold_back(&mut app, *DOOR);
	let mut changed = source(&mut app);
	changed.entries.insert(*DOOR, entry(None, 60.0, 25, false));
	changed.children.extend([(*WEST, vec![*HOUSE, *DOOR]), (*HOUSE, vec![])]);
	settle(&mut app);
	assert_eq!(list_result(&app, list).0, [*DOOR]);
	store(&mut app).delete(*DOOR);
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE, *DOOR]);
	source(&mut app).slow.clear();
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*HOUSE]);
	let (listed, _, is_dirty) = list_result(&app, list);
	assert!(listed.is_empty() || is_dirty, "{listed:?}");
	assert_eq!(children_result(&app, children), (vec![], 1, false));
}

#[test]
fn lists_are_not_dirtied_by_another_owner() {
	let mut app = app();
	// The house could be shown as an unloaded node for the first one
	let near = read_list(&mut app, (0, 200, 60));
	let planet = read_list(&mut app, (1000, 60, 40));
	request_nodes(&mut app, &[*HOUSE, *PLANET]);
	settle(&mut app);
	let assert_same = |app: &App| {
		assert_eq!(list_result(app, near), (vec![*HOUSE, *DOOR, *TREE], 0, false));
		assert_eq!(list_result(app, planet), (vec![*PLANET, *SURFACE], 0, false));
	};
	assert_same(&app);
	for _ in 0..2 {
		// Nothing is somewhere else after these
		store(&mut app).set_transform(*HOUSE, at(10.0));
		store(&mut app).set_transform(*PLANET, at(1000.0));
		settle(&mut app);
		assert_given(&mut app, &[*HOUSE, *PLANET]);
		assert_same(&app);
		give_back(&mut app, *HOUSE);
		give_back(&mut app, *PLANET);
		settle(&mut app);
		assert_given(&mut app, &[]);
		assert_same(&app);
	}

	store(&mut app).set_transform(*HOUSE, at(300.0));
	settle(&mut app);
	assert_eq!(list_result(&app, near), (vec![*TREE], 2, false));
	store(&mut app).set_transform(*HOUSE, at(100.0));
	settle(&mut app);
	assert_eq!(list_result(&app, planet), (vec![*PLANET, *SURFACE], 0, false));
	assert!(!list_result(&app, near).2);
}

#[test]
fn nodes_taken_out_of_an_unloaded_node_are_listed() {
	let mut app = app();
	let reader = read_list(&mut app, (0, 200, 200));
	settle(&mut app);
	assert_eq!(list_result(&app, reader), (vec![*WORLD], 0, false));
	store(&mut app).set_transform(*HOUSE, at(10.0));
	settle(&mut app);
	assert_eq!(list_result(&app, reader), (vec![*WORLD], 1, true));
	let reader = read_list(&mut app, (0, 200, 0));
	settle(&mut app);
	assert_eq!(list_result(&app, reader), (vec![*HOUSE, *DOOR, *TREE], 0, false));
}

#[test]
fn nodes_given_out_of_a_stored_unloaded_node_are_listed() {
	let mut app = app();
	request_nodes(&mut app, &[*HOUSE]);
	store(&mut app).set_transform(*HOUSE, at(300.0));
	settle(&mut app);
	let reader = read_list(&mut app, (300, 10, 60));
	settle(&mut app);
	let (listed, dirtied, stale) = list_result(&app, reader);
	assert_eq!((listed.len(), listed.contains(&*HOUSE), dirtied, stale), (1, false, 0, false));
	give_back(&mut app, *HOUSE);
	settle(&mut app);
	assert!(list_result(&app, reader).2);
}

/// One source has passed its part of the list, the other one has not.
#[test]
fn lists_are_outdated_when_a_node_changes_owner_while_they_are_passed() {
	for is_taken in [true, false] {
		let mut app = app();
		request_nodes(&mut app, &[*HOUSE, *PLANET]);
		settle(&mut app);
		store(&mut app).set_transform(*PLANET, at(-30.0));
		if is_taken { source(&mut app).slow = [*DOOR].into(); }
		store(&mut app).set_transform(*HOUSE, at(5000.0));
		settle(&mut app);
		assert_eq!(source(&mut app).lost.contains_key(&*HOUSE), !is_taken);
		// The store has to know what is on the planet for this one
		source(&mut app).slow_children = true;
		let reader = read_list(&mut app, (0, if is_taken { 12 } else { 6000 }, 0));
		settle(&mut app);
		source(&mut app).slow.clear();
		if !is_taken { give_back(&mut app, *HOUSE); }
		settle(&mut app);
		assert_eq!(source(&mut app).lost.contains_key(&*HOUSE), is_taken);
		source(&mut app).slow_children = false;
		settle(&mut app);
		assert!(list_result(&app, reader).2, "{is_taken}");
	}
}

// ============================ Children ============================

#[test]
fn children_are_not_dirtied_by_another_owner() {
	let mut app = app();
	request_nodes(&mut app, &[*HOUSE]);
	let before = read_children(&mut app, *HOUSE, DirtyState::Dirty(DirtiedTick(0))); // the store does not request it like this
	settle(&mut app);
	store(&mut app).set_transform(*HOUSE, at(50.0));
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	assert_eq!(children_result(&app, before), (vec![*DOOR], 0, false));

	// What the store changes is dirtied for what requested it from the previous source
	store(&mut app).change_parent(*TREE, Some(*HOUSE), Transform::IDENTITY);
	settle(&mut app);
	assert_eq!(children_result(&app, before), (vec![*DOOR, *TREE], 1, false));
	let after = read_children(&mut app, *HOUSE, DirtyState::UpToDate);
	settle(&mut app);
	store(&mut app).delete(*DOOR);
	settle(&mut app);
	assert_eq!(children_result(&app, before), (vec![*TREE], 2, false));
	assert_eq!(children_result(&app, after), (vec![*TREE], 1, false));

	give_back(&mut app, *HOUSE);
	settle(&mut app);
	assert_eq!(children_result(&app, before), (vec![*TREE], 2, false));
	assert_eq!(children_result(&app, after), (vec![*TREE], 1, false));
}

#[test]
fn children_can_be_requested_before_the_taken_node_is_passed() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	hold_back(&mut app, *HOUSE);
	store(&mut app).set_transform(*HOUSE, at(50.0));
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	assert_eq!(x(&app, *HOUSE), 10.0);
	let reader = read_children(&mut app, *HOUSE, DirtyState::UpToDate);
	settle(&mut app);
	assert_eq!(children_result(&app, reader), (vec![*DOOR], 0, false));
}

#[test]
fn children_passed_after_the_node_was_given_are_dirty() {
	let mut app = app();
	load(&mut app, &[(10, 1, 0)]);
	source(&mut app).slow = [*DOOR].into();
	store(&mut app).set_transform(*HOUSE, at(50.0));
	settle(&mut app);
	assert_given(&mut app, &[]);
	source(&mut app).slow_children = true;
	let reader = read_children(&mut app, *HOUSE, DirtyState::UpToDate);
	source(&mut app).slow.clear();
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	source(&mut app).slow_children = false;
	settle(&mut app);
	assert_eq!(children_result(&app, reader), (vec![*DOOR], 0, true));
}
