//! The nodes that the store edits.

use bevy::prelude::*;
use bile_data::DirtyState;
use bile_scene::{SceneNodeDiff, UnloadedNode};

use crate::setup::*;

#[test]
fn edited_nodes_stay_edited() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	let (house, door) = (node(&app, *HOUSE), node(&app, *DOOR));

	// Moves to where the tree is, with the door which still belongs to the source
	store(&mut app).set_transform(*HOUSE, at(120.0));
	for _ in 0..30 {
		app.update();
		assert_eq!((node(&app, *HOUSE), node(&app, *DOOR)), (house, door));
	}
	assert_eq!((x(&app, *HOUSE), loaded(&mut app)), (120.0, vec![*HOUSE, *DOOR, *TREE]));
	assert_given(&mut app, &[*HOUSE]);

	store(&mut app).change_parent(*DOOR, Some(*TREE), at(1.0));
	store(&mut app).delete(*HOUSE);
	for _ in 0..30 {
		app.update();
		assert_eq!(node(&app, *DOOR), door);
	}
	assert_eq!((parent(&app, *DOOR), x(&app, *DOOR)), (node(&app, *TREE), 1.0));
	assert_eq!(bounds(&app, *TREE), (0, 26));
	assert_eq!(loaded(&mut app), [*DOOR, *TREE]);

	store(&mut app).set_transform(*HOUSE, Transform::IDENTITY); // is ignored
	store(&mut app).change_parent(*TREE, Some(*DOOR), Transform::IDENTITY);
	// Still like that after it was unloaded
	assert_eq!(load(&mut app, &[]), []);
	assert_eq!(load(&mut app, &[(0, 100, 0)]), []);
	assert_eq!(load(&mut app, &[(0, 200, 0)]), [*DOOR, *TREE]);
	assert_eq!((parent(&app, *DOOR), x(&app, *DOOR)), (node(&app, *TREE), 1.0));
}

#[test]
fn particular_nodes_are_edited() {
	let mut app = app();
	request_nodes(&mut app, &[*TREE]);
	settle(&mut app);
	for x in [160.0, 170.0] {
		store(&mut app).set_transform(*TREE, at(x));
		settle(&mut app);
		assert_eq!((world_x(&app, *TREE), stored(&mut app, *TREE).unwrap().0), (x, DirtyState::UpToDate));
	}
}

#[test]
fn nodes_are_never_scaled() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	store(&mut app).set_transform(*TREE, at(160.0).with_scale(Vec3::splat(2.0)));
	settle(&mut app);
	assert_eq!(app.world().get::<Transform>(node(&app, *TREE).unwrap()), Some(&at(150.0)));
	store(&mut app).set_transform(*TREE, at(160.0));
	settle(&mut app);
	assert_eq!(x(&app, *TREE), 160.0);
}

#[test]
fn edited_all_the_time() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	for step in 0..20 {
		store(&mut app).set_transform(*TREE, at(150.0 + step as f32));
		app.update();
		assert!(node(&app, *TREE).is_some());
		assert!(step < 6 || x(&app, *TREE) >= 150.0 + step as f32 - 2.0);
	}
	settle(&mut app);
	assert_eq!(x(&app, *TREE), 169.0);
}

// ============================ Parents and children ============================

#[test]
fn a_moved_planet_does_not_own_what_is_on_it() {
	let mut app = app();
	assert_eq!(load(&mut app, &[(1000, 60, 0)]), [*PLANET, *CITY, *TOWER, *LAKE]);
	let nodes = [*PLANET, *CITY, *TOWER, *LAKE].map(|id| node(&app, id));
	store(&mut app).set_transform(*PLANET, at(1010.0));
	for _ in 0..30 {
		app.update();
		assert_eq!([*PLANET, *CITY, *TOWER, *LAKE].map(|id| node(&app, id)), nodes);
	}
	assert_eq!([*PLANET, *CITY, *TOWER, *LAKE].map(|id| world_x(&app, id)), [1010.0, 1010.0, 1012.0, 1040.0]);
	assert_given(&mut app, &[*PLANET]);

	// Far away, while nothing of it is loaded
	assert_eq!(load(&mut app, &[]), []);
	store(&mut app).set_transform(*PLANET, at(5000.0));
	settle(&mut app);
	assert_eq!(load(&mut app, &[(1000, 100, 0)]), []);
	assert_eq!(load(&mut app, &[(5000, 60, 40)]), [*PLANET, *SURFACE]);
	assert_eq!(load(&mut app, &[(5000, 60, 0)]), [*PLANET, *CITY, *TOWER, *LAKE]);
	assert_eq!(load(&mut app, &[(5030, 5, 0)]), [*PLANET, *LAKE]);
	assert_given(&mut app, &[*PLANET]);
}

#[test]
fn planet_is_moved_while_it_is_split_differently() {
	for (before, after) in [(40, 0), (0, 40), (0, 0), (40, 40)] {
		let mut app = app();
		load(&mut app, &[(900, 300, before)]);
		store(&mut app).set_transform(*PLANET, at(1020.0));
		app.update();
		request(&mut app, &[(900, 300, after)]);
		for _ in 0..30 {
			app.update();
			assert!(node(&app, *PLANET).is_some());
			assert!(node(&app, *SURFACE).is_some() || [*CITY, *TOWER, *LAKE].iter().all(|&id| node(&app, id).is_some()));
		}
		assert_eq!(loaded(&mut app), if after == 0 { vec![*PLANET, *CITY, *TOWER, *LAKE] } else { vec![*PLANET, *SURFACE] });
	}
}

#[test]
fn bounds_include_moved_children() {
	let mut app = app();
	load(&mut app, &[(900, 300, 0)]);
	store(&mut app).set_transform(*TOWER, at(100.0));
	settle(&mut app);
	// The parents are stored too, what else is in them is not
	assert_given(&mut app, &[*PLANET, *CITY, *TOWER]);
	assert_eq!((bounds(&app, *CITY), bounds(&app, *PLANET)), ((0, 102), (0, 102)));
	assert_eq!(load(&mut app, &[(1100, 1, 0)]), [*PLANET, *CITY, *TOWER]);
	store(&mut app).set_transform(*TOWER, at(2.0));
	settle(&mut app);
	assert_eq!(load(&mut app, &[(1100, 1, 0)]), []);
	load(&mut app, &[(1000, 60, 0)]);
	assert_eq!((bounds(&app, *CITY), bounds(&app, *PLANET)), ((0, 10), (0, 60)));
	assert_eq!(loaded(&mut app), [*PLANET, *CITY, *TOWER, *LAKE]);

	// What the source changes is followed too
	source(&mut app).change(*LAKE, SceneNodeDiff::Bounds(region(0, 90)));
	source(&mut app).change(*SURFACE, SceneNodeDiff::Bounds(region(0, 120)));
	settle(&mut app);
	assert_eq!(bounds(&app, *PLANET), (0, 120));
}

#[test]
fn children_move_while_they_are_not_loaded() {
	let mut app = app();
	load(&mut app, &[(0, 100, 0)]);
	store(&mut app).set_transform(*HOUSE, at(20.0));
	settle(&mut app);
	assert_eq!(load(&mut app, &[(20, 1, 0)]), [*HOUSE]);
	assert_eq!(load(&mut app, &[]), []);
	assert!(!source(&mut app).readers.contains_key(&*DOOR));
	source(&mut app).change(*DOOR, SceneNodeDiff::Transform(Transform::IDENTITY));
	assert_eq!(load(&mut app, &[(20, 1, 0)]), [*HOUSE, *DOOR]);
}

#[test]
fn stored_nodes_unload() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	store(&mut app).set_transform(*HOUSE, at(300.0));
	store(&mut app).set_transform(*TREE, at(350.0));
	settle(&mut app);

	// The two are one unloaded node that belongs to the store
	let unloaded = load(&mut app, &[(200, 200, 60)]);
	let &[group] = &unloaded[..] else { panic!("{unloaded:?}") };
	let entity = node(&app, group).unwrap();
	assert!(app.world().get::<UnloadedNode>(entity).is_some());
	assert_eq!((bounds(&app, group), ![*HOUSE, *DOOR, *TREE].contains(&group)), ((300, 355), true));
	assert!(!source(&mut app).readers.contains_key(&*DOOR)); // nothing in it is read anymore
	assert!(stored(&mut app, *HOUSE).is_none());

	// It follows what is in it, also while that is not loaded
	store(&mut app).set_transform(*TREE, at(340.0));
	settle(&mut app);
	let &[group] = &loaded(&mut app)[..] else { panic!() };
	assert_eq!(bounds(&app, group), (300, 345));

	// Is split for all the requests, if one of them needs it
	load(&mut app, &[(200, 200, 60), (342, 1, 0)]);
	assert!(node(&app, group).is_none() && node(&app, *TREE).is_some());
	assert_eq!(load(&mut app, &[(200, 200, 0)]), [*HOUSE, *DOOR, *TREE]);
	assert_given(&mut app, &[*HOUSE, *TREE]);
	assert_eq!(load(&mut app, &[]), []);
}

// ============================ While something is loaded ============================

#[test]
fn edits_are_shown_while_something_else_loads() {
	let mut app = app();
	load(&mut app, &[(1000, 60, 0)]);
	source(&mut app).slow = [*TREE].into();
	request(&mut app, &[(1000, 60, 0), (150, 1, 0)]);
	settle(&mut app);
	store(&mut app).set_transform(*TOWER, at(80.0));
	settle(&mut app);
	assert_eq!((x(&app, *TOWER), bounds(&app, *CITY), bounds(&app, *PLANET)), (80.0, (0, 82), (0, 82)));
	store(&mut app).delete(*LAKE);
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*PLANET, *CITY, *TOWER]);
}

#[test]
fn slow_nodes_only_hold_up_their_own_edits() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	hold_back(&mut app, *HOUSE);
	store(&mut app).set_transform(*HOUSE, at(60.0));
	store(&mut app).change_parent(*DOOR, None, at(100.0));
	store(&mut app).delete(*HOUSE);
	store(&mut app).set_transform(*TREE, at(160.0));
	settle(&mut app);
	assert_eq!([*HOUSE, *DOOR, *TREE].map(|id| world_x(&app, id)), [10.0, 15.0, 160.0]);
	source(&mut app).slow.clear();
	settle(&mut app);
	assert_eq!((loaded(&mut app), world_x(&app, *DOOR)), (vec![*DOOR, *TREE], 100.0));
}

#[test]
fn edits_finish_after_the_node_is_unloaded() {
	let mut app = app();
	load(&mut app, &[(0, 100, 0)]);
	hold_back(&mut app, *HOUSE);
	store(&mut app).set_transform(*HOUSE, at(60.0));
	settle(&mut app);
	assert_eq!(load(&mut app, &[]), []);
	source(&mut app).slow.clear();
	settle(&mut app);
	assert_eq!(load(&mut app, &[(60, 1, 0)]), [*HOUSE]);
	assert_eq!(x(&app, *HOUSE), 60.0);
}

#[test]
fn nodes_change_while_they_are_listed() {
	let mut app = app();
	store(&mut app).set_transform(*TREE, at(300.0));
	settle(&mut app);
	source(&mut app).slow_lists = true;
	request(&mut app, &[(200, 200, 60)]);
	settle(&mut app);
	store(&mut app).set_transform(*TREE, at(-300.0));
	settle(&mut app);
	source(&mut app).slow_lists = false;
	settle(&mut app);
	assert_eq!(loaded(&mut app), []);
}
