//! Scene data that is requested by something else than a loader.

use bevy::prelude::*;
use bile_data::{DirtyState, StateTick};
use bile_scene::SceneNodeDiff;

use crate::{readers::{ListReader, Reader, cancel_read, read, read_list}, setup::*};

#[test]
fn nodes_can_be_read_without_loading_them() {
	let mut app = app();
	let reader = app.world_mut().spawn(Reader::default()).id();
	let param_id = read(&mut app, reader, *TREE, DirtyState::UpToDate);
	settle(&mut app);
	let tree = Some((DirtyState::UpToDate, Some(entry(None, 150.0, 5, false))));
	assert_eq!((stored(&mut app, *TREE), loaded(&mut app)), (tree, vec![]));
	// It is moved into the world and back, without asking the source again
	source(&mut app).slow = [*TREE].into();
	assert_eq!((load(&mut app, &[(150, 5, 0)]), stored(&mut app, *TREE)), (vec![*TREE], tree));
	assert_eq!((load(&mut app, &[]), stored(&mut app, *TREE)), (vec![], tree));
	cancel_read(&mut app, reader, param_id);
	assert_eq!(stored(&mut app, *TREE), None);
	assert!(!source(&mut app).readers.contains_key(&*TREE));
}

#[test]
fn parents_stay_when_nothing_else_reads_them() {
	let mut app = app();
	let reader = app.world_mut().spawn(Reader::default()).id();
	let param_id = read(&mut app, reader, *HOUSE, DirtyState::UpToDate);
	settle(&mut app);
	request_nodes(&mut app, &[*DOOR]);
	while node(&app, *HOUSE).is_none() { app.update(); }
	cancel_read(&mut app, reader, param_id);
	assert!(stored(&mut app, *HOUSE).is_some());
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*HOUSE, *DOOR]);
	request_nodes(&mut app, &[]);
	settle(&mut app);
	assert_eq!(loaded(&mut app), []);
}

#[test]
fn readers_know_when_an_unloaded_node_is_gone() {
	let mut app = app();
	store(&mut app).set_transform(*HOUSE, at(300.0));
	store(&mut app).set_transform(*TREE, at(350.0));
	settle(&mut app);
	let unloaded = load(&mut app, &[(200, 200, 60)]);
	let &[group] = &unloaded[..] else { panic!("{unloaded:?}") };
	let reader = app.world_mut().spawn(Reader::default()).id();
	read(&mut app, reader, group, DirtyState::UpToDate);
	store(&mut app).delete(*HOUSE);
	store(&mut app).delete(*TREE);
	settle(&mut app);
	read(&mut app, reader, group, DirtyState::UpToDate);
	settle(&mut app);
	assert_eq!(stored(&mut app, group), Some((DirtyState::UpToDate, None)));
}

#[test]
fn unloaded_nodes_are_not_listed_until_they_are_split() {
	let mut app = app();
	load(&mut app, &[(0, 10, 0), (1000, 60, 40)]);
	source(&mut app).slow_children = true;
	let reader = read_list(&mut app, (0, 10, 0));
	store(&mut app).set_transform(*PLANET, Transform::IDENTITY);
	settle(&mut app);
	source(&mut app).slow_children = false;
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*PLANET, *CITY, *TOWER]);
	assert!(!app.world().get::<ListReader>(reader).unwrap().ever_listed.contains(&*SURFACE));
}

// ============================ Diffs ============================

#[test]
fn only_diffs_that_were_applied_are_dropped() {
	let mut app = app();
	let reader = app.world_mut().spawn(Reader::default()).id();
	read(&mut app, reader, *TREE, DirtyState::UpToDate);
	settle(&mut app);
	let to = |x| SceneNodeDiff::Transform(at(x));
	source(&mut app).change(*TREE, to(151.0));
	app.update();
	let tick = app.world().resource::<StateTick>().current_tick();
	source(&mut app).change(*TREE, to(152.0));
	source(&mut app).diffs.push((*TREE, None));
	source(&mut app).change(*TREE, to(153.0));
	app.update();
	read(&mut app, reader, *TREE, DirtyState::Dirty { tick });
	settle(&mut app);
	let (dirty_state, tree) = stored(&mut app, *TREE).unwrap();
	assert_eq!((dirty_state, tree.unwrap().transform.translation.x), (DirtyState::Dirty { tick }, 152.0));
}

#[test]
fn diffs_are_passed_when_another_reader_cancels() {
	let mut app = app();
	let [reader, other] = [(); 2].map(|_| app.world_mut().spawn(Reader::default()).id());
	read(&mut app, reader, *TREE, DirtyState::UpToDate);
	settle(&mut app);
	source(&mut app).change(*TREE, SceneNodeDiff::Transform(at(170.0)));
	app.update();
	read(&mut app, reader, *TREE, DirtyState::UpToDate);
	let param_id = read(&mut app, other, *TREE, DirtyState::UpToDate);
	cancel_read(&mut app, other, param_id);
	settle(&mut app);
	assert_eq!(stored(&mut app, *TREE).unwrap().0, DirtyState::UpToDate);
}

#[test]
fn readers_do_not_disturb_each_other() {
	let mut app = app();
	let [reader, other] = [(); 2].map(|_| app.world_mut().spawn(Reader::default()).id());
	read(&mut app, reader, *TREE, DirtyState::UpToDate);
	settle(&mut app);
	source(&mut app).diffs.push((*TREE, None));
	settle(&mut app);
	let param_id = read(&mut app, other, *TREE, DirtyState::UpToDate);
	cancel_read(&mut app, other, param_id);
	source(&mut app).diffs.push((*TREE, None));
	settle(&mut app);
	assert_eq!(app.world().get::<Reader>(reader).unwrap().dirtied, 2);
}
