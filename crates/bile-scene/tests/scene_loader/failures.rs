//! What happens when the source can not provide nodes anymore.

use bevy::{ecs::system::RunSystemOnce, prelude::*};
use bile_data::{DirtyState, simple::api as simple_api};
use bile_scene::{SceneNodeData, SceneNodeDiff, SceneNodeId};

use crate::{setup::*, source::TestSource};

/// The source has nothing of the node anymore, also not what was requested before it was taken.
fn fail(app: &mut App, id: SceneNodeId) {
	let param_id = source(app).readers.remove(&id).and_then(|reader| reader.param_id);
	let given = source(app).passing.extract_if(.., |given| given.id == id).next();
	let param_id = param_id.or(given.map(|given| given.param_id)).unwrap();
	let entity = app.world_mut().query_filtered::<Entity, With<TestSource>>().single(app.world()).unwrap();
	app.world_mut().run_system_once(move |mut failer: simple_api::DataFailer<SceneNodeData>| {
		failer.fail(entity, &[simple_api::FailArgs { param_id, earliest: None }]);
	}).unwrap();
}

// ============================ Loaded nodes ============================

#[test]
fn nodes_stay_loaded_when_their_source_fails() {
	let mut app = app();
	load(&mut app, &[(150, 5, 0)]);
	let tree = node(&app, *TREE);
	hold_back(&mut app, *TREE);
	settle(&mut app);
	fail(&mut app, *TREE);
	settle(&mut app);
	assert_eq!((node(&app, *TREE), loaded(&mut app)), (tree, vec![*TREE]));
	// It is requested again, and the source has it now
	source(&mut app).slow.clear();
	source(&mut app).change(*TREE, SceneNodeDiff::Transform(at(152.0)));
	settle(&mut app);
	assert_eq!((node(&app, *TREE), x(&app, *TREE)), (tree, 152.0));
}

#[test]
fn nodes_are_requested_again_after_their_source_failed() {
	let mut app = app();
	source(&mut app).slow = [*TREE].into();
	assert_eq!(load(&mut app, &[(0, 200, 0)]), [*HOUSE, *DOOR]);
	fail(&mut app, *TREE);
	source(&mut app).slow.clear();
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*HOUSE, *DOOR, *TREE]);

	// Also by the store, for the bounds of the house
	store(&mut app).set_transform(*HOUSE, at(20.0));
	settle(&mut app);
	hold_back(&mut app, *DOOR);
	settle(&mut app);
	fail(&mut app, *DOOR);
	source(&mut app).slow.clear();
	source(&mut app).entries.get_mut(&*DOOR).unwrap().bounds = region(0, 70);
	settle(&mut app);
	assert_eq!(bounds(&app, *HOUSE), (0, 75));
}

// ============================ Taken nodes ============================

#[test]
fn nodes_are_edited_when_the_previous_owner_fails() {
	let mut app = app();
	load(&mut app, &[(0, 100, 0)]);
	hold_back(&mut app, *HOUSE);
	store(&mut app).set_transform(*HOUSE, at(50.0));
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	assert_eq!(x(&app, *HOUSE), 10.0);
	fail(&mut app, *HOUSE);
	settle(&mut app);
	assert_eq!((x(&app, *HOUSE), loaded(&mut app)), (50.0, vec![*HOUSE, *DOOR]));
	assert_eq!(stored(&mut app, *HOUSE).unwrap().0, DirtyState::UpToDate);
}

#[test]
fn nodes_are_edited_when_the_previous_owner_fails_after_they_were_unloaded() {
	let mut app = app();
	load(&mut app, &[(0, 100, 0)]);
	hold_back(&mut app, *HOUSE);
	store(&mut app).set_transform(*HOUSE, at(50.0));
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	assert_eq!(load(&mut app, &[]), []);
	fail(&mut app, *HOUSE);
	assert_eq!(load(&mut app, &[(0, 100, 0)]), [*HOUSE, *DOOR]);
	assert_eq!(x(&app, *HOUSE), 50.0);
}

#[test]
fn nodes_can_be_taken_again_when_the_previous_owner_fails() {
	let mut app = app();
	load(&mut app, &[(0, 100, 0)]);
	hold_back(&mut app, *HOUSE);
	store(&mut app).set_transform(*HOUSE, at(50.0));
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	give_back(&mut app, *HOUSE);
	app.update();
	fail(&mut app, *HOUSE);
	source(&mut app).slow.clear(); // it gets the node from the store, and can pass that
	settle(&mut app);
	assert_given(&mut app, &[*HOUSE]);
	assert_eq!((x(&app, *HOUSE), stored(&mut app, *HOUSE).unwrap().0), (50.0, DirtyState::UpToDate));
}

#[test]
fn nodes_are_not_inside_of_themselves_when_the_previous_owner_fails() {
	let pass = |app: &mut App, id| { source(app).slow.remove(&id); };
	for (passed, failed, house_x) in [(*HOUSE, *DOOR, 55.0), (*DOOR, *HOUSE, 10.0)] {
		for fails_first in [false, true] {
			let mut app = app();
			take_swapped_house_and_door(&mut app);
			if fails_first { fail(&mut app, failed) } else { pass(&mut app, passed) }
			settle(&mut app);
			if fails_first { pass(&mut app, passed) } else { fail(&mut app, failed) }
			settle(&mut app);
			assert_eq!(loaded(&mut app), [*HOUSE, *DOOR]);
			assert_eq!([*HOUSE, *DOOR].map(|id| world_x(&app, id)), [house_x, 50.0]);
			let house_parent = if failed == *DOOR { node(&app, *DOOR) } else { None };
			assert_eq!([*HOUSE, *DOOR].map(|id| parent(&app, id)), [house_parent, None]);
		}
	}
}
