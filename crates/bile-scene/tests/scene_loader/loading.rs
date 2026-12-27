//! What the loaders request is shown in the world, and follows the source.

use bevy::prelude::*;
use bile_components::{AddComponentData, ComponentData, WantCommands};
use bile_data::{DataType, DirtyState, async_compute::{BileAddAsyncComputeSimple, Params, SimpleSender}};
use bile_scene::{LoaderNodes, NodeBounds, SceneLoader, SceneNodeDiff, SceneNodeId, UnloadedNode};

use crate::setup::*;

#[test]
fn nothing_unloaded_is_too_large_for_any_request() {
	let mut app = app();
	assert_eq!(load(&mut app, &[]), []);
	assert_eq!(load(&mut app, &[(0, 50, 200)]), [*WORLD]);
	assert!(app.world().get::<UnloadedNode>(node(&app, *WORLD).unwrap()).is_some());
	assert_eq!(load(&mut app, &[(0, 50, 199)]), [*WEST]);
	// The first request gets smaller nodes too when the second one splits the world
	assert_eq!(load(&mut app, &[(0, 200, 200), (0, 5, 100)]), [*WEST, *EAST]);
	assert_eq!(load(&mut app, &[(0, 200, 200), (0, 50, 0)]), [*EAST, *HOUSE, *DOOR]);
	assert_eq!(load(&mut app, &[(0, 200, 0)]), [*HOUSE, *DOOR, *TREE]);
	assert_eq!(load(&mut app, &[(0, 200, 200)]), [*WORLD]);
	assert_eq!(load(&mut app, &[]), []);
}

#[test]
fn nodes_are_in_their_parents() {
	let mut app = app();
	assert_eq!(load(&mut app, &[(30, 5, 0)]), [*HOUSE, *DOOR]);
	assert_eq!(parent(&app, *DOOR), node(&app, *HOUSE));
	let house = node(&app, *HOUSE);
	// A region that moved is another request, the nodes that are in both stay
	assert_eq!(load(&mut app, &[(5, 10, 0)]), [*HOUSE]);
	assert_eq!(node(&app, *HOUSE), house);
}

#[test]
fn particular_nodes_are_loaded() {
	let mut app = app();
	request_nodes(&mut app, &[*TOWER]);
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*PLANET, *CITY, *TOWER]);
	store(&mut app).set_transform(*TOWER, at(400.0));
	assert_eq!(load(&mut app, &[(150, 5, 0)]), [*TREE, *PLANET, *CITY, *TOWER]);
	assert_eq!(world_x(&app, *TOWER), 1400.0);
	request_nodes(&mut app, &[]);
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*TREE]);
}

#[test]
fn unloads_when_only_the_loader_is_removed() {
	let mut app = app();
	let loader = spawn_other_loader(&mut app, (0, 200, 0));
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*HOUSE, *DOOR, *TREE]);
	app.world_mut().entity_mut(loader).remove::<SceneLoader>();
	settle(&mut app);
	assert_eq!(loaded(&mut app), []);
	assert!(!source(&mut app).readers.contains_key(&*TREE) && source(&mut app).lists.is_empty());
}

// ============================ Changes of the source ============================

#[test]
fn source_changes_nodes() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	let door = node(&app, *DOOR);
	let bounds = region(0, 7);
	let mut changed = source(&mut app);
	changed.change(*TREE, SceneNodeDiff::Bounds(bounds));
	changed.change(*DOOR, SceneNodeDiff::Parent(Some(*TREE)));
	changed.children.insert(*TREE, vec![*DOOR]);
	changed.entries.remove(&*HOUSE);
	changed.diffs.push((*HOUSE, None));
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*DOOR, *TREE]);
	assert_eq!((node(&app, *DOOR), parent(&app, *DOOR)), (door, node(&app, *TREE)));
	assert_eq!(app.world().get::<NodeBounds>(node(&app, *TREE).unwrap()).unwrap().region(), bounds);
	// The storage is up to date again, so it does not keep the diffs
	let (dirty_state, tree) = stored(&mut app, *TREE).unwrap();
	assert_eq!((dirty_state, tree.unwrap().bounds), (DirtyState::UpToDate, bounds));
}

#[test]
fn stays_where_it_is_until_the_new_parent_is_there() {
	let mut app = app();
	load(&mut app, &[(0, 100, 0)]);
	let nodes = [*HOUSE, *DOOR].map(|id| node(&app, id));
	let mut changed = source(&mut app);
	changed.slow = [*TREE].into();
	changed.change(*DOOR, SceneNodeDiff::Parent(Some(*TREE)));
	changed.entries.get_mut(&*WEST).unwrap().bounds = region(0, 200);
	changed.children.insert(*WEST, vec![*TREE]);
	changed.children.insert(*EAST, vec![]);
	changed.children.insert(*TREE, vec![*DOOR]);
	changed.change(*TREE, SceneNodeDiff::Transform(at(50.0)));
	changed.entries.remove(&*HOUSE);
	changed.diffs.push((*HOUSE, None));
	for _ in 0..30 {
		app.update();
		assert_eq!([*HOUSE, *DOOR].map(|id| node(&app, id)), nodes);
		assert_eq!(parent(&app, *DOOR), node(&app, *HOUSE));
	}
	source(&mut app).slow.clear();
	settle(&mut app);
	assert_eq!((loaded(&mut app), node(&app, *DOOR), parent(&app, *DOOR)), (vec![*DOOR, *TREE], nodes[1], node(&app, *TREE)));
}

#[test]
fn unloaded_nodes_shrink_when_what_was_in_them_is_loaded() {
	let mut app = app();
	assert_eq!(load(&mut app, &[(1000, 60, 40)]), [*PLANET, *SURFACE]);
	let mut changed = source(&mut app);
	changed.slow = [*LAKE].into();
	changed.children.insert(*PLANET, vec![*SURFACE, *LAKE]);
	changed.change(*SURFACE, SceneNodeDiff::Bounds(region(0, 20)));
	for _ in 0..30 {
		app.update();
		assert_eq!((bounds(&app, *SURFACE), node(&app, *LAKE)), ((0, 40), None));
	}
	source(&mut app).slow.clear();
	settle(&mut app);
	assert_eq!((bounds(&app, *SURFACE), loaded(&mut app)), ((0, 20), vec![*PLANET, *SURFACE, *LAKE]));
}

#[test]
fn listed_nodes_can_be_gone_before_they_are_requested() {
	for updates in 0..6 {
		let mut app = app();
		store(&mut app).set_transform(*HOUSE, at(-100.0));
		store(&mut app).set_transform(*PLANET, at(1010.0));
		settle(&mut app);
		request(&mut app, &[(-100, 10, 30)]);
		for _ in 0..updates { app.update(); }
		store(&mut app).set_transform(*HOUSE, at(60.0));
		store(&mut app).set_transform(*PLANET, at(-100.0));
		settle(&mut app);
		assert_eq!(loaded(&mut app), [*PLANET, *CITY, *TOWER], "{updates}");
	}
}

// ============================ Slow nodes ============================

#[test]
fn never_a_hole_while_loading() {
	let mut app = app();
	load(&mut app, &[(0, 200, 200)]);
	source(&mut app).slow = [*HOUSE].into();
	request(&mut app, &[(0, 200, 0)]);
	for _ in 0..30 {
		app.update();
		assert!(node(&app, *WORLD).is_some() && node(&app, *DOOR).is_none());
	}
	source(&mut app).slow.clear();
	for _ in 0..30 {
		app.update();
		assert!(node(&app, *WORLD).is_some() || [*HOUSE, *DOOR, *TREE].iter().all(|&id| node(&app, id).is_some()));
	}
	assert_eq!(loaded(&mut app), [*HOUSE, *DOOR, *TREE]);
}

#[test]
fn loads_while_moving_all_the_time() {
	let mut app = app();
	for step in 0..40 {
		request(&mut app, &[(step, 5, 0)]);
		app.update();
	}
	assert_eq!(loaded(&mut app), [*HOUSE, *DOOR]);

	// Does not wait for something slow that nothing wants anymore
	source(&mut app).slow = [*TREE].into();
	assert_eq!(load(&mut app, &[(150, 5, 0)]), [*HOUSE, *DOOR]);
	assert_eq!(load(&mut app, &[(20, 5, 0)]), [*HOUSE, *DOOR]);
	load(&mut app, &[(150, 5, 0)]);
	assert_eq!(load(&mut app, &[(50, 5, 0)]), []);
	load(&mut app, &[(150, 5, 0)]);
	assert_eq!(load(&mut app, &[]), []);

	// Also not for what another loader waits for
	load(&mut app, &[(150, 5, 0)]);
	let loader = spawn_other_loader(&mut app, (1050, 5, 0));
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*PLANET]);
	app.world_mut().get_mut::<SceneLoader>(loader).unwrap().requests.clear();
	settle(&mut app);
	assert_eq!(loaded(&mut app), []);
}

#[test]
fn another_loader_only_holds_up_its_own_nodes() {
	let mut app = app();
	load(&mut app, &[(0, 200, 0)]);
	source(&mut app).slow = [*LAKE].into();
	spawn_other_loader(&mut app, (1000, 60, 0));
	settle(&mut app);
	source(&mut app).change(*TREE, SceneNodeDiff::Bounds(region(0, 3)));
	settle(&mut app);
	assert_eq!(bounds(&app, *TREE), (0, 3));
}

#[test]
fn particular_nodes_do_not_hold_up_what_is_listed() {
	let mut app = app();
	request_nodes(&mut app, &[*WEST]);
	settle(&mut app);
	let mut changed = source(&mut app);
	changed.slow.insert(*TREE);
	changed.change(*WEST, SceneNodeDiff::Unloaded(false));
	changed.change(*HOUSE, SceneNodeDiff::Parent(Some(*WEST)));
	request_nodes(&mut app, &[*WEST, *TREE]);
	spawn_other_loader(&mut app, (0, 50, 0));
	settle(&mut app);
	assert_eq!((parent(&app, *HOUSE), node(&app, *TREE)), (node(&app, *WEST), None));
}

// ============================ More data for the nodes ============================

struct Mass;

#[derive(Component, Clone, Debug, PartialEq)]
struct MassComponent(SceneNodeId);

impl DataType for Mass {
	type Params = SceneNodeId;
	type Data = Option<MassComponent>;
	type Diff = ();
}

impl ComponentData for Mass {
	type Component = MassComponent;
}

async fn compute_mass(id: Params<SceneNodeId>, sender: SimpleSender<Mass>) {
	sender.pass(Some(MassComponent(*id)));
}

#[test]
fn only_nodes_of_the_loader_that_wants_it_get_more_data() {
	let mut app = app();
	app.add_component_data::<Mass>().compute_simple::<Mass>().run(compute_mass);
	load(&mut app, &[(0, 200, 0)]);
	let loader = spawn_other_loader(&mut app, (0, 100, 0));
	settle(&mut app);
	let nodes = |app: &App, loader| {
		let mut nodes: Vec<_> = app.world().get::<LoaderNodes>(loader).unwrap().iter().collect();
		nodes.sort();
		nodes
	};
	assert_eq!((nodes(&app, loader), loaded(&mut app)), (vec![*HOUSE, *DOOR], vec![*HOUSE, *DOOR, *TREE]));
	for id in nodes(&app, loader) {
		let entity = node(&app, id).unwrap();
		app.world_mut().commands().entity(entity).want::<Mass>(id);
	}
	for _ in 0..100 {
		app.update();
		std::thread::sleep(std::time::Duration::from_millis(1));
	}
	let mass = |app: &App, id| app.world().get::<MassComponent>(node(app, id).unwrap()).cloned();
	assert_eq!([*HOUSE, *DOOR, *TREE].map(|id| mass(&app, id)), [Some(MassComponent(*HOUSE)), Some(MassComponent(*DOOR)), None]);
	app.world_mut().despawn(loader);
	settle(&mut app);
	assert_eq!(loaded(&mut app), [*HOUSE, *DOOR, *TREE]);
}
