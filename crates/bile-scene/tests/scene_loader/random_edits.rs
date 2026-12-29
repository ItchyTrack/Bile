//! Random edits and requests, compared with what the scene should be then.

use std::collections::HashMap;

use bevy::prelude::*;
use bile_data::{DirtyState, simple::api::RequesterParamId};
use bile_scene::{LoaderNodes, SceneNodeEntry, SceneNodeId, UnloadedNode};

use crate::{readers::{Reader, cancel_read, read}, setup::*};

#[test]
fn random_edits() {
	std::thread::scope(|scope| {
		for seed in 1..=30 { scope.spawn(move || edit_randomly(seed)); }
	});
}

fn edit_randomly(seed: u64) {
	let mut random = Random(seed.wrapping_mul(0x9E3779B97F4A7C15));
	let mut app = app();
	let mut expected = ExpectedScene(source(&mut app).entries.iter().filter(|(_, entry)| !entry.unloaded).map(|(&id, &entry)| (id, entry)).collect());
	let reader = app.world_mut().spawn(Reader::default()).id();
	let mut read_params: HashMap<SceneNodeId, RequesterParamId> = HashMap::new();
	let mut other_loaders: Vec<(Entity, Request)> = Vec::new();
	for step in 0..25 {
		edit(&mut app, &mut expected, &mut random);
		source(&mut app).slow.clear();
		for _ in 0..random.below(3) { hold_back(&mut app, random.node()); }
		if random.below(3) == 0 {
			let id = random.node();
			read_params.insert(id, read(&mut app, reader, id, DirtyState::UpToDate));
		} else if random.below(3) == 0 {
			for (_, param_id) in read_params.drain() { cancel_read(&mut app, reader, param_id); }
		}
		if random.below(3) == 0 { continue; }

		let mut requests: Vec<Request> = (0..step % 4).map(|_| random.request()).collect();
		request(&mut app, &requests);
		if step % 3 == 0 {
			let request = random.request();
			other_loaders.push((spawn_other_loader(&mut app, request), request));
		} else if random.below(3) == 0 && let Some((loader, _)) = other_loaders.pop() {
			app.world_mut().despawn(loader);
		}
		requests.extend(other_loaders.iter().map(|&(_, request)| request));
		for _ in 0..random.below(4) { app.update(); }
		if random.below(2) == 0 { continue; }

		source(&mut app).slow.clear();
		for _ in 0..80 { app.update(); }
		let context = format!("seed {seed}, step {step}");
		assert_loaded(&mut app, &expected, &requests, &context);
		assert_read(&mut app, &expected, read_params.keys().copied(), &context);
	}
	assert!(source(&mut app).lost.keys().all(|id| nodes().contains(id)));
}

fn edit(app: &mut App, expected: &mut ExpectedScene, random: &mut Random) {
	let id = random.node();
	let transform = at(random.below(1200) as f32);
	match random.below(10) {
		0..5 => {
			store(app).set_transform(id, transform);
			if expected.has(id) { expected.0.get_mut(&id).unwrap().transform = transform; }
		}
		5..9 => {
			let parent = [None, Some(random.node())][random.below(2)];
			store(app).change_parent(id, parent, transform);
			if expected.has(id) && parent.is_none_or(|parent| expected.has(parent) && !expected.with_ancestors(parent).any(|ancestor| ancestor == id)) {
				let entry = expected.0.get_mut(&id).unwrap();
				(entry.parent, entry.transform) = (parent, transform);
			}
		}
		_ => {
			store(app).delete(id);
			if expected.has(id) { expected.0.remove(&id); }
		}
	}
}

/// The nodes that are not unloaded.
fn nodes() -> [SceneNodeId; 7] {
	[*HOUSE, *DOOR, *TREE, *PLANET, *CITY, *TOWER, *LAKE]
}

struct Random(u64);

impl Random {
	fn below(&mut self, max: u64) -> usize {
		self.0 ^= self.0 << 13;
		self.0 ^= self.0 >> 7;
		self.0 ^= self.0 << 17;
		(self.0 % max) as usize
	}

	fn node(&mut self) -> SceneNodeId {
		nodes()[self.below(7)]
	}

	fn request(&mut self) -> Request {
		(self.below(1300) as i32, 1 + self.below(400) as u32, [0, 0, 20, 45, 200][self.below(5)])
	}
}

// ============================ Expected Scene ============================

/// The nodes that were not deleted. They can still be in a deleted one, then they are gone too.
struct ExpectedScene(HashMap<SceneNodeId, SceneNodeEntry>);

impl ExpectedScene {
	/// The last one is not in the scene if it was deleted.
	fn with_ancestors(&self, id: SceneNodeId) -> impl Iterator<Item = SceneNodeId> {
		std::iter::successors(Some(id), |id| self.0.get(id)?.parent)
	}

	fn has(&self, id: SceneNodeId) -> bool {
		self.with_ancestors(id).all(|id| self.0.contains_key(&id))
	}

	/// From where to where the nodes are in the world, with what is in them.
	fn ranges(&self) -> HashMap<SceneNodeId, (i32, i32)> {
		let mut ranges: HashMap<SceneNodeId, (i32, i32)> = HashMap::new();
		for (&id, entry) in self.0.iter().filter(|&(&id, _)| self.has(id)) {
			let start = self.with_ancestors(id).map(|id| self.0[&id].transform.translation.x).sum::<f32>() as i32;
			let end = start + entry.bounds.size().x as i32;
			for id in self.with_ancestors(id) {
				let range = ranges.entry(id).or_insert((start, end));
				*range = (range.0.min(start), range.1.max(end));
			}
		}
		ranges
	}
}

/// All the requested nodes are loaded, or in an unloaded node that is not too large. Nothing else is loaded.
fn assert_loaded(app: &mut App, expected: &ExpectedScene, requests: &[Request], context: &str) {
	let ranges = expected.ranges();
	let overlaps = |(start, end): (i32, i32), &(x, size, _): &Request| start < x + size as i32 && end > x;
	let mut unloaded = Vec::new();
	for id in loaded(app) {
		let (x_in_world, bounds) = (world_x(app, id) as i32, bounds(app, id));
		let range = (x_in_world + bounds.0, x_in_world + bounds.1);
		assert!(requests.iter().any(|request| overlaps(range, request)), "{context}: {id:?} is not needed");
		let entity = node(app, id).unwrap();
		if app.world().get::<UnloadedNode>(entity).is_some() {
			assert!(requests.iter().all(|request| !overlaps(range, request) || (range.1 - range.0) as u32 <= request.2), "{context}: {id:?} is too large");
			assert!(app.world().get::<Children>(entity).is_none(), "{context}: {id:?} has children");
			unloaded.push(range);
			continue;
		}
		let entry = expected.0.get(&id).unwrap_or_else(|| panic!("{context}: {id:?} was deleted"));
		let expected_parent = entry.parent.map(|parent| node(app, parent).unwrap());
		assert_eq!((parent(app, id), x(app, id)), (expected_parent, entry.transform.translation.x), "{context}: {id:?}");
		assert!(range.0 <= ranges[&id].0 && range.1 >= ranges[&id].1, "{context}: {id:?} has {range:?} instead of {:?}", ranges[&id]);
		let dirty_state = stored(app, id).map(|(dirty_state, _)| dirty_state);
		assert_eq!(dirty_state, Some(DirtyState::UpToDate), "{context}: {id:?}");
	}
	for (id, &range) in &ranges {
		let is_unloaded = unloaded.iter().any(|unloaded| unloaded.0 <= range.0 && unloaded.1 >= range.1);
		assert!(node(app, *id).is_some() || is_unloaded || !requests.iter().any(|request| overlaps(range, request)), "{context}: {id:?} is missing");
	}

	let mut of_loaders: Vec<SceneNodeId> = app.world_mut().query::<&LoaderNodes>().iter(app.world()).flat_map(LoaderNodes::iter).collect();
	of_loaders.sort();
	of_loaders.dedup();
	assert_eq!(of_loaders, loaded(app), "{context}");
}

/// What is requested by the reader is stored, and is right if it is up to date.
fn assert_read(app: &mut App, expected: &ExpectedScene, read: impl Iterator<Item = SceneNodeId>, context: &str) {
	for id in read.filter(|&id| expected.has(id)) {
		let (dirty_state, entry) = stored(app, id).unwrap_or_else(|| panic!("{context}: {id:?} is requested"));
		let placed = |entry: SceneNodeEntry| (entry.parent, entry.transform);
		assert!(dirty_state != DirtyState::UpToDate || entry.map(placed) == Some(placed(expected.0[&id])), "{context}: {id:?} is {entry:?}");
	}
}
