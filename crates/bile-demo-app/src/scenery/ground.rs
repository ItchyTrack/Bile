use std::{collections::{HashMap, HashSet}, sync::Arc};

use bevy::prelude::*;
use bile_data::{
	DirtyState,
	IdMap,
	ParamId,
	cancel_range::CancelRange,
	setup::DirtiedTick,
	simple::api::{self as simple_api, Requester},
};
use bile_tiles::TileKey;

use super::{
	generation::{SceneryNode, rock_tile},
	source::ScenerySource,
};
use crate::heightmap::{Heightmap, Heights};

/// The [`Heightmap`] tiles under the requested rocks.
#[derive(Default)]
pub(super) struct RockGround {
	tiles: HashMap<TileKey, GroundTile>,
	by_param: IdMap<ParamId, TileKey>,
	pub dirtied: HashMap<TileKey, DirtiedTick>, // the dirtied tiles with their first dirtied tick, until dirty_rocks dirties the rocks on them
}

struct GroundTile {
	param_id: ParamId,
	requested: Option<DirtyState>,
	heights: Option<(Arc<Heights>, DirtyState)>,
}

impl ScenerySource {
	pub(super) fn receive(&mut self, replies: &mut bile_data::simple::api::Replies<Heightmap>) {
		self.pass_data(&replies.passed);
		replies.passed.clear();
		if !replies.failed.is_empty() {
			self.fail(&replies.failed);
		}
		replies.failed.clear();
		self.dirty_data(&replies.dirtied);
		replies.dirtied.clear();
	}

	fn pass_data(&mut self, passed: &[simple_api::PassDataArgs<Heightmap>]) {
		for &simple_api::PassDataArgs { param_id, dirty_state, ref data } in passed {
			let RockGround { tiles, by_param, .. } = &mut self.ground;
			let Some(tile) = by_param.get(param_id).and_then(|tile_key| tiles.get_mut(tile_key)) else { continue };
			tile.pass(data.clone(), dirty_state);
		}
	}

	fn dirty_data(&mut self, dirtied: &[simple_api::DirtyDataArgs<Heightmap>]) {
		for &simple_api::DirtyDataArgs { param_id, dirtied_tick, .. } in dirtied {
			let RockGround { tiles, by_param, dirtied } = &mut self.ground;
			let Some(&tile_key) = by_param.get(param_id) else { continue };
			let Some(tile) = tiles.get_mut(&tile_key) else { continue };
			tile.requested = None; // the requested heights can be older than this, so they do not count anymore
			if let Some((_, dirty_state)) = &mut tile.heights { *dirty_state = (*dirty_state).min(DirtyState::Dirty(dirtied_tick)); }
			dirtied.entry(tile_key).and_modify(|tick| *tick = dirtied_tick.min(*tick)).or_insert(dirtied_tick);
		}
	}

	fn fail(&mut self, fails: &[simple_api::FailArgs]) {
		for &simple_api::FailArgs { param_id, .. } in fails {
			let RockGround { tiles, by_param, .. } = &mut self.ground;
			let Some(tile) = by_param.get(param_id).and_then(|tile_key| tiles.get_mut(tile_key)) else { continue };
			tile.requested = None; // restart_stale_ground requests it again if a rock still waits for it
		}
	}
}

impl GroundTile {
	fn pass(&mut self, heights: Arc<Heights>, dirty_state: DirtyState) {
		self.requested.take_if(|requested| *requested <= dirty_state);
		self.heights = Some((heights, dirty_state));
	}
}

impl RockGround {
	pub(super) fn request(&mut self, requester: &mut Requester<Heightmap>, source: Entity, tile_key: TileKey, allowed_tick: DirtyState) {
		let has = |tile: &GroundTile| {
			tile.requested >= Some(allowed_tick) || tile.heights.as_ref().is_some_and(|(_, dirty_state)| *dirty_state >= allowed_tick)
		};
		if self.tiles.get(&tile_key).is_some_and(has) {
			return;
		}
		for param_id in requester.request(source, &[simple_api::StorageRequestArgs { params: &tile_key, allowed_tick }]) {
			self.by_param.insert(param_id, tile_key);
			let tile = self.tiles.entry(tile_key).or_insert(GroundTile { param_id, requested: None, heights: None });
			(tile.param_id, tile.requested) = (param_id, Some(allowed_tick));
		}
	}

	pub(super) fn heights(&self, tile_key: TileKey) -> Option<&(Arc<Heights>, DirtyState)> {
		self.tiles.get(&tile_key)?.heights.as_ref()
	}
}

pub(super) fn cancel_ground(mut source: Single<&mut ScenerySource>, mut requester: Requester<Heightmap>) {
	let used: HashSet<TileKey> = source.read_rocks().map(|(_, tile_key)| tile_key).collect();
	let ScenerySource { self_entity, ground: RockGround { tiles, by_param, .. }, .. } = &mut **source;
	let mut cancels = Vec::new();
	tiles.retain(|tile_key, tile| {
		if used.contains(tile_key) { return true; }
		by_param.remove(tile.param_id);
		cancels.push(simple_api::CancelArgs { param_id: tile.param_id, range: CancelRange::ALL });
		false
	});
	if !cancels.is_empty() { requester.cancel(*self_entity, &cancels); }
}

/// Requests heights again that were dirtied or failed, if a waiting rock needs them.
pub(super) fn restart_stale_ground(mut source: Single<&mut ScenerySource>, mut requester: Requester<Heightmap>) {
	let ScenerySource { self_entity, ground, readers, waiting, .. } = &mut **source;
	for reader in waiting.iter().filter_map(|id| readers.get(id)) {
		let SceneryNode::Rock { cell, index } = reader.node else { continue };
		let Some(&allowed_tick) = reader.waiting.iter().max() else { continue };
		ground.request(&mut requester, *self_entity, rock_tile(cell, index), allowed_tick);
	}
}
