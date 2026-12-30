use std::{collections::{HashMap, HashSet}, sync::Arc};

use bevy::prelude::*;
use bile_data::{
	BileNotifier,
	DirtyState,
	IdAllocator,
	IdMap,
	StateTick,
	cancel_range::CancelRange,
	simple::requester_api as simple_api,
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
	ids: IdAllocator<simple_api::RequesterParamId>,
	tiles: HashMap<TileKey, GroundTile>,
	by_param: IdMap<simple_api::RequesterParamId, TileKey>,
	pub dirtied: HashSet<TileKey>,
}

struct GroundTile {
	param_id: simple_api::RequesterParamId,
	requested: Option<DirtyState>,
	heights: Option<(Arc<Heights>, DirtyState)>,
}

impl ScenerySource {
	pub(super) fn pass_data(&mut self, passed: &[simple_api::PassDataArgs<Heightmap>]) {
		for &simple_api::PassDataArgs { param_id, dirty_state, ref data } in passed {
			let RockGround { tiles, by_param, .. } = &mut self.ground;
			let Some(tile) = by_param.get(param_id).and_then(|tile_key| tiles.get_mut(tile_key)) else { continue };
			tile.pass(data.clone(), dirty_state);
		}
	}

	pub(super) fn dirty_data(
		mut source: Single<&mut Self>, mut replies: Single<&mut simple_api::Dirtied<Heightmap>, With<Self>>, tick: Res<StateTick>,
	) {
		let dirtied_tick = tick.dirtied_tick();
		let dirtied = replies.drain(..);
		for simple_api::DirtyDataArgs { param_id, .. } in dirtied {
			let RockGround { tiles, by_param, dirtied, .. } = &mut source.ground;
			let Some(&tile_key) = by_param.get(param_id) else { continue };
			let Some(tile) = tiles.get_mut(&tile_key) else { continue };
			tile.requested = None; // the requested heights can be older than this, so they do not count anymore
			if let Some((_, dirty_state)) = &mut tile.heights { *dirty_state = (*dirty_state).min(DirtyState::Dirty(dirtied_tick)); }
			dirtied.insert(tile_key);
		}
	}

	pub(super) fn fail(&mut self, fails: &[simple_api::FailArgs]) {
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
	pub(super) fn request(&mut self, requests: &mut simple_api::Requests<Heightmap>, tile_key: TileKey, allowed_tick: DirtyState) {
		let tile = self.tiles.entry(tile_key).or_insert_with(|| {
			let param_id = self.ids.alloc();
			self.by_param.insert(param_id, tile_key);
			GroundTile { param_id, requested: None, heights: None }
		});
		if tile.requested >= Some(allowed_tick) || tile.heights.as_ref().is_some_and(|(_, dirty_state)| *dirty_state >= allowed_tick) {
			return;
		}
		requests.push(simple_api::RequestArgs { param_id: tile.param_id, params: tile_key, allowed_tick });
		tile.requested = Some(allowed_tick);
	}

	pub(super) fn heights(&self, tile_key: TileKey) -> Option<&(Arc<Heights>, DirtyState)> {
		self.tiles.get(&tile_key)?.heights.as_ref()
	}
}

pub(super) fn cancel_ground(source: Single<(&mut ScenerySource, &mut simple_api::Cancels<Heightmap>)>, mut bile_work: BileNotifier) {
	let (mut source, mut output) = source.into_inner();
	let used: HashSet<TileKey> = source.read_rocks().map(|(_, tile_key)| tile_key).collect();
	let ScenerySource { ground: RockGround { ids, tiles, by_param, .. }, .. } = &mut *source;
	tiles.retain(|tile_key, tile| {
		if used.contains(tile_key) { return true; }
		by_param.remove(tile.param_id);
		ids.free(tile.param_id);
		output.push(simple_api::CancelArgs { param_id: tile.param_id, range: CancelRange::ALL });
		bile_work.notify();
		false
	});
}

/// Requests heights again that were dirtied or failed, if a waiting rock needs them.
pub(super) fn restart_stale_ground(source: Single<(&mut ScenerySource, &mut simple_api::Requests<Heightmap>)>, mut bile_work: BileNotifier) {
	let (mut source, mut requests) = source.into_inner();
	let ScenerySource { ground, readers, waiting, .. } = &mut *source;
	let before = requests.len();
	for reader in waiting.iter().filter_map(|id| readers.get(id)) {
		let SceneryNode::Rock { cell, index } = reader.node else { continue };
		let Some(&allowed_tick) = reader.waiting.iter().max() else { continue };
		ground.request(&mut requests, rock_tile(cell, index), allowed_tick);
	}
	if requests.len() != before {
		bile_work.notify();
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use bile_data::setup::DirtiedTick;
	use bile_math::NonZeroRegion;

	#[test]
	fn requesting_fresher_heights_reuses_the_tile_subscription() {
		let tile = TileKey::new(NonZeroRegion::new(IVec3::ZERO, UVec3::ONE).unwrap(), 0);
		let mut ground = RockGround::default();
		let mut requests = simple_api::Requests::default();
		ground.request(&mut requests, tile, DirtyState::Dirty(DirtiedTick(1)));
		ground.request(&mut requests, tile, DirtyState::UpToDate);

		assert_eq!(requests.len(), 2);
		assert_eq!(requests[0].param_id, requests[1].param_id);
		assert_eq!(ground.by_param.len(), 1);
	}
}
