use bevy::prelude::*;
use bile_data::BileNotifier;
use bile_math::NonZeroRegion;
use bile_scene::{SceneLoader, SceneNodeId, SceneNodeRequest, SceneQuery, UnloadedNode, store::SceneStore};

use crate::{MainRendering, lod_camera::{LodCamera, LodCameraSettings}};
use super::generation::{CELL_SIZE, SceneryIds};

const PUSH_DISTANCE: f32 = 20.0;

pub(super) fn spawn_loader(mut commands: Commands) {
	commands.spawn((Name::new("SceneryLoader"), MainRendering, SceneLoader::default()));
}

pub(super) fn follow_camera(
	settings: Res<LodCameraSettings>,
	camera: Single<&GlobalTransform, With<LodCamera>>,
	mut loader: Single<&mut SceneLoader, With<MainRendering>>,
	mut bile_work: BileNotifier,
) {
	if settings.frozen { return; }
	let center = (camera.translation() / CELL_SIZE as f32).round().as_ivec3() * CELL_SIZE as i32;
	let request = |radius: u32, max_size| SceneNodeRequest {
		region: NonZeroRegion::new(center - radius as i32, UVec3::splat(radius * 2)).unwrap(),
		max_size,
	};
	let requests = vec![request(CELL_SIZE * 2, 0), request(CELL_SIZE * 8, CELL_SIZE * 2), request(CELL_SIZE * 32, CELL_SIZE * 8)];
	if loader.requests != requests {
		loader.requests = requests;
		bile_work.notify();
	}
}

pub(super) fn edit_scenery(
	keys: Res<ButtonInput<KeyCode>>,
	camera: Single<&GlobalTransform, With<LodCamera>>,
	scene: SceneQuery,
	ids: Res<SceneryIds>,
	nodes: Query<(&SceneNodeId, &Transform, Option<&ChildOf>), Without<UnloadedNode>>,
	transforms: Query<&GlobalTransform>,
	mut store: Single<&mut SceneStore>,
) {
	let (push, delete) = (keys.just_pressed(KeyCode::KeyR), keys.just_pressed(KeyCode::KeyX));
	if !push && !delete { return; }
	let mut looked_at = None;
	scene.raycast(camera.translation(), *camera.forward(), None, |hit| {
		let (&id, &transform, parent) = nodes.get(hit.entity).ok()?;
		ids.node(id)?;
		looked_at = Some((id, transform, parent.map(ChildOf::parent)));
		Some(hit.bounds_distance)
	});
	let Some((id, mut transform, parent)) = looked_at else { return };
	if delete {
		store.delete(id);
		return;
	}
	let push = camera.forward().with_y(0.0).normalize_or_zero() * PUSH_DISTANCE;
	let to_parent = parent.and_then(|parent| transforms.get(parent).ok()).map_or(Quat::IDENTITY, |parent| parent.rotation().inverse());
	transform.translation += to_parent * push;
	store.set_transform(id, transform);
}
