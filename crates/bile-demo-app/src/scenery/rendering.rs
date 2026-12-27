use std::{collections::HashSet, f32::consts::{PI, TAU}};

use bevy::{ecs::system::lifetimeless::SResMut, mesh::VertexAttributeValues, prelude::*};
use bile_components::{ComponentData, Want, WantCommands};
use bile_data::{DataType, async_compute::{MainThread, Params, SimpleSender}};
use bile_scene::{LoaderNodes, NodeBounds, SceneNodeId, SceneNodeIndex, UnloadedNode};

use crate::{MainRendering, lod_camera::{LodCameraSettings, region_transform}};
use super::generation::{ISLAND_DEPTH, ISLAND_RADIUS, ROCK_RADII, SceneryIds, SceneryNode, hash, rock_radius};

/// The mesh of a [`SceneryNode`]. It stays the same when the node is edited, whichever source the node belongs to then.
pub(super) struct SceneryMesh;

impl DataType for SceneryMesh {
	type Params = SceneryNode;
	type Data = Option<Mesh3d>;
	type Diff = ();
}

impl ComponentData for SceneryMesh {
	type Component = Mesh3d;
}

pub(super) async fn build_scenery_mesh(node: Params<SceneryNode>, sender: SimpleSender<SceneryMesh>, meshes: MainThread<SResMut<Assets<Mesh>>>) {
	let mesh = match *node {
		SceneryNode::Rock { cell, index } => rock_mesh(rock_radius(index), cell, index as u32),
		SceneryNode::IslandRock { cell, index } => rock_mesh(ROCK_RADII[0], cell, 200 + index as u32),
		SceneryNode::Island { .. } => island_mesh(),
		SceneryNode::Cell { .. } | SceneryNode::IslandRocks { .. } => {
			sender.pass(None);
			return;
		}
	};
	meshes.run(move |mut meshes| sender.pass(Some(Mesh3d(meshes.add(mesh)))));
}

fn rock_mesh(radius: u32, cell: UVec2, salt: u32) -> Mesh {
	let mut mesh = Sphere::new(radius as f32).mesh().ico(2).unwrap();
	let phase = Vec3::new(hash(cell, salt * 3 + 1000), hash(cell, salt * 3 + 1001), hash(cell, salt * 3 + 1002)) * TAU;
	if let Some(VertexAttributeValues::Float32x3(positions)) = mesh.attribute_mut(Mesh::ATTRIBUTE_POSITION) {
		for position in positions {
			let direction = Vec3::from(*position) / radius as f32;
			let dents = (direction * 3.0 + phase).to_array().map(f32::sin).iter().sum::<f32>() / 3.0;
			*position = (direction * radius as f32 * (0.8 + dents * 0.2)).into();
		}
	}
	mesh.duplicate_vertices();
	mesh.compute_flat_normals();
	mesh
}

fn island_mesh() -> Mesh {
	let cone = Cone { radius: ISLAND_RADIUS as f32, height: ISLAND_DEPTH as f32 };
	cone.mesh().resolution(12).build().rotated_by(Quat::from_rotation_x(PI)).translated_by(Vec3::Y * ISLAND_DEPTH as f32 / -2.0)
}

/// Only the nodes that are loaded for rendering get a mesh, other loaders can have them without it.
pub(super) fn want_meshes(
	mut commands: Commands,
	index: Res<SceneNodeIndex>,
	ids: Res<SceneryIds>,
	loaders: Query<&LoaderNodes, With<MainRendering>>,
	ignored: Query<(), Or<(With<Want<SceneryMesh>>, With<UnloadedNode>)>>,
	wanting: Query<(Entity, &SceneNodeId), With<Want<SceneryMesh>>>,
) {
	let rendered: HashSet<SceneNodeId> = loaders.iter().flat_map(LoaderNodes::iter).filter(|&id| ids.node(id).is_some()).collect();
	for &id in &rendered {
		let Some(node) = ids.node(id) else { continue };
		let Some(entity) = index.entity(id).filter(|&entity| !ignored.contains(entity)) else { continue };
		commands.entity(entity).want::<SceneryMesh>(node);
	}
	for (entity, &id) in &wanting {
		if !rendered.contains(&id) { commands.entity(entity).unwant::<SceneryMesh>().remove::<MeshMaterial3d<StandardMaterial>>(); }
	}
}

#[derive(Resource)]
pub(super) struct SceneryMaterials {
	rock: Handle<StandardMaterial>,
	island: Handle<StandardMaterial>,
}

pub(super) fn add_materials(mut commands: Commands, mut materials: ResMut<Assets<StandardMaterial>>) {
	let mut material = |base_color| materials.add(StandardMaterial { base_color, perceptual_roughness: 1.0, ..default() });
	commands.insert_resource(SceneryMaterials { rock: material(Color::srgb(0.45, 0.43, 0.4)), island: material(Color::srgb(0.35, 0.5, 0.25)) });
}

pub(super) fn add_scenery_materials(mut commands: Commands, materials: Res<SceneryMaterials>, ids: Res<SceneryIds>, nodes: Query<(Entity, &SceneNodeId), (With<Want<SceneryMesh>>, Added<Mesh3d>)>) {
	for (entity, &id) in &nodes {
		let is_island = matches!(ids.node(id), Some(SceneryNode::Island { .. }));
		commands.entity(entity).insert(MeshMaterial3d(if is_island { materials.island.clone() } else { materials.rock.clone() }));
	}
}

pub(super) fn draw_unloaded_nodes(settings: Res<LodCameraSettings>, nodes: Query<(&GlobalTransform, &NodeBounds), With<UnloadedNode>>, mut gizmos: Gizmos) {
	if !settings.show_regions { return; }
	for (transform, bounds) in &nodes {
		gizmos.cube(*transform * region_transform(bounds.region().into()), Color::srgb(1.0, 0.6, 0.2));
	}
}
