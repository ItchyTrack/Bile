use bevy::{
	camera_controller::free_camera::{FreeCamera, FreeCameraPlugin},
	prelude::*,
};
use bile_region_loader::{RegionLoaderComponent, RegionLoaderPlugin};

mod grass;
mod heightmap;
mod lod_camera;
mod scenery;
mod terraform;
mod terrain;

#[derive(Component, Default)]
pub struct MainRendering;
pub type MainRenderingLoader = RegionLoaderComponent<MainRendering>;

fn main() {
	App::new()
		.add_plugins(DefaultPlugins)
		.add_plugins(FreeCameraPlugin)
		.add_plugins(bile::DefaultBilePlugins)
		.add_plugins(RegionLoaderPlugin::<MainRendering>::default())
		.add_plugins((heightmap::HeightmapPlugin, terrain::TerrainPlugin, grass::GrassPlugin, scenery::SceneryPlugin, lod_camera::LodCameraPlugin, terraform::TerraformPlugin))
		.insert_resource(ClearColor(Color::srgb(0.6, 0.75, 0.9)))
		.insert_resource(GlobalAmbientLight { brightness: 400.0, ..default() })
		.add_systems(Startup, scene.spawn())
		.run();
}

fn scene() -> impl SceneList {
	bsn_list! {
		DirectionalLight {
			illuminance: 8000.0,
		}
		~{Transform::from_xyz(1.0, 2.0, 0.5).looking_at(Vec3::ZERO, Vec3::Y)}
		--
		Camera3d
		lod_camera::LodCamera
		~{FreeCamera { walk_speed: 60.0, run_speed: 600.0, ..default() }}
		~{Projection::Perspective(PerspectiveProjection { far: 100_000.0, ..default() })}
		~{DistanceFog {
			color: Color::srgb(0.6, 0.75, 0.9),
			falloff: FogFalloff::Linear { start: 4000.0, end: 30000.0 },
			..default()
		}}
		~{Transform::from_xyz(0.0, 250.0, 0.0).looking_at(Vec3::new(400.0, 0.0, 400.0), Vec3::Y)}
	}
}
