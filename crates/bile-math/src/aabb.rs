//! This module contains helpers for using AABBs.

use bevy::math::{Vec3, Mat3};
use bevy::transform::components::Transform;

/// Gets all the corners of an AABB from `low` to `high`.
pub fn aabb_corners(low: Vec3, high: Vec3) -> [Vec3; 8] {
	[
		Vec3::new(low.x, low.y, low.z),
		Vec3::new(high.x, low.y, low.z),
		Vec3::new(low.x, high.y, low.z),
		Vec3::new(low.x, low.y, high.z),
		Vec3::new(high.x, high.y, low.z),
		Vec3::new(high.x, low.y, high.z),
		Vec3::new(low.x, high.y, high.z),
		Vec3::new(high.x, high.y, high.z),
	]
}

/// Gets a AABB that fits anouther transformed an AABB.
pub fn aabb_of_transformed_aabb(transform: &Transform, low: Vec3, high: Vec3) -> (Vec3, Vec3) {
	let center = (low + high) * 0.5;
	let half = (high - low) * 0.5;

	let new_center = *transform * center;
	let r = Mat3::from_quat(transform.rotation);
	let scaled_half = half * transform.scale.abs();

	let new_half = r.x_axis.abs() * scaled_half.x + r.y_axis.abs() * scaled_half.y + r.z_axis.abs() * scaled_half.z;

	(new_center - new_half, new_center + new_half)
}
