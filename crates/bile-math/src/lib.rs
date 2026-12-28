#![doc = include_str!("../README.md")]
#![warn(missing_docs)]

pub mod aabb;
pub mod bvh;
pub mod region;

pub use aabb::{aabb_corners, aabb_of_transformed_aabb};
pub use bvh::{BVH, BVHInternal, BVHNode, BVHRaycastIterator};
pub use region::{NonZeroRegion, Region};
