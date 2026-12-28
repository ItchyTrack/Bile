//! BVH building and quering.

use std::fmt::Debug;

use bevy::math::Vec3;

mod building;
mod query;

pub use query::BVHRaycastIterator;

/// The internals of a [`BVHNode`].
#[derive(Debug)]
pub enum BVHInternal {
	/// Contains [`BVHNode`]s at indices `sub1` and `sub2` in the nodes array.
	SubNodes {
		/// First child index.
		sub1: u16,
		/// Second child index.
		sub2: u16,
	},
	/// Contains items at indexes `[start, state + count)` in the items array.
	Leaf {
		/// First index of the child items.
		start: u16,
		/// Number of child items.
		count: u16,
	},
}


/// A node in the BVH.
#[derive(Debug)]
pub struct BVHNode {
	/// Minimum posisition in the AABB for this node.
	pub min_corner: Vec3,
	/// Maximum posisition in the AABB for this node.
	pub max_corner: Vec3,
	/// Discribes what is contained in this node.
	pub sub_nodes: BVHInternal,
}

/// BVH for region and ray queries.
#[derive(Debug)]
pub struct BVH<Index: Copy + Debug + PartialEq> {
	nodes: Vec<BVHNode>,
	items: Vec<(Index, (Vec3, Vec3))>,
}
