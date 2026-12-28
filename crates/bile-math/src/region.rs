//! This module contains integer region box types.

use bevy_math::{IVec3, UVec3};
use serde::{Deserialize, Serialize};

/// Returned when a nonzero region is constructed with a zero-sized axis.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ZeroSizedRegionError;

impl std::fmt::Display for ZeroSizedRegionError {
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		formatter.write_str("region size must be nonzero on every axis")
	}
}

impl std::error::Error for ZeroSizedRegionError {}

/// A 3D integer region.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Region {
	min: IVec3,
	size: UVec3,
}

impl Region {
	/// Constructs a new [`Region`].
	pub const fn new(min: IVec3, size: UVec3) -> Self {
		Self { min, size }
	}

	/// Constructs a new [`Region`] up to but not containing `end`. Returns [`None`] if `end` is less than `min`.
	pub fn from_min_end(min: IVec3, end: IVec3) -> Option<Self> {
		min.cmple(end).all().then(|| Self { min, size: (end - min).as_uvec3() })
	}

	/// Constructs a new [`Region`] containing `max`. Returns [`None`] if `max` is less than `min`.
	pub fn from_min_max(min: IVec3, max: IVec3) -> Option<Self> {
		min.cmple(max).all().then(|| Self { min, size: (max - min).as_uvec3() + UVec3::ONE })
	}

	/// Constructs a new 1x1x1 [`Region`] around `pos`.
	pub const fn from_single(pos: IVec3) -> Self {
		Self { min: pos, size: UVec3::ONE }
	}

	/// Gets the min position.
	pub const fn min(self) -> IVec3 {
		self.min
	}

	/// Gets the position just past the max on all axes.
	pub fn end(self) -> IVec3 {
		self.min + self.size.as_ivec3()
	}

	/// Gets the size.
	pub const fn size(self) -> UVec3 {
		self.size
	}

	/// Gets the volume of the region.
	pub const fn volume(self) -> u32 {
		self.size.x * self.size.y * self.size.z
	}

	/// Gets the surface area of the region.
	// pub const fn area(self) -> u32 {
	// 	(self.size.x * self.size.y + self.size.y * self.size.z + self.size.z * self.size.x) * 2
	// }

	/// Checks if the region has no volume.
	pub const fn is_empty(self) -> bool {
		self.size.x == 0 || self.size.y == 0 || self.size.z == 0
	}

	/// Checks if `position` is in the region.
	pub fn contains(self, position: IVec3) -> bool {
		position.cmpge(self.min).all() && position.cmplt(self.end()).all()
	}

	/// Checks if the `other` region is fully contained inside this region.
	pub fn contains_region(self, other: impl Into<Self>) -> bool {
		let other = other.into();
		other.min.cmpge(self.min).all() && other.end().cmple(self.end()).all()
	}

	/// Checks if the other region intersects this region.
	pub fn intersects(self, other: impl Into<Self>) -> bool {
		let other = other.into();
		if self.is_empty() || other.is_empty() { return true; }
		self.min.cmplt(other.end()).all() && other.min.cmplt(self.end()).all()
	}

	/// Gets the maximum [`NonZeroRegion`] that is fully contained in both regions. If the regions do not intersect then [`None`] is returned.
	pub fn intersection(self, other: impl Into<Self>) -> Option<NonZeroRegion> {
		let other = other.into();
		let min = self.min.max(other.min);
		let end = self.end().min(other.end());
		NonZeroRegion::from_min_end(min, end)
	}

	/// Gets the minimum [`Region`] that contains both regions.
	pub fn union(self, other: impl Into<Self>) -> Self {
		let other = other.into();
		let min = self.min.min(other.min);
		let end = self.end().max(other.end());
		Region::from_min_end(min, end).expect("union of regions has non-negative size on every axis")
	}

	/// Shifts the region by `offset`.
	pub fn translated(self, offset: IVec3) -> Self {
		Self { min: self.min + offset, size: self.size }
	}
}

/// A 3D integer region that won't have a volume of zero.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "Region")]
pub struct NonZeroRegion {
	min: IVec3,
	size: UVec3,
}

impl NonZeroRegion {
	/// Constructs a new [`NonZeroRegion`].
	pub fn new(min: IVec3, size: UVec3) -> Option<Self> {
		size.cmpgt(UVec3::ZERO).all().then_some(Self { min, size })
	}

	/// Constructs a new [`NonZeroRegion`] up to but not containing `end`. Returns [`None`] if `end` is not greater than `min`.
	pub fn from_min_end(min: IVec3, end: IVec3) -> Option<Self> {
		min.cmplt(end).all().then(|| Self { min, size: (end - min).as_uvec3() })
	}

	/// Constructs a new [`NonZeroRegion`] containing `max`. Returns [`None`] if `max` is less than `min`.
	pub fn from_min_max(min: IVec3, max: IVec3) -> Option<Self> {
		min.cmple(max).all().then(|| Self { min, size: (max - min).as_uvec3() + UVec3::ONE })
	}

	/// Constructs a new 1x1x1 [`NonZeroRegion`] around `pos`.
	pub const fn from_single(pos: IVec3) -> Self {
		Self { min: pos, size: UVec3::ONE }
	}

	/// Gets the min position.
	pub const fn min(self) -> IVec3 {
		self.min
	}

	/// Gets the max position.
	pub fn max(self) -> IVec3 {
		self.end() - IVec3::ONE
	}

	/// Gets the position just past the max on all axes.
	pub fn end(self) -> IVec3 {
		self.min + self.size.as_ivec3()
	}

	/// Gets the size.
	pub const fn size(self) -> UVec3 {
		self.size
	}

	/// Gets the volume of the region.
	pub const fn volume(self) -> u32 {
		self.size.x * self.size.y * self.size.z
	}

	/// Gets the surface area of the region.
	// pub const fn area(self) -> u32 {
	// 	(self.size.x * self.size.y + self.size.y * self.size.z + self.size.z * self.size.x) * 2
	// }

	/// Checks if `position` is in the region.
	pub fn contains(self, position: IVec3) -> bool {
		Region::from(self).contains(position)
	}

	/// Checks if the `other` region is fully contained inside this region.
	pub fn contains_region(self, other: impl Into<Region>) -> bool {
		Region::from(self).contains_region(other)
	}

	/// Checks if the other region intersects this region.
	pub fn intersects(self, other: impl Into<Region>) -> bool {
		Region::from(self).intersects(other)
	}

	/// Gets the maximum [`NonZeroRegion`] that is fully contained in both regions. If the regions do not intersect then [`None`] is returned.
	pub fn intersection(self, other: impl Into<Region>) -> Option<Self> {
		Region::from(self).intersection(other)
	}

	/// Gets the minimum [`NonZeroRegion`] that contains both regions.
	pub fn union(self, other: impl Into<Region>) -> Self {
		let region = Region::from(self).union(other);
		Self::try_from(region).expect("union with a nonzero region has positive size on every axis")
	}

	/// Shifts the region by `offset`.
	pub fn translated(self, offset: IVec3) -> Self {
		Self { min: self.min + offset, size: self.size }
	}
}

impl TryFrom<Region> for NonZeroRegion {
	type Error = ZeroSizedRegionError;

	fn try_from(region: Region) -> Result<Self, Self::Error> {
		Self::new(region.min, region.size).ok_or(ZeroSizedRegionError)
	}
}

impl From<NonZeroRegion> for Region {
	fn from(region: NonZeroRegion) -> Self {
		Self { min: region.min, size: region.size }
	}
}
