//! Each requester owns its requests and replies. Each fulfiller writes one cost per
//! shared cost request, then drains the work selected for it by storage.
use super::{PassDataSet, PropagateDirtySet, diff};
use crate::{
	DataType,
	DirtyState,
	IdMap,
	ParamId,
	ParamIdAllocator,
	PassDataSchedule,
	PropagateDirtySchedule,
	cancel_range::CancelRange,
	setup::DirtiedTick,
};
use bevy::{ecs::system::SystemParam, prelude::*};
use smallvec::SmallVec;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CancelArgs {
	pub param_id: ParamId,
	pub range: CancelRange,
}

pub struct StorageRequestArgs<'a, DT: DataType> {
	pub params: &'a DT::Params,
	pub allowed_tick: DirtyState,
}

/// Invalidations always apply to the current state tick.
pub struct DirtyDataArgs<DT: DataType> {
	pub param_id: ParamId,
	pub diff: Option<DT::Diff>,
}

pub struct CostArgs<DT: DataType> {
	pub param_id: ParamId,
	pub params: DT::Params,
	pub allowed_tick: DirtyState,
}

#[derive(Component)]
pub struct Requests<DT: DataType> {
	ids: ParamIdAllocator<DT::Params>,
	mapped: IdMap<ParamId, ParamId>,
	requests: Vec<(ParamId, DirtyState)>,
	cancels: Vec<CancelArgs>,
}

impl<DT: DataType> Default for Requests<DT> {
	fn default() -> Self { Self { ids: default(), mapped: default(), requests: default(), cancels: default() } }
}

impl<DT: DataType> Requests<DT> {
	pub fn id(&self, params: &DT::Params) -> Option<ParamId> { self.ids.id(params) }
	pub fn is_empty(&self) -> bool { self.requests.is_empty() && self.cancels.is_empty() }

	pub fn request(&mut self, request: StorageRequestArgs<DT>) -> ParamId {
		let (param_id, _) = self.ids.allocate(request.params);
		self.requests.push((param_id, request.allowed_tick));
		param_id
	}

	/// Cancel previously submitted work. Requesters omit work withdrawn before submission.
	pub fn cancel(&mut self, cancels: &[CancelArgs]) {
		for &CancelArgs { param_id, range } in cancels {
			let mapped = if range.is_all() {
				self.ids.remove(param_id);
				self.mapped.remove(param_id)
			} else {
				self.mapped.get(param_id).copied()
			};
			if let Some(param_id) = mapped {
				self.cancels.push(CancelArgs { param_id, range });
			}
		}
	}
}

/// Keep cancellations from despawned requesters without scanning all stored parameters.
#[derive(Resource)]
pub struct Removed<DT: DataType>(Vec<(Entity, CancelArgs)>, std::marker::PhantomData<fn() -> DT>);

impl<DT: DataType> Default for Removed<DT> {
	fn default() -> Self { Self(Vec::new(), default()) }
}

pub(super) fn remove<DT: DataType>(event: On<Discard<Requests<DT>>>, nodes: Query<&Requests<DT>>, mut removed: ResMut<Removed<DT>>) {
	let Ok(node) = nodes.get(event.entity) else { return };
	removed.0.extend(node.mapped.iter().map(|(_, &param_id)| (event.entity, CancelArgs { param_id, range: CancelRange::ALL })));
	removed.0.extend(node.cancels.iter().copied().map(|cancel| (event.entity, cancel)));
}

#[derive(SystemParam)]
pub struct Requester<'w, 's, DT: DataType> {
	requests: Query<'w, 's, &'static mut Requests<DT>>,
}

impl<DT: DataType> Requester<'_, '_, DT> {
	pub fn request(&mut self, entity: Entity, requests: &[StorageRequestArgs<DT>]) -> SmallVec<[ParamId; 1]> {
		let mut column = self.requests.get_mut(entity).expect("missing simple request column");
		requests.iter().map(|request| column.request(StorageRequestArgs { params: request.params, allowed_tick: request.allowed_tick })).collect()
	}

	pub fn cancel(&mut self, entity: Entity, cancels: &[CancelArgs]) {
		self.requests.get_mut(entity).expect("missing simple request column").cancel(cancels);
	}
}

#[derive(Component)]
pub struct Replies<DT: DataType> {
	pub passed: Vec<PassDataArgs<DT>>,
	pub dirtied: Vec<DirtyDataArgs<DT>>,
	pub failed: Vec<FailArgs>,
}

impl<DT: DataType> Default for Replies<DT> {
	fn default() -> Self { Self { passed: default(), dirtied: default(), failed: default() } }
}

impl<DT: DataType> Replies<DT> {
	pub fn is_empty(&self) -> bool { self.passed.is_empty() && self.dirtied.is_empty() && self.failed.is_empty() }
}

pub struct PassDataArgs<DT: DataType> {
	pub param_id: ParamId,
	pub dirty_state: DirtyState,
	pub data: DT::Data,
}

pub type StoragePassDataArgs<DT> = PassDataArgs<DT>;
pub type RequestArgs<DT> = CostArgs<DT>;

#[derive(Component)]
pub struct Fulfiller<DT: DataType> {
	pub costs: Vec<Option<f32>>,
	pub requests: Vec<RequestArgs<DT>>,
	pub cancels: Vec<CancelArgs>,
	pub passes: Vec<StoragePassDataArgs<DT>>,
	pub dirtied: Vec<DirtyDataArgs<DT>>,
	pub fails: Vec<FailArgs>,
}

impl<DT: DataType> Default for Fulfiller<DT> {
	fn default() -> Self {
		Self { costs: default(), requests: default(), cancels: default(), passes: default(), dirtied: default(), fails: default() }
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FailArgs {
	/// Id of the Params for the data.
	pub param_id: ParamId,
	/// The oldest tick that clean data can not be provided for, so data that is [`DirtyState::Dirty`]`{ tick: oldest }` still
	/// can. None if no data can be provided.
	pub oldest: Option<DirtiedTick>,
}

impl FailArgs {
	/// Checks if a request for data with this dirty state fails.
	pub fn fails(&self, dirty_state: DirtyState) -> bool { self.oldest.is_none_or(|tick| dirty_state > DirtyState::Dirty(tick)) }

	/// What fails for one requester, after a fulfiller failed with these args. The requester has the `waiting` requests, and no
	/// other fulfiller can fulfill the `unfulfilled` ones. The oldest `unfulfilled` request of the requester fails, and every
	/// newer request, even if it still has a fulfiller. The older requests do not fail. `None` if nothing fails.
	pub fn for_requester(self, waiting: &[DirtyState], unfulfilled: &[DirtyState]) -> Option<Self> {
		let oldest_unfulfilled = waiting.iter().filter(|dirty_state| unfulfilled.contains(dirty_state)).min()?;
		let oldest = match waiting.iter().filter(|dirty_state| *dirty_state < oldest_unfulfilled).max() {
			Some(&DirtyState::Dirty(tick)) => self.oldest.max(Some(tick)),
			_ => self.oldest,
		};
		Some(Self { oldest, ..self })
	}
}

#[derive(SystemParam)]
pub struct Inputs<'w, 's, DT: DataType> {
	requests: Query<'w, 's, (Entity, &'static mut Requests<DT>)>,
	removed: ResMut<'w, Removed<DT>>,
}

pub fn has_cancels<DT: DataType>(requests: Query<&Requests<DT>>, removed: Res<Removed<DT>>) -> bool {
	!removed.0.is_empty() || requests.iter().any(|r| !r.cancels.is_empty())
}

pub fn has_requests<DT: DataType>(requests: Query<&Requests<DT>>) -> bool { requests.iter().any(|r| !r.requests.is_empty()) }

pub fn has_dirty<DT: DataType>(nodes: Query<&Fulfiller<DT>>) -> bool { nodes.iter().any(|n| !n.dirtied.is_empty() || !n.fails.is_empty()) }

pub fn has_passes<DT: DataType>(nodes: Query<&Fulfiller<DT>>, appliers: Query<&diff::Applier<DT>>) -> bool {
	nodes.iter().any(|n| !n.passes.is_empty()) || appliers.iter().any(|a| !a.passes.is_empty())
}

impl<DT: DataType> Inputs<'_, '_, DT> {
	pub fn drain_cancels(mut self, mut cancel: impl FnMut(Entity, CancelArgs)) {
		for (entity, args) in self.removed.0.drain(..) {
			cancel(entity, args);
		}
		for (entity, mut column) in &mut self.requests {
			for args in column.cancels.drain(..) {
				cancel(entity, args);
			}
		}
	}

	/// Remember each storage ID so cancellation only needs the requester's local ID.
	pub fn drain_requests(mut self, mut request: impl FnMut(Entity, ParamId, StorageRequestArgs<DT>) -> ParamId) {
		for (entity, mut column) in &mut self.requests {
			let column = &mut *column;
			for (local, allowed_tick) in column.requests.drain(..) {
				let Some(params) = column.ids.get(local) else { continue };
				let upstream = request(entity, local, StorageRequestArgs { params, allowed_tick });
				column.mapped.insert(local, upstream);
			}
		}
	}
}

/// Drain invalidations during propagation and completed data after delivery.
pub fn add_requester<DT: DataType, C: Component<Mutability = bevy::ecs::component::Mutable>>(app: &mut App, receive: fn(&mut C, &mut Replies<DT>)) {
	let drain = move |mut nodes: Query<(&mut C, &mut Replies<DT>)>| {
		for (mut node, mut replies) in &mut nodes {
			if !replies.is_empty() {
				receive(&mut node, &mut replies);
			}
		}
	};
	app.register_required_components::<C, Requests<DT>>()
		.register_required_components::<C, Replies<DT>>()
		.add_systems(
			PropagateDirtySchedule,
			drain.in_set(PropagateDirtySet::<DT>::Notify).run_if(|nodes: Query<&Replies<DT>, With<C>>| nodes.iter().any(|r| !r.dirtied.is_empty())),
		)
		.add_systems(
			PassDataSchedule,
			drain.in_set(PassDataSet::<DT>::Notify).run_if(|nodes: Query<&Replies<DT>, With<C>>| nodes.iter().any(|r| !r.is_empty())),
		);
}
