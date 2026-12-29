//! Each requester owns its requests and replies. Each fulfiller writes one cost per
//! shared cost request, then drains the work selected for it by storage.
use super::{DataSet, diff};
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

column!(Cancels<DT>, pub(super) cancels: CancelArgs);
column!(Dirtied<DT>, pub dirtied: DirtyDataArgs<DT>);
column!(Passed<DT>, pub passed: PassDataArgs<DT>);
column!(Failed<DT>, pub failed: FailArgs);

/// Queues requests and installs the requester’s cancellation and reply columns.
#[derive(Component)]
#[require(Cancels<DT>, Dirtied<DT>, Passed<DT>, Failed<DT>)]
pub struct Requests<DT: DataType> {
	ids: ParamIdAllocator<DT::Params>,
	mapped: IdMap<ParamId, ParamId>,
	requests: Vec<(ParamId, DirtyState)>,
}

impl<DT: DataType> Default for Requests<DT> {
	fn default() -> Self { Self { ids: default(), mapped: default(), requests: default() } }
}

impl<DT: DataType> Requests<DT> {
	pub fn id(&self, params: &DT::Params) -> Option<ParamId> { self.ids.id(params) }
	pub fn is_empty(&self) -> bool { self.requests.is_empty() }

	pub fn request(&mut self, request: StorageRequestArgs<DT>) -> ParamId {
		let (param_id, _) = self.ids.allocate(request.params);
		self.requests.push((param_id, request.allowed_tick));
		param_id
	}

	/// Cancel previously submitted work. Requesters omit work withdrawn before submission.
	pub fn cancel(&mut self, output: &mut Cancels<DT>, cancels: &[CancelArgs]) {
		for &CancelArgs { param_id, range } in cancels {
			let mapped = if range.is_all() {
				self.ids.remove(param_id);
				self.mapped.remove(param_id)
			} else {
				self.mapped.get(param_id).copied()
			};
			if let Some(param_id) = mapped {
				output.cancels.push(CancelArgs { param_id, range });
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

pub(super) fn remove<DT: DataType>(
	event: On<Discard<Requests<DT>>>, mut nodes: Query<(&Requests<DT>, Option<&mut Cancels<DT>>)>, mut removed: ResMut<Removed<DT>>,
) {
	let Ok((node, cancels)) = nodes.get_mut(event.entity) else { return };
	removed.0.extend(node.mapped.iter().map(|(_, &param_id)| (event.entity, CancelArgs { param_id, range: CancelRange::ALL })));
	if let Some(mut cancels) = cancels {
		removed.0.extend(cancels.cancels.drain(..).filter(|cancel| cancel.range.is_all()).map(|cancel| (event.entity, cancel)));
	}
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
}

#[derive(SystemParam)]
pub struct Canceller<'w, 's, DT: DataType> {
	nodes: Query<'w, 's, (&'static mut Requests<DT>, &'static mut Cancels<DT>)>,
}

impl<DT: DataType> Canceller<'_, '_, DT> {
	pub fn cancel(&mut self, entity: Entity, cancels: &[CancelArgs]) {
		let (mut requests, mut output) = self.nodes.get_mut(entity).expect("missing requester");
		requests.cancel(&mut output, cancels);
	}
}

pub struct PassDataArgs<DT: DataType> {
	pub param_id: ParamId,
	pub dirty_state: DirtyState,
	pub data: DT::Data,
}

pub type StoragePassDataArgs<DT> = PassDataArgs<DT>;
pub type RequestArgs<DT> = CostArgs<DT>;

/// Installs the fulfiller columns. Systems query each column directly.
#[derive(Component)]
#[require(FulfillerCosts<DT>, FulfillerRequests<DT>, FulfillerCancels<DT>, Dirties<DT>, Passes<DT>, Failures<DT>)]
pub struct Fulfiller<DT: DataType>(std::marker::PhantomData<fn() -> DT>);

impl<DT: DataType> Default for Fulfiller<DT> {
	fn default() -> Self { Self(default()) }
}

column!(FulfillerCosts<DT>, pub costs: Option<f32>);
column!(FulfillerRequests<DT>, pub requests: RequestArgs<DT>);
column!(FulfillerCancels<DT>, pub cancels: CancelArgs);
column!(Dirties<DT>, pub dirtied: DirtyDataArgs<DT>);
column!(Passes<DT>, pub passes: StoragePassDataArgs<DT>);
column!(Failures<DT>, pub fails: FailArgs);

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
pub struct RequestInputs<'w, 's, DT: DataType> {
	requests: Query<'w, 's, (Entity, &'static mut Requests<DT>)>,
}

#[derive(SystemParam)]
pub struct CancelInputs<'w, 's, DT: DataType> {
	cancels: Query<'w, 's, (Entity, &'static mut Cancels<DT>)>,
	removed: ResMut<'w, Removed<DT>>,
}

pub fn has_cancels<DT: DataType>(requests: Query<&Cancels<DT>>, removed: Res<Removed<DT>>) -> bool {
	!removed.0.is_empty() || requests.iter().any(|r| !r.cancels.is_empty())
}

pub fn has_requests<DT: DataType>(requests: Query<&Requests<DT>>) -> bool { requests.iter().any(|r| !r.requests.is_empty()) }

pub fn has_dirty<DT: DataType>(nodes: Query<(&Dirties<DT>, &Failures<DT>)>) -> bool {
	nodes.iter().any(|(d, f)| !d.dirtied.is_empty() || !f.fails.is_empty())
}

pub fn has_passes<DT: DataType>(nodes: Query<&Passes<DT>>, appliers: Query<&diff::Passes<DT>>) -> bool {
	nodes.iter().any(|n| !n.passes.is_empty()) || appliers.iter().any(|a| !a.passes.is_empty())
}

impl<DT: DataType> CancelInputs<'_, '_, DT> {
	pub fn drain_cancels(mut self, mut cancel: impl FnMut(Entity, CancelArgs)) {
		for (entity, args) in self.removed.0.drain(..) {
			cancel(entity, args);
		}
		for (entity, mut column) in &mut self.cancels {
			for args in column.cancels.drain(..) {
				cancel(entity, args);
			}
		}
	}
}

impl<DT: DataType> RequestInputs<'_, '_, DT> {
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

/// Deliver data before failures for the same batch.
pub fn add_requester<DT: DataType, C: Component<Mutability = bevy::ecs::component::Mutable>>(
	app: &mut App, pass: fn(&mut C, &[PassDataArgs<DT>]), fail: fn(&mut C, &[FailArgs]),
) {
	app.register_required_components::<C, Requests<DT>>().add_systems(
		PassDataSchedule,
		(move |mut nodes: Query<(&mut C, &mut Passed<DT>, &mut Failed<DT>)>| {
			for (mut node, mut data, mut end) in &mut nodes {
				if !data.passed.is_empty() {
					pass(&mut node, &data.passed);
					data.passed.clear();
				}
				if !end.failed.is_empty() {
					fail(&mut node, &end.failed);
					end.failed.clear();
				}
			}
		})
		.after(DataSet::<DT>::PassData)
		.run_if(|nodes: Query<(&Passed<DT>, &Failed<DT>), With<C>>| nodes.iter().any(|(a, b)| !a.passed.is_empty() || !b.failed.is_empty())),
	);
}

pub fn add_dirty_receiver<DT: DataType, C: Component<Mutability = bevy::ecs::component::Mutable>>(
	app: &mut App, dirty: fn(&mut C, &[DirtyDataArgs<DT>]),
) {
	app.add_systems(
		PropagateDirtySchedule,
		(move |mut nodes: Query<(&mut C, &mut Dirtied<DT>)>| {
			for (mut node, mut data) in &mut nodes {
				if !data.dirtied.is_empty() {
					dirty(&mut node, &data.dirtied);
					data.dirtied.clear();
				}
			}
		})
		.after(DataSet::<DT>::PropagateDirty)
		.run_if(|nodes: Query<&Dirtied<DT>, With<C>>| nodes.iter().any(|r| !r.dirtied.is_empty())),
	);
}
