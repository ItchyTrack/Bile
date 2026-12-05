use bevy::{ecs::system::{SystemParam, SystemParamItem}, prelude::*};

use crate::{DataType, DirtyState};

/// Abstracts the output transport (`simple`, `streaming`, or `streaming::gather`)
/// for [`AsyncComputeNode`](super::AsyncComputeNode).
pub trait OutputBackend: Sized + Send + Sync + 'static {
	type Data: DataType;
	type RequestMeta: Copy + Send + Sync + 'static;
	type EntryState: Default + Send + Sync + 'static;
	type TaskContext: Clone + Send + Sync + 'static;
	type TaskSender: Send + Sync + 'static;
	type TaskOutput: Send + 'static;
	type PasserParam: SystemParam + 'static;
	type DirtierParam: SystemParam + 'static;

	fn on_request(entry: &mut Self::EntryState, meta: Self::RequestMeta, allowed_tick: DirtyState);
	fn on_cancel(entry: &mut Self::EntryState, latest: DirtyState, oldest: Option<u64>);
	fn target_tick(entry: &Self::EntryState) -> Option<DirtyState>;
	fn any_waiting_satisfied(entry: &Self::EntryState, dirty_state: DirtyState) -> bool;
	fn is_active(entry: &Self::EntryState) -> bool;
	fn should_notify_dirty(entry: &Self::EntryState) -> bool;
	fn new_context() -> Self::TaskContext;
	fn make_sender(context: &Self::TaskContext) -> Self::TaskSender;
	fn cancel_context(context: &Self::TaskContext);
	fn can_finish(context: &Self::TaskContext, task_done: bool) -> bool;
	fn take_task_output(context: &Self::TaskContext) -> Self::TaskOutput;
	fn register_fulfiller<N: super::AsyncComputeImpl<Self>>(app: &mut App);

	fn pump_running<'w, 's>(
		_passer: &mut SystemParamItem<'w, 's, Self::PasserParam>,
		_node_entity: Entity,
		_params: &<Self::Data as DataType>::Params,
		_entry: &mut Self::EntryState,
		_context: &Self::TaskContext,
		_run_dirty: DirtyState,
	) -> bool {
		false
	}

	fn on_finish<'w, 's>(
		passer: &mut SystemParamItem<'w, 's, Self::PasserParam>,
		node_entity: Entity,
		params: &<Self::Data as DataType>::Params,
		entry: &mut Self::EntryState,
		context: Self::TaskContext,
		output: Self::TaskOutput,
		run_dirty: DirtyState,
	) -> bool;

	fn on_stale_abort<'w, 's>(
		_passer: &mut SystemParamItem<'w, 's, Self::PasserParam>,
		_node_entity: Entity,
		_params: &<Self::Data as DataType>::Params,
		_entry: &mut Self::EntryState,
	) {}

	fn mark_dirty<'w, 's>(
		dirtier: &mut SystemParamItem<'w, 's, Self::DirtierParam>,
		params: &<Self::Data as DataType>::Params,
		tick: u64,
	);
}
