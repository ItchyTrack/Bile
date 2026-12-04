use std::{collections::BTreeSet, marker::PhantomData, sync::{Arc, Mutex}};

use bevy::{ecs::system::{SystemParam, SystemParamItem}, prelude::*};

use crate::{
	DataType, DirtyState,
	btree_drain,
	cancel_range::in_cancel_range,
	simple::api as simple_api,
	streaming::{api as streaming_api, gather},
};

/// Handle passed to [`AsyncComputeStream`](super::AsyncComputeStream) and
/// [`AsyncComputeGather`](super::AsyncComputeGather) tasks to emit parts incrementally.
pub struct StreamSender<DT: DataType> {
	parts: Arc<Mutex<Vec<DT::Data>>>,
}

impl<DT: DataType> Clone for StreamSender<DT> {
	fn clone(&self) -> Self {
		Self { parts: self.parts.clone() }
	}
}

impl<DT: DataType> StreamSender<DT> {
	fn new() -> Self {
		Self { parts: Arc::new(Mutex::new(Vec::new())) }
	}

	/// Queues one streamed part to be delivered on the next `BileDataSchedule::PassData` run.
	pub fn push(&self, data: DT::Data) {
		self.parts.lock().unwrap().push(data);
	}

	fn drain(&self) -> Vec<DT::Data> {
		let mut parts = self.parts.lock().unwrap();
		std::mem::take(&mut *parts)
	}
}

/// Abstracts the output transport (`simple`, `streaming`, or `streaming::gather`)
/// for [`AsyncComputeNode`](super::AsyncComputeNode).
pub trait OutputBackend: Send + Sync + 'static {
	type Data: DataType;
	type RequestMeta: Copy + Send + Sync + 'static;
	type EntryState: Default + Send + Sync + 'static;
	type TaskContext: Clone + Send + 'static;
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

// ============================ Simple Output ============================

pub struct SimpleOutput<DT: DataType>(PhantomData<fn() -> DT>);

#[derive(Default)]
pub struct SimpleEntryState {
	waiting: BTreeSet<DirtyState>,
	used: Option<DirtyState>,
}

impl<DT: DataType> OutputBackend for SimpleOutput<DT> {
	type Data = DT;
	type RequestMeta = ();
	type EntryState = SimpleEntryState;
	type TaskContext = ();
	type TaskOutput = DT::Data;
	type PasserParam = simple_api::DataPasser<'static, 'static, DT>;
	type DirtierParam = simple_api::DataDirtier<'static, 'static, DT>;

	fn on_request(entry: &mut Self::EntryState, (): (), allowed_tick: DirtyState) {
		entry.waiting.insert(allowed_tick);
	}

	fn on_cancel(entry: &mut Self::EntryState, latest: DirtyState, oldest: Option<u64>) {
		btree_drain::set_drain_range(&mut entry.waiting, crate::cancel_range::cancel_range(latest, oldest));
		if entry.used.is_some_and(|used| in_cancel_range(used, latest, oldest)) {
			entry.used = None;
		}
	}

	fn target_tick(entry: &Self::EntryState) -> Option<DirtyState> {
		entry.waiting.last().copied()
	}

	fn any_waiting_satisfied(entry: &Self::EntryState, dirty_state: DirtyState) -> bool {
		entry.waiting.first().is_some_and(|w| dirty_state.satisfies(*w))
	}

	fn is_active(entry: &Self::EntryState) -> bool {
		!entry.waiting.is_empty() || entry.used.is_some()
	}

	fn should_notify_dirty(entry: &Self::EntryState) -> bool {
		entry.used.is_some()
	}

	fn new_context() {}

	fn on_finish<'w, 's>(
		passer: &mut SystemParamItem<'w, 's, Self::PasserParam>,
		node_entity: Entity,
		params: &DT::Params,
		entry: &mut Self::EntryState,
		(): (),
		output: DT::Data,
		run_dirty: DirtyState,
	) -> bool {
		let satisfied = btree_drain::set_drain_range(&mut entry.waiting, ..=run_dirty);
		let Some(&wanted) = satisfied.last() else { return false };
		entry.used = Some(entry.used.map_or(wanted, |prev| prev.max(wanted)));
		passer.pass_data(node_entity, params, run_dirty, output);
		true
	}

	fn mark_dirty<'w, 's>(
		dirtier: &mut SystemParamItem<'w, 's, Self::DirtierParam>,
		params: &DT::Params,
		tick: u64,
	) {
		dirtier.mark_dirty(params, tick, None);
	}
}

// ============================ Shared Stream State ============================

struct ActiveStream {
	stream_id: streaming_api::StreamId,
	allowed_tick: DirtyState,
	passed: bool,
}

#[derive(Default)]
pub struct StreamEntryState {
	streams: Vec<ActiveStream>,
	held: BTreeSet<DirtyState>,
}

fn stream_on_request(entry: &mut StreamEntryState, stream_id: streaming_api::StreamId, allowed_tick: DirtyState) {
	entry.streams.push(ActiveStream { stream_id, allowed_tick, passed: false });
}

fn stream_on_cancel(entry: &mut StreamEntryState, latest: DirtyState, oldest: Option<u64>) {
	entry.streams.retain(|s| !in_cancel_range(s.allowed_tick, latest, oldest));
	btree_drain::set_drain_range(&mut entry.held, crate::cancel_range::cancel_range(latest, oldest));
}

fn stream_target_tick(entry: &StreamEntryState) -> Option<DirtyState> {
	entry.streams.iter().map(|s| s.allowed_tick).max()
}

fn stream_any_waiting_satisfied(entry: &StreamEntryState, dirty_state: DirtyState) -> bool {
	entry.streams.iter().any(|s| dirty_state.satisfies(s.allowed_tick))
}

fn stream_is_active(entry: &StreamEntryState) -> bool {
	!entry.streams.is_empty() || !entry.held.is_empty()
}

fn stream_should_notify_dirty(entry: &StreamEntryState) -> bool {
	!entry.held.is_empty() || entry.streams.iter().any(|s| s.passed)
}

fn stream_pump_parts<DT: DataType>(
	entry: &mut StreamEntryState,
	context: &StreamSender<DT>,
	run_dirty: DirtyState,
	mut push: impl FnMut(streaming_api::StreamId, DirtyState, DT::Data),
	mut finish: impl FnMut(streaming_api::StreamId),
) -> bool {
	let parts = context.drain();
	let mut touched = false;
	let mut i = 0;
	while i < entry.streams.len() {
		if run_dirty.satisfies(entry.streams[i].allowed_tick) {
			let stream_id = entry.streams[i].stream_id;
			if !parts.is_empty() {
				entry.streams[i].passed = true;
				touched = true;
				for part in &parts {
					push(stream_id, run_dirty, part.clone());
				}
			}
			i += 1;
		} else if entry.streams[i].passed {
			let stream = entry.streams.swap_remove(i);
			finish(stream.stream_id);
			entry.held.insert(stream.allowed_tick);
			touched = true;
		} else {
			i += 1;
		}
	}
	touched
}

fn stream_on_finish<DT: DataType>(
	entry: &mut StreamEntryState,
	context: StreamSender<DT>,
	run_dirty: DirtyState,
	mut push: impl FnMut(streaming_api::StreamId, DirtyState, DT::Data),
	mut finish: impl FnMut(streaming_api::StreamId),
) -> bool {
	let pumped = stream_pump_parts(entry, &context, run_dirty, &mut push, &mut finish);
	let mut finished_any = pumped;
	let mut i = 0;
	while i < entry.streams.len() {
		if run_dirty.satisfies(entry.streams[i].allowed_tick) || entry.streams[i].passed {
			let stream = entry.streams.swap_remove(i);
			finish(stream.stream_id);
			entry.held.insert(stream.allowed_tick);
			finished_any = true;
		} else {
			i += 1;
		}
	}
	finished_any
}

fn stream_on_stale_abort(
	entry: &mut StreamEntryState,
	mut finish: impl FnMut(streaming_api::StreamId),
) {
	let mut i = 0;
	while i < entry.streams.len() {
		if entry.streams[i].passed {
			let stream = entry.streams.swap_remove(i);
			finish(stream.stream_id);
			entry.held.insert(stream.allowed_tick);
		} else {
			i += 1;
		}
	}
}

// ============================ Stream Output ============================

pub struct StreamOutput<DT: DataType>(PhantomData<fn() -> DT>);

impl<DT: DataType> OutputBackend for StreamOutput<DT> {
	type Data = DT;
	type RequestMeta = streaming_api::StreamId;
	type EntryState = StreamEntryState;
	type TaskContext = StreamSender<DT>;
	type TaskOutput = ();
	type PasserParam = streaming_api::DataPasser<'static, 'static, DT>;
	type DirtierParam = streaming_api::DataDirtier<'static, 'static, DT>;

	fn on_request(entry: &mut Self::EntryState, stream_id: streaming_api::StreamId, allowed_tick: DirtyState) {
		stream_on_request(entry, stream_id, allowed_tick);
	}
	fn on_cancel(entry: &mut Self::EntryState, latest: DirtyState, oldest: Option<u64>) {
		stream_on_cancel(entry, latest, oldest);
	}
	fn target_tick(entry: &Self::EntryState) -> Option<DirtyState> {
		stream_target_tick(entry)
	}
	fn any_waiting_satisfied(entry: &Self::EntryState, dirty_state: DirtyState) -> bool {
		stream_any_waiting_satisfied(entry, dirty_state)
	}
	fn is_active(entry: &Self::EntryState) -> bool {
		stream_is_active(entry)
	}
	fn should_notify_dirty(entry: &Self::EntryState) -> bool {
		stream_should_notify_dirty(entry)
	}
	fn new_context() -> Self::TaskContext {
		StreamSender::new()
	}

	fn pump_running<'w, 's>(
		passer: &mut SystemParamItem<'w, 's, Self::PasserParam>,
		_node_entity: Entity,
		_params: &DT::Params,
		entry: &mut Self::EntryState,
		context: &Self::TaskContext,
		run_dirty: DirtyState,
	) -> bool {
		stream_pump_parts(
			entry,
			context,
			run_dirty,
			|stream_id, dirty, data| passer.push(stream_id, dirty, data),
			|stream_id| passer.finish(stream_id),
		)
	}

	fn on_finish<'w, 's>(
		passer: &mut SystemParamItem<'w, 's, Self::PasserParam>,
		_node_entity: Entity,
		_params: &DT::Params,
		entry: &mut Self::EntryState,
		context: Self::TaskContext,
		(): (),
		run_dirty: DirtyState,
	) -> bool {
		stream_on_finish(
			entry,
			context,
			run_dirty,
			|stream_id, dirty, data| passer.push(stream_id, dirty, data),
			|stream_id| passer.finish(stream_id),
		)
	}

	fn on_stale_abort<'w, 's>(
		passer: &mut SystemParamItem<'w, 's, Self::PasserParam>,
		_node_entity: Entity,
		_params: &DT::Params,
		entry: &mut Self::EntryState,
	) {
		stream_on_stale_abort(entry, |stream_id| passer.finish(stream_id));
	}

	fn mark_dirty<'w, 's>(
		dirtier: &mut SystemParamItem<'w, 's, Self::DirtierParam>,
		params: &DT::Params,
		tick: u64,
	) {
		dirtier.mark_dirty(params, tick, None);
	}
}

// ============================ Gather Output ============================

pub struct GatherOutput<DT: DataType>(PhantomData<fn() -> DT>);

impl<DT: DataType> OutputBackend for GatherOutput<DT> {
	type Data = DT;
	type RequestMeta = streaming_api::StreamId;
	type EntryState = StreamEntryState;
	type TaskContext = StreamSender<DT>;
	type TaskOutput = ();
	type PasserParam = gather::DataPasser<'static, 'static, DT>;
	type DirtierParam = gather::DataDirtier<'static, 'static, DT>;

	fn on_request(entry: &mut Self::EntryState, stream_id: streaming_api::StreamId, allowed_tick: DirtyState) {
		stream_on_request(entry, stream_id, allowed_tick);
	}
	fn on_cancel(entry: &mut Self::EntryState, latest: DirtyState, oldest: Option<u64>) {
		stream_on_cancel(entry, latest, oldest);
	}
	fn target_tick(entry: &Self::EntryState) -> Option<DirtyState> {
		stream_target_tick(entry)
	}
	fn any_waiting_satisfied(entry: &Self::EntryState, dirty_state: DirtyState) -> bool {
		stream_any_waiting_satisfied(entry, dirty_state)
	}
	fn is_active(entry: &Self::EntryState) -> bool {
		stream_is_active(entry)
	}
	fn should_notify_dirty(entry: &Self::EntryState) -> bool {
		stream_should_notify_dirty(entry)
	}
	fn new_context() -> Self::TaskContext {
		StreamSender::new()
	}

	fn pump_running<'w, 's>(
		passer: &mut SystemParamItem<'w, 's, Self::PasserParam>,
		node_entity: Entity,
		params: &DT::Params,
		entry: &mut Self::EntryState,
		context: &Self::TaskContext,
		run_dirty: DirtyState,
	) -> bool {
		stream_pump_parts(
			entry,
			context,
			run_dirty,
			|stream_id, dirty, data| passer.push(node_entity, stream_id, params, dirty, data),
			|stream_id| passer.finish(node_entity, stream_id, params),
		)
	}

	fn on_finish<'w, 's>(
		passer: &mut SystemParamItem<'w, 's, Self::PasserParam>,
		node_entity: Entity,
		params: &DT::Params,
		entry: &mut Self::EntryState,
		context: Self::TaskContext,
		(): (),
		run_dirty: DirtyState,
	) -> bool {
		stream_on_finish(
			entry,
			context,
			run_dirty,
			|stream_id, dirty, data| passer.push(node_entity, stream_id, params, dirty, data),
			|stream_id| passer.finish(node_entity, stream_id, params),
		)
	}

	fn on_stale_abort<'w, 's>(
		passer: &mut SystemParamItem<'w, 's, Self::PasserParam>,
		node_entity: Entity,
		params: &DT::Params,
		entry: &mut Self::EntryState,
	) {
		stream_on_stale_abort(entry, |stream_id| passer.finish(node_entity, stream_id, params));
	}

	fn mark_dirty<'w, 's>(
		dirtier: &mut SystemParamItem<'w, 's, Self::DirtierParam>,
		params: &DT::Params,
		tick: u64,
	) {
		dirtier.mark_dirty(params, tick, None);
	}
}
