use std::{
	collections::BTreeSet,
	marker::PhantomData,
	sync::{Arc, Mutex, atomic::{AtomicBool, AtomicUsize, Ordering}},
};

use bevy::{ecs::system::SystemParamItem, prelude::*};
use bevy_trait_query::RegisterExt;

use crate::{
	DataType, DirtyState, Request,
	btree_drain,
	cancel_range::in_cancel_range,
	simple::api as simple_api,
};
use super::super::{
	builder::AsyncComputeBuilder,
	node::{AsyncComputeImpl, AsyncComputeNode},
	output_backend::OutputBackend,
};

struct SimpleSenderInner<DT: DataType> {
	data: Mutex<Option<DT::Data>>,
	ready: AtomicBool,
	cancelled: AtomicBool,
	sender_count: AtomicUsize,
}

/// Handle passed into a `simple` async compute task to deliver its output.
///
/// May be passed directly inside the async task or moved into a [`MainThread::run`](crate::async_compute::MainThread::run)
/// closure so the async task can finish immediately.
pub struct SimpleSender<DT: DataType> {
	inner: Arc<SimpleSenderInner<DT>>,
}

impl<DT: DataType> Clone for SimpleSender<DT> {
	fn clone(&self) -> Self {
		self.inner.sender_count.fetch_add(1, Ordering::Relaxed);
		Self { inner: self.inner.clone() }
	}
}

impl<DT: DataType> Drop for SimpleSender<DT> {
	fn drop(&mut self) {
		self.inner.sender_count.fetch_sub(1, Ordering::AcqRel);
	}
}

impl<DT: DataType> SimpleSender<DT> {
	/// Returns `true` if the node run has been cancelled or superseded.
	pub fn is_cancelled(&self) -> bool {
		self.inner.cancelled.load(Ordering::Acquire)
	}

	/// Delivers the computed output for this run.
	pub fn pass(self, data: DT::Data) {
		let mut guard = self.inner.data.lock().unwrap();
		assert!(
			guard.is_none(),
			"SimpleSender::pass called more than once for {}",
			std::any::type_name::<DT>(),
		);
		*guard = Some(data);
		drop(guard);
		self.inner.ready.store(true, Ordering::Release);
	}
}

#[doc(hidden)]
pub struct SimpleContext<DT: DataType> {
	inner: Arc<SimpleSenderInner<DT>>,
}

impl<DT: DataType> Clone for SimpleContext<DT> {
	fn clone(&self) -> Self {
		Self { inner: self.inner.clone() }
	}
}

impl<DT: DataType> SimpleContext<DT> {
	fn new() -> Self {
		Self {
			inner: Arc::new(SimpleSenderInner {
				data: Mutex::new(None),
				ready: AtomicBool::new(false),
				cancelled: AtomicBool::new(false),
				sender_count: AtomicUsize::new(0),
			}),
		}
	}

	fn make_sender(&self) -> SimpleSender<DT> {
		self.inner.sender_count.fetch_add(1, Ordering::Relaxed);
		SimpleSender { inner: self.inner.clone() }
	}

	fn cancel(&self) {
		self.inner.cancelled.store(true, Ordering::Release);
	}

	fn can_finish(&self, task_done: bool) -> bool {
		if self.inner.ready.load(Ordering::Acquire) {
			return true;
		}
		if task_done && self.inner.sender_count.load(Ordering::Acquire) == 0 {
			if self.inner.ready.load(Ordering::Acquire) {
				return true;
			}
			panic!(
				"Async compute task for {} finished and dropped all SimpleSenders without calling pass()",
				std::any::type_name::<DT>(),
			);
		}
		false
	}

	fn take_output(&self) -> DT::Data {
		self.inner
			.data
			.lock()
			.unwrap()
			.take()
			.expect("SimpleContext::take_output called before SimpleSender::pass")
	}
}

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
	type TaskContext = SimpleContext<DT>;
	type TaskSender = SimpleSender<DT>;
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

	fn new_context() -> Self::TaskContext {
		SimpleContext::new()
	}

	fn make_sender(context: &Self::TaskContext) -> Self::TaskSender {
		context.make_sender()
	}

	fn cancel_context(context: &Self::TaskContext) {
		context.cancel();
	}

	fn can_finish(context: &Self::TaskContext, task_done: bool) -> bool {
		context.can_finish(task_done)
	}

	fn take_task_output(context: &Self::TaskContext) -> Self::TaskOutput {
		context.take_output()
	}

	fn register_fulfiller<N: AsyncComputeImpl<Self>>(app: &mut App) {
		app.register_component_as::<dyn simple_api::FulfillerAPI<DT>, AsyncComputeNode<N, Self>>();
	}

	fn on_finish<'w, 's>(
		passer: &mut SystemParamItem<'w, 's, Self::PasserParam>,
		node_entity: Entity,
		params: &DT::Params,
		entry: &mut Self::EntryState,
		_context: Self::TaskContext,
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

impl<DT: DataType, N: AsyncComputeImpl<SimpleOutput<DT>>> simple_api::SimpleFulfillerAPI<DT>
	for AsyncComputeNode<N, SimpleOutput<DT>>
{
	fn cost(&self, request: &Request<DT>) -> Option<f32> {
		AsyncComputeImpl::cost(self.inner(), request)
	}

	fn request(&mut self, request: Request<DT>) {
		self.push_request((), request);
	}

	fn cancel(&mut self, params: &DT::Params, latest: DirtyState, oldest: Option<u64>) {
		self.push_cancel(params.clone(), latest, oldest);
	}
}

pub trait BileAddAsyncComputeSimple {
	fn compute_simple<DT: DataType>(&mut self) -> AsyncComputeBuilder<'_, SimpleOutput<DT>>;
}

impl BileAddAsyncComputeSimple for App {
	fn compute_simple<DT: DataType>(&mut self) -> AsyncComputeBuilder<'_, SimpleOutput<DT>> {
		AsyncComputeBuilder::new(self)
	}
}
