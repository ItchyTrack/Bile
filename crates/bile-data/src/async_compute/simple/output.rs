use std::{collections::BTreeSet, future::Future, marker::PhantomData};

use bevy::{
	ecs::system::SystemParamItem,
	prelude::*,
	tasks::{AsyncComputeTaskPool, Task},
};
use bevy_trait_query::RegisterExt;

use crate::{
	DataType, DirtyState, Request,
	btree_drain,
	cancel_range::in_cancel_range,
	simple::api as simple_api,
};
use super::super::{
	node::{AsyncComputeImpl, AsyncComputeNode, add_node_systems},
	output_backend::OutputBackend,
	query::NodeQuery,
};

/// An async compute node fulfilling a `bile_data::simple` [`DataType`].
pub trait AsyncComputeSimple: Send + Sync + 'static {
	type Output: DataType;
	type Query: NodeQuery;

	fn cost(&self, request: &Request<Self::Output>) -> Option<f32> {
		let _ = request;
		Some(1.0)
	}

	fn query_params(&self, params: &<Self::Output as DataType>::Params) -> <Self::Query as NodeQuery>::BeforeParams;

	fn compute(
		&self,
		params: &<Self::Output as DataType>::Params,
		input: <Self::Query as NodeQuery>::Input,
	) -> impl Future<Output = <Self::Output as DataType>::Data> + Send + 'static;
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

impl<N: AsyncComputeSimple> AsyncComputeImpl<SimpleOutput<N::Output>> for N {
	type Query = N::Query;

	fn cost(&self, request: &Request<N::Output>) -> Option<f32> {
		AsyncComputeSimple::cost(self, request)
	}

	fn query_params(&self, params: &<N::Output as DataType>::Params) -> <Self::Query as NodeQuery>::BeforeParams {
		AsyncComputeSimple::query_params(self, params)
	}

	fn spawn(
		&self,
		params: &<N::Output as DataType>::Params,
		input: <Self::Query as NodeQuery>::Input,
		(): (),
	) -> Task<<N::Output as DataType>::Data> {
		AsyncComputeTaskPool::get().spawn(AsyncComputeSimple::compute(self, params, input))
	}
}

impl<N: AsyncComputeSimple> simple_api::SimpleFulfillerAPI<N::Output> for AsyncComputeNode<N, SimpleOutput<N::Output>> {
	fn cost(&self, request: &Request<N::Output>) -> Option<f32> {
		AsyncComputeImpl::cost(self.inner(), request)
	}

	fn request(&mut self, request: Request<N::Output>) {
		self.push_request((), request);
	}

	fn cancel(&mut self, params: &<N::Output as DataType>::Params, latest: DirtyState, oldest: Option<u64>) {
		self.push_cancel(params.clone(), latest, oldest);
	}
}

pub trait BileAddAsyncComputeSimple {
	fn add_async_compute_simple<N: AsyncComputeSimple>(&mut self, node: N) -> &mut Self;
}

impl BileAddAsyncComputeSimple for App {
	fn add_async_compute_simple<N: AsyncComputeSimple>(&mut self, node: N) -> &mut Self {
		add_node_systems::<N, SimpleOutput<N::Output>>(self, node, |app| {
			app.register_component_as::<dyn simple_api::FulfillerAPI<N::Output>, AsyncComputeNode<N, SimpleOutput<N::Output>>>();
		});
		self
	}
}
