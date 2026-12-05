use std::{future::Future, marker::PhantomData};

use bevy::{
	ecs::system::{SystemParamFunction, SystemParamItem},
	prelude::*,
	tasks::{AsyncComputeTaskPool, Task},
};

use crate::{DataType, Request};
use super::{
	node::{AsyncComputeImpl, add_node_systems},
	output_backend::OutputBackend,
	query::{AppendQuery, Before, During, NodeQuery, QueryBatch, QueryMapper},
	query_source::QuerySource,
};

enum CostFn<DT: DataType> {
	Default,
	Custom(Box<dyn Fn(&Request<DT>) -> Option<f32> + Send + Sync>),
}

impl<DT: DataType> CostFn<DT> {
	fn eval(&self, request: &Request<DT>) -> Option<f32> {
		match self {
			Self::Default => Some(1.0),
			Self::Custom(f) => f(request),
		}
	}
}

/// Boxed parameter mapper created by [`AsyncComputeBuilder::before`].
pub struct BeforeMap<Params, B: QueryBatch>(Box<dyn Fn(&Params) -> B::Params + Send + Sync>);

impl<Params: 'static, B: QueryBatch> QueryMapper<Params, Before<B>> for BeforeMap<Params, B> {
	fn map(&self, params: &Params) -> B::Params {
		(self.0)(params)
	}
}

#[doc(hidden)]
pub struct FnNode<Out: OutputBackend, Q: NodeQuery, Map, Func, Marker> {
	map: Map,
	cost: CostFn<Out::Data>,
	func: Func,
	_marker: PhantomData<fn() -> (Out, Q, Marker)>,
}

impl<Out, Q, Map, Func, Marker> AsyncComputeImpl<Out> for FnNode<Out, Q, Map, Func, Marker>
where
	Out: OutputBackend,
	Q: NodeQuery,
	Map: QueryMapper<<Out::Data as DataType>::Params, Q>,
	Marker: 'static,
	Func: SystemParamFunction<Marker, In = In<Q::NodeInput<<Out::Data as DataType>::Params, Out::TaskSender>>>,
	Func::Out: Future<Output = ()> + Send + 'static,
	Func::Param: 'static,
{
	type Query = Q;
	type SpawnParam = Func::Param;

	fn cost(&self, request: &Request<Out::Data>) -> Option<f32> {
		self.cost.eval(request)
	}

	fn query_params(&self, params: &<Out::Data as DataType>::Params) -> Q::BeforeParams {
		self.map.map(params)
	}

	fn spawn(
		&mut self,
		params: &<Out::Data as DataType>::Params,
		input: Q::Input,
		sender: Out::TaskSender,
		system_params: SystemParamItem<'_, '_, Self::SpawnParam>,
	) -> Task<()> {
		let sys_input = Q::make_node_input(params.clone(), input, sender);
		let fut = self.func.run(sys_input, system_params);
		AsyncComputeTaskPool::get().spawn(fut)
	}
}

/// Fluent builder for registering a function-based async compute node on [`App`].
pub struct AsyncComputeBuilder<'a, Out: OutputBackend, Q: NodeQuery = (), Map = ()> {
	app: &'a mut App,
	map: Map,
	cost: CostFn<Out::Data>,
	_marker: PhantomData<fn() -> (Out, Q)>,
}

impl<'a, Out: OutputBackend> AsyncComputeBuilder<'a, Out, (), ()> {
	pub(crate) fn new(app: &'a mut App) -> Self {
		Self {
			app,
			map: (),
			cost: CostFn::Default,
			_marker: PhantomData,
		}
	}
}

impl<'a, Out: OutputBackend, Q: NodeQuery, Map> AsyncComputeBuilder<'a, Out, Q, Map> {
	/// Adds a `Before` query dependency resolved before the async task spawns.
	pub fn before<B: QueryBatch>(
		self,
		map: impl Fn(&<Out::Data as DataType>::Params) -> B::Params + Send + Sync + 'static,
	) -> AsyncComputeBuilder<'a, Out, Q::Query, Q::Map>
	where
		Q: AppendQuery<Map, Before<B>, BeforeMap<<Out::Data as DataType>::Params, B>>,
	{
		let next_map = BeforeMap(Box::new(map));
		AsyncComputeBuilder {
			app: self.app,
			map: Q::append(self.map, next_map),
			cost: self.cost,
			_marker: PhantomData,
		}
	}

	/// Adds a `During` query handle passed into the async task as [`DuringQuery<S>`](super::DuringQuery).
	pub fn during<S: QuerySource>(self) -> AsyncComputeBuilder<'a, Out, Q::Query, Q::Map>
	where
		Q: AppendQuery<Map, During<S>, ()>,
	{
		AsyncComputeBuilder {
			app: self.app,
			map: Q::append(self.map, ()),
			cost: self.cost,
			_marker: PhantomData,
		}
	}

	/// Sets a custom cost function for fulfilling requests. Defaults to `Some(1.0)`.
	pub fn cost(
		mut self,
		cost: impl Fn(&Request<Out::Data>) -> Option<f32> + Send + Sync + 'static,
	) -> Self {
		self.cost = CostFn::Custom(Box::new(cost));
		self
	}

	/// Registers the Bevy-style compute system for this node on the [`App`].
	pub fn run<F, Fut, Marker>(self, func: F) -> &'a mut App
	where
		Map: QueryMapper<<Out::Data as DataType>::Params, Q>,
		Marker: 'static,
		Fut: Future<Output = ()> + Send + 'static,
		F: SystemParamFunction<Marker, In = In<Q::NodeInput<<Out::Data as DataType>::Params, Out::TaskSender>>, Out = Fut>,
		F::Param: 'static,
	{
		let node = FnNode::<Out, Q, Map, F, Marker> {
			map: self.map,
			cost: self.cost,
			func,
			_marker: PhantomData,
		};
		add_node_systems(self.app, node);
		self.app
	}
}
