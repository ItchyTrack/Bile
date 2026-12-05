use std::{any::TypeId, future::Future, marker::PhantomData};

use bevy::{ecs::system::SystemParamFunction, prelude::*};
use rustc_hash::FxHashSet;

use crate::{DataType, Request};
use super::{
	query::{AppendQuery, Before, During, NodeQuery, QueryBatch, QueryMapper},
	query_source::QuerySource,
};

/// Optional cost evaluator for async compute nodes. Defaults to `Some(1.0)`.
pub struct CostFn<DT: DataType>(Option<Box<dyn Fn(&Request<DT>) -> Option<f32> + Send + Sync>>);

impl<DT: DataType> CostFn<DT> {
	pub(crate) fn default_cost() -> Self {
		Self(None)
	}

	pub(crate) fn eval(&self, request: &Request<DT>) -> Option<f32> {
		match &self.0 {
			None => Some(1.0),
			Some(f) => f(request),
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

/// Target node type installed by [`AsyncComputeBuilder::run`].
pub trait ComputeTarget: Sized + 'static {
	type Data: DataType;
	type Sender: Send + Sync + 'static;

	fn install<Q, Map, Func, Fut, Marker>(
		app: &mut App,
		map: Map,
		cost: CostFn<Self::Data>,
		func: Func,
	) where
		Q: NodeQuery,
		Map: QueryMapper<<Self::Data as DataType>::Params, Q>,
		Marker: 'static,
		Fut: Future<Output = ()> + Send + 'static,
		Func: SystemParamFunction<Marker, In = In<Q::NodeInput<<Self::Data as DataType>::Params, Self::Sender>>, Out = Fut>,
		Func::Param: 'static;
}

/// Fluent builder for registering a function-based async compute node on [`App`].
pub struct AsyncComputeBuilder<'a, Target: ComputeTarget, Q: NodeQuery = (), Map = ()> {
	app: &'a mut App,
	map: Map,
	cost: CostFn<Target::Data>,
	_marker: PhantomData<fn() -> (Target, Q)>,
}

impl<'a, Target: ComputeTarget> AsyncComputeBuilder<'a, Target, (), ()> {
	pub fn new(app: &'a mut App) -> Self {
		Self {
			app,
			map: (),
			cost: CostFn::default_cost(),
			_marker: PhantomData,
		}
	}
}

impl<'a, Target: ComputeTarget, Q: NodeQuery, Map> AsyncComputeBuilder<'a, Target, Q, Map> {
	/// Adds a `Before` query dependency resolved before the async task spawns.
	pub fn before<B: QueryBatch>(
		self,
		map: impl Fn(&<Target::Data as DataType>::Params) -> B::Params + Send + Sync + 'static,
	) -> AsyncComputeBuilder<'a, Target, Q::Query, Q::Map>
	where
		Q: AppendQuery<Map, Before<B>, BeforeMap<<Target::Data as DataType>::Params, B>>,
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
	pub fn during<S: QuerySource>(self) -> AsyncComputeBuilder<'a, Target, Q::Query, Q::Map>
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
		cost: impl Fn(&Request<Target::Data>) -> Option<f32> + Send + Sync + 'static,
	) -> Self {
		self.cost = CostFn(Some(Box::new(cost)));
		self
	}

	/// Registers the Bevy-style compute system for this node on the [`App`].
	pub fn run<F, Fut, Marker>(self, func: F) -> &'a mut App
	where
		Map: QueryMapper<<Target::Data as DataType>::Params, Q>,
		Marker: 'static,
		Fut: Future<Output = ()> + Send + 'static,
		F: SystemParamFunction<Marker, In = In<Q::NodeInput<<Target::Data as DataType>::Params, Target::Sender>>, Out = Fut>,
		F::Param: 'static,
	{
		Target::install::<Q, Map, F, Fut, Marker>(self.app, self.map, self.cost, func);
		self.app
	}
}

#[derive(Resource, Default)]
struct RegisteredAsyncNodes(FxHashSet<TypeId>);

/// Runs `register` once per concrete component type `C` on `app`.
pub(crate) fn register_node_once<C: 'static>(app: &mut App, register: impl FnOnce(&mut App)) {
	let newly_registered = app
		.world_mut()
		.get_resource_or_init::<RegisteredAsyncNodes>()
		.0
		.insert(TypeId::of::<C>());
	if newly_registered {
		register(app);
	}
}
