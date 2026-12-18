use std::{any::TypeId, marker::PhantomData};

use bevy::prelude::*;
use rustc_hash::FxHashSet;

use crate::{CostArgs, DataType};
use super::{
	param::NodeFunction,
	query::{Before, During, NodeQuery, QueryBatch, QueryMapper},
	query_source::QuerySource,
};

/// Optional cost evaluator for async compute nodes. Defaults to `Some(1.0)`.
pub struct CostFn<DT: DataType>(Option<Box<dyn Fn(&CostArgs<'_, DT>) -> Option<f32> + Send + Sync>>);

impl<DT: DataType> CostFn<DT> {
	pub(crate) fn default_cost() -> Self {
		Self(None)
	}

	pub(crate) fn eval(&self, request: &CostArgs<'_, DT>) -> Option<f32> {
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

/// Appends a [`BeforeMap`] onto the builder's parameter-mapper list.
pub trait AppendMap<Next> {
	type Out: Send + Sync + 'static;

	fn append(self, next: Next) -> Self::Out;
}

impl<Next: Send + Sync + 'static> AppendMap<Next> for () {
	type Out = (Next, ());

	fn append(self, next: Next) -> Self::Out {
		(next, ())
	}
}

impl<Head: Send + Sync + 'static, Tail: AppendMap<Next>, Next> AppendMap<Next> for (Head, Tail) {
	type Out = (Head, Tail::Out);

	fn append(self, next: Next) -> Self::Out {
		(self.0, self.1.append(next))
	}
}

/// Extracts a [`QueryMapper<Params, Self>`] from the builder's `Map` list for a [`NodeQuery`].
pub trait TakeMapper<Params, Map>: NodeQuery + Sized {
	type Mapper: QueryMapper<Params, Self>;
	type Rest;

	fn take_mapper(map: Map) -> (Self::Mapper, Self::Rest);
}

impl<Params, Map> TakeMapper<Params, Map> for () {
	type Mapper = ();
	type Rest = Map;

	fn take_mapper(map: Map) -> (Self::Mapper, Self::Rest) {
		((), map)
	}
}

impl<Params, S: QuerySource, Map> TakeMapper<Params, Map> for During<S> {
	type Mapper = ();
	type Rest = Map;

	fn take_mapper(map: Map) -> (Self::Mapper, Self::Rest) {
		((), map)
	}
}

impl<Params: 'static, B: QueryBatch, Rest> TakeMapper<Params, (BeforeMap<Params, B>, Rest)> for Before<B> {
	type Mapper = BeforeMap<Params, B>;
	type Rest = Rest;

	fn take_mapper((head, rest): (BeforeMap<Params, B>, Rest)) -> (Self::Mapper, Self::Rest) {
		(head, rest)
	}
}

macro_rules! impl_take_mapper_last {
	($last:ident) => { $last };
	($head:ident, $($tail:ident),+) => { impl_take_mapper_last!($($tail),+) };
}

macro_rules! impl_take_mapper_tuple {
	($R0:ident; $(($Q:ident, $m:ident, $R_in:ident, $R_out:ident)),+) => {
		impl<Params, $R0, $($Q, $R_out,)+> TakeMapper<Params, $R0> for ($($Q,)+)
		where
			$($Q: TakeMapper<Params, $R_in, Rest = $R_out>,)+
		{
			type Mapper = ($($Q::Mapper,)+);
			type Rest = impl_take_mapper_last!($($R_out),+);

			fn take_mapper(map: $R0) -> (Self::Mapper, Self::Rest) {
				let cur = map;
				$(let ($m, cur) = $Q::take_mapper(cur);)+
				(($($m,)+), cur)
			}
		}
	};
}

macro_rules! impl_take_mapper_tuples {
	($R0:ident; [$($done:tt)*];) => {};
	($R0:ident; [$($done:tt)*]; $entry:tt $($rest:tt)*) => {
		impl_take_mapper_tuple!($R0; $($done)* $entry);
		impl_take_mapper_tuples!($R0; [$($done)* $entry,]; $($rest)*);
	};
}

impl_take_mapper_tuples!(
	R0; [];
	(Q0, m0, R0, R1)
	(Q1, m1, R1, R2)
	(Q2, m2, R2, R3)
	(Q3, m3, R3, R4)
	(Q4, m4, R4, R5)
	(Q5, m5, R5, R6)
	(Q6, m6, R6, R7)
	(Q7, m7, R7, R8)
	(Q8, m8, R8, R9)
	(Q9, m9, R9, R10)
	(Q10, m10, R10, R11)
	(Q11, m11, R11, R12)
);

/// Target node type installed by [`AsyncComputeBuilder::run`].
pub trait ComputeTarget: Sized + 'static {
	type Data: DataType;
	type Sender: Send + Sync + 'static;

	fn install<Q, Map, Func, Marker>(
		app: &mut App,
		map: Map,
		cost: CostFn<Self::Data>,
		func: Func,
	) where
		Q: NodeQuery,
		Map: QueryMapper<<Self::Data as DataType>::Params, Q>,
		Marker: 'static,
		Func: NodeFunction<<Self::Data as DataType>::Params, Self::Sender, Marker, Query = Q>;
}

/// Fluent builder for registering a function-based async compute node on [`App`].
pub struct AsyncComputeBuilder<'a, Target: ComputeTarget, Map = ()> {
	app: &'a mut App,
	map: Map,
	cost: CostFn<Target::Data>,
	_marker: PhantomData<fn() -> Target>,
}

impl<'a, Target: ComputeTarget> AsyncComputeBuilder<'a, Target, ()> {
	pub fn new(app: &'a mut App) -> Self {
		Self {
			app,
			map: (),
			cost: CostFn::default_cost(),
			_marker: PhantomData,
		}
	}
}

impl<'a, Target: ComputeTarget, Map> AsyncComputeBuilder<'a, Target, Map> {
	/// Adds a `Before` query parameter mapper resolved before the async task spawns.
	pub fn before<B: QueryBatch>(
		self,
		map: impl Fn(&<Target::Data as DataType>::Params) -> B::Params + Send + Sync + 'static,
	) -> AsyncComputeBuilder<'a, Target, Map::Out>
	where
		Map: AppendMap<BeforeMap<<Target::Data as DataType>::Params, B>>,
	{
		let next_map = BeforeMap(Box::new(map));
		AsyncComputeBuilder {
			app: self.app,
			map: self.map.append(next_map),
			cost: self.cost,
			_marker: PhantomData,
		}
	}

	/// Sets a custom cost function for fulfilling requests. Defaults to `Some(1.0)`.
	pub fn cost(
		mut self,
		cost: impl Fn(&CostArgs<'_, Target::Data>) -> Option<f32> + Send + Sync + 'static,
	) -> Self {
		self.cost = CostFn(Some(Box::new(cost)));
		self
	}

	/// Registers the compute function for this node on the [`App`].
	pub fn run<F, Marker>(self, func: F) -> &'a mut App
	where
		Marker: 'static,
		F: NodeFunction<<Target::Data as DataType>::Params, Target::Sender, Marker>,
		F::Query: TakeMapper<<Target::Data as DataType>::Params, Map, Rest = ()>,
	{
		let (mapper, ()) = F::Query::take_mapper(self.map);
		Target::install::<
			F::Query,
			<F::Query as TakeMapper<<Target::Data as DataType>::Params, Map>>::Mapper,
			F,
			Marker,
		>(self.app, mapper, self.cost, func);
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
