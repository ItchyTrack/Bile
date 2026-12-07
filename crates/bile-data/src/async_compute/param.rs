use std::{
	future::Future,
	marker::PhantomData,
	ops::{Deref, DerefMut},
};

use bevy::ecs::system::{SystemParam, SystemParamItem};
use variadics_please::all_tuples_enumerated;

use super::{
	query::{Before, During, DuringQuery, NodeQuery, QueryBatch},
	query_source::QuerySource,
};

/// [`NodeParam`] wrapper that extracts the node's request `DT::Params`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Params<P>(pub P);

impl<P> Params<P> {
	pub fn into_inner(self) -> P {
		self.0
	}
}

impl<P> Deref for Params<P> {
	type Target = P;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl<P> DerefMut for Params<P> {
	fn deref_mut(&mut self) -> &mut Self::Target {
		&mut self.0
	}
}

impl<P> AsRef<P> for Params<P> {
	fn as_ref(&self) -> &P {
		&self.0
	}
}

/// Per-run context passed to [`NodeParam::fetch`].
pub struct NodeCtx<'a, 'w, 's, OutParams, Sender> {
	pub params: &'a OutParams,
	pub sender: &'a Sender,
	_marker: PhantomData<(&'w (), &'s ())>,
}

impl<'a, 'w, 's, OutParams, Sender> NodeCtx<'a, 'w, 's, OutParams, Sender> {
	pub fn new(params: &'a OutParams, sender: &'a Sender) -> Self {
		Self {
			params,
			sender,
			_marker: PhantomData,
		}
	}
}

/// A parameter accepted directly as an argument to an async compute node function.
///
/// Implemented for all Bevy [`SystemParam`]s, [`Params<P>`], [`Before<B>`], [`DuringQuery<S>`],
/// [`SimpleSender`](super::SimpleSender), and [`StreamSender`](super::StreamSender).
pub trait NodeParam<OutParams, Sender>: Sized {
	type Query: NodeQuery;
	type SysParam: SystemParam + 'static;
	type Item<'w, 's>;

	fn fetch<'w, 's>(
		ctx: &NodeCtx<'_, 'w, 's, OutParams, Sender>,
		query: <Self::Query as NodeQuery>::Output,
		sys_param: SystemParamItem<'w, 's, Self::SysParam>,
	) -> Self::Item<'w, 's>;
}

impl<P: SystemParam + 'static, OutParams, Sender> NodeParam<OutParams, Sender> for P {
	type Query = ();
	type SysParam = P;
	type Item<'w, 's> = P::Item<'w, 's>;

	fn fetch<'w, 's>(
		_: &NodeCtx<'_, 'w, 's, OutParams, Sender>,
		(): (),
		sys_param: SystemParamItem<'w, 's, Self::SysParam>,
	) -> Self::Item<'w, 's> {
		sys_param
	}
}

impl<P: Clone + Send + Sync + 'static, Sender> NodeParam<P, Sender> for Params<P> {
	type Query = ();
	type SysParam = ();
	type Item<'w, 's> = Self;

	fn fetch<'w, 's>(
		ctx: &NodeCtx<'_, 'w, 's, P, Sender>,
		(): (),
		(): (),
	) -> Self {
		Params(ctx.params.clone())
	}
}

impl<B: QueryBatch, OutParams, Sender> NodeParam<OutParams, Sender> for Before<B> {
	type Query = Before<B>;
	type SysParam = ();
	type Item<'w, 's> = Self;

	fn fetch<'w, 's>(
		_: &NodeCtx<'_, 'w, 's, OutParams, Sender>,
		before: B::Output,
		(): (),
	) -> Self {
		Before(before)
	}
}

impl<S: QuerySource, OutParams, Sender> NodeParam<OutParams, Sender> for DuringQuery<S> {
	type Query = During<S>;
	type SysParam = ();
	type Item<'w, 's> = Self;

	fn fetch<'w, 's>(
		_: &NodeCtx<'_, 'w, 's, OutParams, Sender>,
		during: DuringQuery<S>,
		(): (),
	) -> Self {
		during
	}
}

/// Async compute function taking arbitrary [`NodeParam`] arguments and returning a `'static + Send` [`Future`].
pub trait NodeFunction<OutParams, Sender, Marker>: Send + Sync + 'static {
	type Query: NodeQuery;
	type SysParam: SystemParam + 'static;
	type Fut: Future<Output = ()> + Send + 'static;

	fn run<'w, 's>(
		&mut self,
		params: &OutParams,
		query: <Self::Query as NodeQuery>::Output,
		sender: &Sender,
		sys_param: SystemParamItem<'w, 's, Self::SysParam>,
	) -> Self::Fut;
}

macro_rules! impl_node_function {
	($(($idx:tt, $P:ident)),*) => {
		impl<Out, Func, OutParams, Sender $(, $P)*>
			NodeFunction<OutParams, Sender, fn($($P,)*) -> Out> for Func
		where
			Func: Send + Sync + 'static
				+ FnMut($($P,)*) -> Out
				+ for<'w, 's> FnMut($($P::Item<'w, 's>,)*) -> Out,
			Out: Future<Output = ()> + Send + 'static,
			$($P: NodeParam<OutParams, Sender>,)*
		{
			type Query = ($($P::Query,)*);
			type SysParam = ($($P::SysParam,)*);
			type Fut = Out;

			#[allow(unused_variables, clippy::unused_unit)]
			fn run<'w, 's>(
				&mut self,
				params: &OutParams,
				query: <Self::Query as NodeQuery>::Output,
				sender: &Sender,
				sys_param: SystemParamItem<'w, 's, Self::SysParam>,
			) -> Self::Fut {
				let ctx = NodeCtx::new(params, sender);
				(self)($($P::fetch(&ctx, query.$idx, sys_param.$idx),)*)
			}
		}
	};
}

all_tuples_enumerated!(impl_node_function, 0, 12, P);
