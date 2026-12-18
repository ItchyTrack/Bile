use bevy::ecs::system::RunSystemOnce;
use bevy::prelude::*;
use bevy_trait_query::RegisterExt;
use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::{BileDataPlugin, DataType, DirtyState, ParamId};

use super::{gather::{self, BileRegisterGather, GatherFinishArgs, GatherPushArgs}, api::{CancelArgs, CostArgs, DataDirtier, DataPasser, DirtyDataArgs, DynFulfillerParams, FinishArgs, FulfillerAPI, PushArgs, Requester, RequesterAPI, SimpleRequesterAPI, StoragePushArgs, StorageRequestArgs, StreamId, StreamRequestArgs}};
use super::storage::BileAddStreamingStorage;

const UP_TO_DATE: DirtyState = DirtyState::UpToDate;
const fn dirty(tick: u64) -> DirtyState { DirtyState::Dirty { tick } }

// ============================ Nodes ============================

struct Parts;
impl DataType for Parts {
	type Params = u32;
	type Data = u32;
	type Diff = u32;
}

#[derive(Component)]
struct Producer {
	cost: Option<f32>,
	param_ids: FxHashMap<ParamId, u32>,
	by_param: FxHashMap<u32, ParamId>,
	requests: Vec<(StreamId, u32, DirtyState)>,
	cancels: Vec<(u32, DirtyState, Option<u64>)>,
}
impl Producer {
	fn new(cost: Option<f32>) -> Self {
		Self { cost, param_ids: FxHashMap::default(), by_param: FxHashMap::default(), requests: Vec::new(), cancels: Vec::new() }
	}
}
impl FulfillerAPI<Parts> for Producer {
	fn cost(&self, _fulfiller_params: &mut DynFulfillerParams<Parts>, requests: &[CostArgs<'_, Parts>]) -> SmallVec<[Option<f32>; 4]> { smallvec::smallvec![self.cost; requests.len()] }
	fn request(&mut self, _fulfiller_params: &mut DynFulfillerParams<Parts>, requests: &mut [Option<StreamRequestArgs<Parts>>]) {
		for req in requests {
			let Some(StreamRequestArgs { stream_id, param_id, params, allowed_tick }) = req.take() else { continue; };
			self.param_ids.insert(param_id, params);
			self.by_param.insert(params, param_id);
			self.requests.push((stream_id, params, allowed_tick));
		}
	}
	fn cancel(&mut self, _fulfiller_params: &mut DynFulfillerParams<Parts>, cancels: &[CancelArgs]) {
		for cancel in cancels {
			let params = self.param_ids[&cancel.param_id];
			self.cancels.push((params, cancel.latest, cancel.oldest));
		}
	}
}
impl gather::ProducingNodeAPI<Parts> for Producer {
	fn request(&mut self, requests: &[StreamRequestArgs<Parts>]) {
		for req in requests {
			self.param_ids.insert(req.param_id, req.params);
			self.by_param.insert(req.params, req.param_id);
			self.requests.push((req.stream_id, req.params, req.allowed_tick));
		}
	}
	fn cancel(&mut self, cancels: &[CancelArgs]) {
		for cancel in cancels {
			let params = self.param_ids[&cancel.param_id];
			self.cancels.push((params, cancel.latest, cancel.oldest));
		}
	}
}

#[derive(Component, Default)]
struct Consumer {
	param_ids: FxHashMap<ParamId, u32>,
	by_param: FxHashMap<u32, ParamId>,
	events: Vec<String>,
}
impl SimpleRequesterAPI<Parts> for Consumer {
	fn push(&mut self, pushes: &mut [Option<PushArgs<Parts>>]) {
		for push in pushes {
			let Some(push) = push.take() else { continue; };
			let params = self.param_ids[&push.param_id];
			self.events.push(format!("push {} {:?} {}", params, push.dirty_state, push.data));
		}
	}
	fn finish(&mut self, finishes: &[FinishArgs]) {
		for finish in finishes {
			let params = self.param_ids[&finish.param_id];
			self.events.push(format!("finish {params}"));
		}
	}
	fn dirty_data(&mut self, dirtied: &[DirtyDataArgs<'_, Parts>]) {
		for dirty in dirtied {
			let params = self.param_ids[&dirty.param_id];
			self.events.push(format!("dirty {} {} {:?}", params, dirty.last_clean_tick, dirty.diff));
		}
	}
}

fn streaming_app() -> App {
	let mut app = App::new();
	app.add_plugins(BileDataPlugin);
	app.add_streaming_storage::<Parts>()
		.register_component_as::<dyn FulfillerAPI<Parts>, Producer>()
		.register_component_as::<dyn RequesterAPI<Parts>, Consumer>();
	app
}
fn gather_app() -> App {
	let mut app = App::new();
	app.add_plugins(BileDataPlugin);
	app.add_streaming_storage::<Parts>()
		.register_producer_gather::<Parts, Producer>()
		.register_component_as::<dyn RequesterAPI<Parts>, Consumer>();
	app
}

fn request(app: &mut App, node: Entity, params: u32, allowed_tick: DirtyState) -> StreamId {
	let (stream_id, param_id) = app.world_mut().run_system_once(move |mut requester: Requester<Parts>| requester.request(node, &[StorageRequestArgs { params: &params, allowed_tick }])[0]).unwrap();
	let mut consumer = app.world_mut().get_mut::<Consumer>(node).unwrap();
	consumer.param_ids.insert(param_id, params);
	consumer.by_param.insert(params, param_id);
	stream_id
}
fn cancel(app: &mut App, node: Entity, params: u32, latest: DirtyState, oldest: Option<u64>) {
	let param_id = app.world().get::<Consumer>(node).unwrap().by_param[&params];
	app.world_mut().run_system_once(move |mut requester: Requester<Parts>| requester.cancel(node, &[CancelArgs { param_id, latest, oldest }])).unwrap();
}
fn push(app: &mut App, stream_id: StreamId, data: u32) {
	app.world_mut().run_system_once(move |mut passer: DataPasser<Parts>| passer.push(&mut [Some(StoragePushArgs { stream_id, dirty_state: UP_TO_DATE, data })])).unwrap();
}
fn finish(app: &mut App, stream_id: StreamId) {
	app.world_mut().run_system_once(move |mut passer: DataPasser<Parts>| passer.finish(&[stream_id])).unwrap();
}
fn gather_push(app: &mut App, source: Entity, stream_id: StreamId, data: u32) {
	app.world_mut().run_system_once(move |mut passer: gather::DataPasser<Parts>| passer.push(&mut [Some(GatherPushArgs { source_entity: source, stream_id, dirty_state: UP_TO_DATE, data })])).unwrap();
}
fn gather_finish(app: &mut App, source: Entity, stream_id: StreamId) {
	app.world_mut().run_system_once(move |mut passer: gather::DataPasser<Parts>| passer.finish(&[GatherFinishArgs { source_entity: source, stream_id }])).unwrap();
}
fn mark_dirty(app: &mut App, source: Entity, params: u32, last_clean_tick: u64, diff: Option<u32>) {
	let param_id = app.world().get::<Producer>(source).unwrap().by_param[&params];
	app.world_mut().run_system_once(move |mut dirtier: DataDirtier<Parts>| dirtier.mark_dirty(&[DirtyDataArgs { param_id, last_clean_tick, diff: diff.as_ref() }])).unwrap();
}
fn events(app: &App, node: Entity) -> Vec<&str> {
	app.world().get::<Consumer>(node).unwrap().events.iter().map(String::as_str).collect()
}
fn producer(app: &App, node: Entity) -> &Producer {
	app.world().get::<Producer>(node).unwrap()
}

// ============================ Streaming ============================

#[test]
fn the_cheapest_node_streams_to_the_consumer_in_order() {
	let mut app = streaming_app();
	let expensive = app.world_mut().spawn(Producer::new(Some(2.0))).id();
	let cheap = app.world_mut().spawn(Producer::new(Some(1.0))).id();
	let a = app.world_mut().spawn(Consumer::default()).id();
	let stream = request(&mut app, a, 3, UP_TO_DATE);
	assert_eq!(producer(&app, cheap).requests, vec![(stream, 3, UP_TO_DATE)]);
	assert!(producer(&app, expensive).requests.is_empty());
	push(&mut app, stream, 10);
	push(&mut app, stream, 20);
	finish(&mut app, stream);
	assert_eq!(events(&app, a), vec!["push 3 UpToDate 10", "push 3 UpToDate 20", "finish 3"]);
}

#[test]
fn a_request_joins_the_stream_until_it_pushed() {
	let mut app = streaming_app();
	let source = app.world_mut().spawn(Producer::new(Some(1.0))).id();
	let a = app.world_mut().spawn(Consumer::default()).id();
	let b = app.world_mut().spawn(Consumer::default()).id();
	let c = app.world_mut().spawn(Consumer::default()).id();
	let first = request(&mut app, a, 3, UP_TO_DATE);
	assert_eq!(request(&mut app, b, 3, UP_TO_DATE), first);
	assert_eq!(producer(&app, source).requests.len(), 1);
	push(&mut app, first, 10);
	// nothing is kept, so a later request is a new stream
	let second = request(&mut app, c, 3, UP_TO_DATE);
	assert_ne!(second, first);
	assert_eq!(producer(&app, source).requests[1], (second, 3, UP_TO_DATE));
	push(&mut app, first, 20);
	finish(&mut app, first);
	push(&mut app, second, 30);
	assert_eq!(events(&app, a), vec!["push 3 UpToDate 10", "push 3 UpToDate 20", "finish 3"]);
	assert_eq!(events(&app, b), events(&app, a));
	assert_eq!(events(&app, c), vec!["push 3 UpToDate 30"]);
}

#[test]
fn dirty_reaches_the_nodes_with_data_and_does_not_cancel() {
	let mut app = streaming_app();
	let source = app.world_mut().spawn(Producer::new(Some(1.0))).id();
	let a = app.world_mut().spawn(Consumer::default()).id();
	let b = app.world_mut().spawn(Consumer::default()).id();
	let first = request(&mut app, a, 3, UP_TO_DATE);
	push(&mut app, first, 10);
	let second = request(&mut app, b, 3, UP_TO_DATE);
	mark_dirty(&mut app, source, 3, 4, Some(1));
	assert_eq!(events(&app, a), vec!["push 3 UpToDate 10", "dirty 3 4 Some(1)"]);
	assert!(events(&app, b).is_empty());
	assert!(producer(&app, source).cancels.is_empty());
	// a asks again and joins the stream that has not pushed yet
	assert_eq!(request(&mut app, a, 3, UP_TO_DATE), second);
	push(&mut app, second, 11);
	assert_eq!(events(&app, a).last(), Some(&"push 3 UpToDate 11"));
	assert_eq!(events(&app, b), vec!["push 3 UpToDate 11"]);
}

#[test]
#[should_panic(expected = "No fulfiller of bile_data::streaming::tests::Parts")]
fn a_request_no_fulfiller_can_take_panics() {
	let mut app = streaming_app();
	let a = app.world_mut().spawn(Consumer::default()).id();
	request(&mut app, a, 3, UP_TO_DATE);
}

// ============================ Cancelling ============================

#[test]
fn cancel_keeps_what_another_node_holds() {
	let mut app = streaming_app();
	let source = app.world_mut().spawn(Producer::new(Some(1.0))).id();
	let a = app.world_mut().spawn(Consumer::default()).id();
	let b = app.world_mut().spawn(Consumer::default()).id();
	let stream = request(&mut app, a, 3, UP_TO_DATE);
	request(&mut app, b, 3, UP_TO_DATE);
	cancel(&mut app, a, 3, UP_TO_DATE, None);
	assert!(producer(&app, source).cancels.is_empty());
	push(&mut app, stream, 10);
	assert!(events(&app, a).is_empty());
	assert_eq!(events(&app, b), vec!["push 3 UpToDate 10"]);
	// the last cancel reaches the node, midway through the stream
	cancel(&mut app, b, 3, UP_TO_DATE, None);
	assert_eq!(producer(&app, source).cancels, vec![(3, UP_TO_DATE, None)]);
	push(&mut app, stream, 20);
	assert_eq!(events(&app, b).len(), 1);
}

#[test]
fn cancel_only_reaches_what_nobody_holds() {
	let mut app = streaming_app();
	let source = app.world_mut().spawn(Producer::new(Some(1.0))).id();
	let a = app.world_mut().spawn(Consumer::default()).id();
	let b = app.world_mut().spawn(Consumer::default()).id();
	request(&mut app, a, 3, UP_TO_DATE);
	let stream = request(&mut app, b, 3, dirty(5));
	assert_eq!(producer(&app, source).requests.len(), 2);
	cancel(&mut app, a, 3, UP_TO_DATE, None);
	assert_eq!(producer(&app, source).cancels, vec![(3, UP_TO_DATE, Some(6))]);
	push(&mut app, stream, 50);
	assert_eq!(events(&app, b), vec!["push 3 UpToDate 50"]);
}

// ============================ Gather ============================

#[test]
fn gather_asks_every_node_and_finishes_when_all_did() {
	let mut app = gather_app();
	let x = app.world_mut().spawn(Producer::new(Some(1.0))).id();
	let y = app.world_mut().spawn(Producer::new(Some(2.0))).id();
	let z = app.world_mut().spawn(Producer::new(None)).id();
	let a = app.world_mut().spawn(Consumer::default()).id();
	let stream = request(&mut app, a, 3, UP_TO_DATE);
	assert_eq!(producer(&app, x).requests, vec![(stream, 3, UP_TO_DATE)]);
	assert_eq!(producer(&app, y).requests, vec![(stream, 3, UP_TO_DATE)]);
	assert_eq!(producer(&app, z).requests, vec![(stream, 3, UP_TO_DATE)]);
	gather_push(&mut app, x, stream, 10);
	gather_finish(&mut app, x, stream);
	// a node that finished passes nothing
	gather_push(&mut app, x, stream, 90);
	assert_eq!(events(&app, a), vec!["push 3 UpToDate 10"]);
	gather_push(&mut app, z, stream, 20);
	gather_finish(&mut app, z, stream);
	assert_eq!(events(&app, a), vec!["push 3 UpToDate 10", "push 3 UpToDate 20"]);
	gather_finish(&mut app, y, stream);
	assert_eq!(events(&app, a), vec!["push 3 UpToDate 10", "push 3 UpToDate 20", "finish 3"]);
	cancel(&mut app, a, 3, UP_TO_DATE, None);
	assert_eq!(producer(&app, x).cancels, vec![(3, UP_TO_DATE, None)]);
	assert_eq!(producer(&app, y).cancels, vec![(3, UP_TO_DATE, None)]);
	assert_eq!(producer(&app, z).cancels, vec![(3, UP_TO_DATE, None)]);
}
