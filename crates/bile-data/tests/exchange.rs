use bevy::prelude::*;
use bile_data::{
	BileDataPlugin,
	DataType,
	DirtyState,
	Exchange,
	ExchangeSet,
	StateTick,
	async_compute::{
		Before,
		BileAddAsyncComputeGather,
		BileAddAsyncComputeSimple,
		BileAddAsyncComputeStream,
		Simple,
		SimpleSender,
		Stream,
		StreamSender,
	},
	cancel_range::CancelRange,
	flush,
	simple::{
		api::*,
		storage::{BileAddSimpleStorage, Costs, Storage},
	},
	streaming::{
		api as stream,
		gather::{BileRegisterGather, Producer},
		storage::BileAddStreamingStorage,
	},
};

struct Number;
impl DataType for Number {
	type Params = u32;
	type Data = u32;
	type Diff = ();
}

fn request(params: &u32) -> StorageRequestArgs<'_, Number> { StorageRequestArgs { params, allowed_tick: DirtyState::UpToDate } }

fn numbers() -> App {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_simple_storage::<Number>();
	app.add_systems(
		Exchange,
		(
			(|costs: Res<Costs<Number>>, mut source: Single<&mut Fulfiller<Number>>| {
				source.costs.resize(costs.requests.len(), Some(1.0));
			})
			.in_set(ExchangeSet::Cost)
			.run_if(Costs::<Number>::pending),
			(|mut source: Single<&mut Fulfiller<Number>>| {
				let source = &mut **source;
				source.passes.extend(source.requests.drain(..).map(|request| StoragePassDataArgs {
					param_id: request.param_id,
					dirty_state: DirtyState::UpToDate,
					data: request.params,
				}));
			})
			.in_set(ExchangeSet::Handle),
		),
	);
	app.world_mut().spawn(Fulfiller::<Number>::default());
	app
}

#[test]
fn local_ids_are_remapped_and_shared_work_survives_one_requester_leaving() {
	let mut app = numbers();
	let mut a = Requests::<Number>::default();
	let mut b = Requests::<Number>::default();
	let other = a.request(request(&10));
	let a_id = a.request(request(&20));
	let b_id = b.request(request(&20));
	assert_eq!(other, b_id);
	assert_ne!(a_id, b_id);
	let a = app.world_mut().spawn((a, Replies::<Number>::default())).id();
	let b = app.world_mut().spawn((b, Replies::<Number>::default())).id();
	app.update();
	assert_eq!(app.world().resource::<StateTick>().current_tick(), 1);
	for (entity, id) in [(a, a_id), (b, b_id)] {
		let passed = &app.world().get::<Replies<Number>>(entity).unwrap().passed;
		assert_eq!(passed.iter().find(|p| p.param_id == id).unwrap().data, 20);
	}
	app.world_mut().despawn(a);
	flush(app.world_mut());
	let storage = app.world().resource::<Storage<Number>>();
	assert_eq!(storage.get(&10), None);
	assert_eq!(storage.get(&20), Some((DirtyState::UpToDate, 20)));
	app.world_mut().get_mut::<Requests<Number>>(b).unwrap().cancel(&[CancelArgs { param_id: b_id, range: CancelRange::ALL }]);
	flush(app.world_mut());
	assert!(app.world().resource::<Storage<Number>>().params.is_empty());
	assert_eq!(app.world().resource::<StateTick>().current_tick(), 1);
}

#[test]
fn a_cancel_and_replacement_in_one_batch_only_delivers_the_replacement() {
	let mut app = numbers();
	let mut requests = Requests::<Number>::default();
	let first = requests.request(request(&10));
	requests.cancel(&[CancelArgs { param_id: first, range: CancelRange::ALL }]);
	let second = requests.request(request(&10));
	assert_ne!(first, second);
	let entity = app.world_mut().spawn((requests, Replies::<Number>::default())).id();
	flush(app.world_mut());
	let passed = &app.world().get::<Replies<Number>>(entity).unwrap().passed;
	assert_eq!(passed.len(), 1);
	assert_eq!(passed[0].param_id, second);
}

#[test]
fn gathered_streams_finish_after_all_producers_and_keep_local_ids() {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_streaming_storage::<Number>().register_gather::<Number>();
	let producers = [0, 1].map(|_| app.world_mut().spawn(Producer::<Number>::default()).id());
	let mut a = stream::Requests::<Number>::default();
	let mut b = stream::Requests::<Number>::default();
	a.request(&request(&10));
	let a_ids = a.request(&request(&20));
	let b_ids = b.request(&request(&20));
	assert_ne!(a_ids, b_ids);
	let a = app.world_mut().spawn((a, stream::Replies::<Number>::default())).id();
	let b = app.world_mut().spawn((b, stream::Replies::<Number>::default())).id();
	flush(app.world_mut());
	for (i, entity) in producers.into_iter().enumerate() {
		let mut producer = app.world_mut().get_mut::<Producer<Number>>(entity).unwrap();
		assert_eq!(producer.requests.len(), 2);
		let stream_id = producer.requests.iter().find(|r| r.params == 20).unwrap().stream_id;
		producer.pushes.push(stream::StoragePushArgs { stream_id, dirty_state: DirtyState::UpToDate, data: i as u32 });
		producer.finishes.push(stream_id);
		flush(app.world_mut());
		for (reader, ids) in [(a, a_ids), (b, b_ids)] {
			let reply = app.world().get::<stream::Replies<Number>>(reader).unwrap();
			assert_eq!(reply.finishes.len(), i);
			assert_eq!(reply.pushes.len(), i + 1);
			let push = &reply.pushes[i];
			assert_eq!((push.stream_id, push.param_id), ids);
			assert_eq!(push.data, i as u32);
			if i == 1 {
				assert_eq!((reply.finishes[0].stream_id, reply.finishes[0].param_id), ids);
			}
		}
	}
}

struct Sum;
impl DataType for Sum {
	type Params = u32;
	type Data = u32;
	type Diff = ();
}

async fn sum(a: Before<Simple<Number>>, b: Before<Simple<Number>>, sender: SimpleSender<Sum>) { sender.pass(*a + *b); }

#[test]
fn repeated_async_query_sources_have_independent_slots_and_propagate_dirties() {
	let mut app = numbers();
	app.add_simple_storage::<Sum>().compute_simple::<Sum>().before::<Simple<Number>>(|&n| n).before::<Simple<Number>>(|&n| n + 1).run(sum);
	let mut requests = Requests::<Sum>::default();
	let id = requests.request(StorageRequestArgs { params: &4, allowed_tick: DirtyState::UpToDate });
	let entity = app.world_mut().spawn((requests, Replies::<Sum>::default())).id();
	let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
	loop {
		app.update();
		if !app.world().get::<Replies<Sum>>(entity).unwrap().passed.is_empty() {
			break;
		}
		assert!(std::time::Instant::now() < deadline, "sum did not arrive");
	}
	assert_eq!(app.world().get::<Replies<Sum>>(entity).unwrap().passed[0].data, 9);
	let world = app.world_mut();
	let param_id = world.resource::<Storage<Number>>().params.id(&5).unwrap();
	let tick = world.resource::<StateTick>().dirtied_tick();
	world.query::<&mut Fulfiller<Number>>().single_mut(world).unwrap().dirtied.push(DirtyDataArgs { param_id, dirtied_tick: tick, diff: None });
	app.update();
	let dirty = &app.world().get::<Replies<Sum>>(entity).unwrap().dirtied;
	assert_eq!(dirty.len(), 1);
	assert_eq!((dirty[0].param_id, dirty[0].dirtied_tick), (id, tick));
}

#[test]
fn a_gather_without_producers_finishes_in_the_same_tick() {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_streaming_storage::<Number>().register_gather::<Number>();
	let mut requests = stream::Requests::<Number>::default();
	let (stream_id, param_id) = requests.request(&request(&42));
	let entity = app.world_mut().spawn((requests, stream::Replies::<Number>::default())).id();
	app.update();
	let replies = app.world().get::<stream::Replies<Number>>(entity).unwrap();
	assert!(replies.pushes.is_empty());
	assert_eq!(replies.finishes.len(), 1);
	assert_eq!((replies.finishes[0].stream_id, replies.finishes[0].param_id), (stream_id, param_id));
}

async fn emit(input: Before<Simple<Number>>, sender: StreamSender<Sum>) {
	sender.push(*input);
	sender.push(*input + 1);
}

#[test]
fn async_streams_deliver_all_parts_and_finish_once() {
	for gather in [false, true] {
		let mut app = numbers();
		app.add_streaming_storage::<Sum>();
		if gather {
			app.compute_gather::<Sum>().before::<Simple<Number>>(|&n| n).run(emit);
		} else {
			app.compute_stream::<Sum>().before::<Simple<Number>>(|&n| n).run(emit);
		}
		let mut requests = stream::Requests::<Sum>::default();
		let (stream_id, _) = requests.request(&StorageRequestArgs { params: &12, allowed_tick: DirtyState::UpToDate });
		let reader = app.world_mut().spawn((requests, stream::Replies::<Sum>::default())).id();
		let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
		while app.world().get::<stream::Replies<Sum>>(reader).unwrap().finishes.is_empty() {
			app.update();
			assert!(std::time::Instant::now() < deadline, "stream did not finish (gather = {gather})");
		}
		app.update();
		let replies = app.world().get::<stream::Replies<Sum>>(reader).unwrap();
		assert_eq!(replies.finishes.len(), 1);
		assert_eq!(replies.finishes[0].stream_id, stream_id);
		assert_eq!(replies.pushes.iter().map(|push| push.data).collect::<Vec<_>>(), [12, 13]);
	}
}

#[test]
fn only_the_last_subscriber_cancels_the_upstream_stream() {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_streaming_storage::<Number>().register_gather::<Number>();
	let producer = app.world_mut().spawn(Producer::<Number>::default()).id();
	let [first, second] = [0, 1].map(|_| {
		let mut requests = stream::Requests::<Number>::default();
		requests.request(&request(&10));
		app.world_mut().spawn((requests, stream::Replies::<Number>::default())).id()
	});
	flush(app.world_mut());
	let mut source = app.world_mut().get_mut::<Producer<Number>>(producer).unwrap();
	assert_eq!(source.requests.len(), 1);
	let upstream = source.requests.pop().unwrap();

	app.world_mut().despawn(first);
	flush(app.world_mut());
	assert!(app.world().get::<Producer<Number>>(producer).unwrap().cancels.is_empty());

	app.world_mut().despawn(second);
	flush(app.world_mut());
	let source = app.world().get::<Producer<Number>>(producer).unwrap();
	assert_eq!(source.cancels, [CancelArgs { param_id: upstream.param_id, range: CancelRange::ALL }]);
}

#[test]
#[should_panic(expected = "expected one cost per request")]
fn storage_rejects_an_incomplete_cost_batch() {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_simple_storage::<Number>();
	app.world_mut().spawn(Fulfiller::<Number>::default());
	let mut requests = Requests::<Number>::default();
	requests.request(request(&10));
	app.world_mut().spawn((requests, Replies::<Number>::default()));
	flush(app.world_mut());
}

#[test]
fn a_stream_input_is_ready_only_after_the_final_part() {
	async fn collect(parts: Before<Stream<Number>>, sender: SimpleSender<Sum>) { sender.pass(parts.iter().sum()); }

	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin))
		.add_streaming_storage::<Number>()
		.register_gather::<Number>()
		.add_simple_storage::<Sum>()
		.compute_simple::<Sum>()
		.before::<Stream<Number>>(|&n| n)
		.run(collect);
	let source = app.world_mut().spawn(Producer::<Number>::default()).id();
	let mut requests = Requests::<Sum>::default();
	requests.request(StorageRequestArgs { params: &1, allowed_tick: DirtyState::UpToDate });
	let reader = app.world_mut().spawn((requests, Replies::<Sum>::default())).id();
	app.update();
	let mut producer = app.world_mut().get_mut::<Producer<Number>>(source).unwrap();
	let stream_id = producer.requests.pop().expect("upstream request in the same tick").stream_id;
	producer.pushes.push(stream::StoragePushArgs { stream_id, dirty_state: DirtyState::UpToDate, data: 5 });
	app.update();
	assert!(app.world().get::<Replies<Sum>>(reader).unwrap().passed.is_empty());

	let mut producer = app.world_mut().get_mut::<Producer<Number>>(source).unwrap();
	producer.pushes.push(stream::StoragePushArgs { stream_id, dirty_state: DirtyState::UpToDate, data: 7 });
	producer.finishes.push(stream_id);
	let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
	while app.world().get::<Replies<Sum>>(reader).unwrap().passed.is_empty() {
		app.update();
		assert!(std::time::Instant::now() < deadline, "collected stream did not arrive");
	}
	assert_eq!(app.world().get::<Replies<Sum>>(reader).unwrap().passed[0].data, 12);
}
