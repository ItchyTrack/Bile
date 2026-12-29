use bevy::prelude::*;
use bile_data::{
	BileDataPlugin,
	DataType,
	DirtyState,
	IdAllocator,
	RequestSchedule,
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
		DataSet,
		api::*,
		storage::{BileAddSimpleStorage, Costs, Storage},
	},
	streaming::{
		api as stream,
		gather::{BileRegisterGather, GatherCancels, GatherRequests, ProducerDirties, ProducerFailures, ProducerFinishes, ProducerPushes},
		storage::BileAddStreamingStorage,
	},
};

struct Number;
impl DataType for Number {
	type Params = u32;
	type Data = u32;
	type Diff = ();
}

fn request(param_id: RequesterParamId, params: u32) -> StorageRequestArgs<Number> {
	StorageRequestArgs { param_id, params, allowed_tick: DirtyState::UpToDate }
}

fn simple_reader<DT: DataType>(requests: Requests<DT>) -> impl Bundle {
	(requests, Cancels::<DT>::default(), Dirtied::<DT>::default(), Passed::<DT>::default(), Failed::<DT>::default())
}

fn stream_reader<DT: DataType>(requests: stream::Requests<DT>) -> impl Bundle {
	(
		requests,
		stream::Cancels::<DT>::default(),
		stream::Dirtied::<DT>::default(),
		stream::Pushed::<DT>::default(),
		stream::Finished::<DT>::default(),
		stream::Failed::<DT>::default(),
	)
}

fn cancel(world: &mut World, entity: Entity, args: &[RequesterCancelArgs]) {
	world.get_mut::<Cancels<Number>>(entity).unwrap().cancels.extend_from_slice(args);
}

fn stream_request(stream_id: stream::RequesterStreamId, param_id: stream::RequesterParamId, params: u32) -> stream::StorageRequestArgs<Number> {
	stream::StorageRequestArgs { stream_id, param_id, params, allowed_tick: DirtyState::UpToDate }
}

fn fulfiller<DT: DataType>() -> impl Bundle {
	(
		FulfillerCosts::<DT>::default(),
		FulfillerRequests::<DT>::default(),
		FulfillerCancels::<DT>::default(),
		Dirties::<DT>::default(),
		Passes::<DT>::default(),
		Failures::<DT>::default(),
	)
}

fn producer<DT: DataType>() -> impl Bundle {
	(
		ProducerPushes::<DT>::default(),
		ProducerFinishes::<DT>::default(),
		ProducerDirties::<DT>::default(),
		ProducerFailures::<DT>::default(),
	)
}

fn numbers() -> App {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_simple_storage::<Number>();
	app.add_systems(
		RequestSchedule,
		(
			(|costs: Res<Costs<Number>>, mut source: Single<&mut FulfillerCosts<Number>>| {
				source.costs.resize(costs.requests.len(), Some(1.0));
			})
			.in_set(DataSet::<Number>::ReturnCosts)
			.run_if(Costs::<Number>::pending),
			(|mut requests: Single<&mut FulfillerRequests<Number>>, mut source: Single<&mut Passes<Number>>| {
				source.passes.extend(requests.requests.drain(..).map(|request| StoragePassDataArgs {
					param_id: request.param_id,
					dirty_state: DirtyState::UpToDate,
					data: request.params,
				}));
			})
			.after(DataSet::<Number>::RequestData),
		),
	);
	app.world_mut().spawn(fulfiller::<Number>());
	app
}

#[test]
fn local_ids_are_remapped_and_shared_work_survives_one_requester_leaving() {
	let mut app = numbers();
	let mut a = Requests::<Number>::default();
	let mut b = Requests::<Number>::default();
	let mut a_ids = IdAllocator::<RequesterParamId>::default();
	let mut b_ids = IdAllocator::<RequesterParamId>::default();
	let other = a_ids.alloc();
	let a_id = a_ids.alloc();
	let b_id = b_ids.alloc();
	a.requests.push(request(other, 10));
	a.requests.push(request(a_id, 20));
	b.requests.push(request(b_id, 20));
	assert_eq!(other, b_id);
	assert_ne!(a_id, b_id);
	let a = app.world_mut().spawn(simple_reader(a)).id();
	let b = app.world_mut().spawn(simple_reader(b)).id();
	app.update();
	assert_eq!(app.world().resource::<StateTick>().current_tick(), 1);
	for (entity, id) in [(a, a_id), (b, b_id)] {
		let passed = &app.world().get::<Passed<Number>>(entity).unwrap().passed;
		assert_eq!(passed.iter().find(|p| p.param_id == id).unwrap().data, 20);
	}
	app.world_mut().despawn(a);
	flush(app.world_mut());
	let storage = app.world().resource::<Storage<Number>>();
	assert_eq!(storage.get(&10), None);
	assert_eq!(storage.get(&20), Some((DirtyState::UpToDate, 20)));
	cancel(app.world_mut(), b, &[RequesterCancelArgs { param_id: b_id, range: CancelRange::ALL }]);
	flush(app.world_mut());
	assert!(app.world().resource::<Storage<Number>>().params.is_empty());
	assert_eq!(app.world().resource::<StateTick>().current_tick(), 1);
}

#[test]
fn a_cancelled_local_id_cannot_deliver_to_its_replacement() {
	let mut app = numbers();
	let mut ids = IdAllocator::<RequesterParamId>::default();
	let mut requests = Requests::<Number>::default();
	let first = ids.alloc();
	ids.free(first);
	let second = ids.alloc();
	assert_ne!(first, second);
	requests.requests.push(request(second, 10));
	let entity = app.world_mut().spawn(simple_reader(requests)).id();
	flush(app.world_mut());
	let passed = &app.world().get::<Passed<Number>>(entity).unwrap().passed;
	assert_eq!(passed.len(), 1);
	assert_eq!(passed[0].param_id, second);
}

#[test]
fn gathered_streams_finish_after_all_producers_and_keep_local_ids() {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_streaming_storage::<Number>().register_gather::<Number>();
	let producers = [0, 1].map(|_| app.world_mut().spawn(producer::<Number>()).id());
	let mut a = stream::Requests::<Number>::default();
	let mut b = stream::Requests::<Number>::default();
	let mut a_pids = IdAllocator::<stream::RequesterParamId>::default();
	let mut a_sids = IdAllocator::<stream::RequesterStreamId>::default();
	let mut b_pids = IdAllocator::<stream::RequesterParamId>::default();
	let mut b_sids = IdAllocator::<stream::RequesterStreamId>::default();
	let a_other = (a_sids.alloc(), a_pids.alloc());
	a.requests.push(stream_request(a_other.0, a_other.1, 10));
	let a_ids = (a_sids.alloc(), a_pids.alloc());
	a.requests.push(stream_request(a_ids.0, a_ids.1, 20));
	let b_ids = (b_sids.alloc(), b_pids.alloc());
	b.requests.push(stream_request(b_ids.0, b_ids.1, 20));
	assert_ne!(a_ids, b_ids);
	let a = app.world_mut().spawn(stream_reader(a)).id();
	let b = app.world_mut().spawn(stream_reader(b)).id();
	flush(app.world_mut());
	let stream_id = {
		let shared = app.world().resource::<GatherRequests<Number>>();
		assert_eq!(shared.requests.len(), 2);
		shared.requests.iter().find(|r| r.params == 20).unwrap().stream_id
	};
	for (i, entity) in producers.into_iter().enumerate() {
		app.world_mut().get_mut::<ProducerPushes<Number>>(entity).unwrap().pushes.push(stream::StoragePushArgs {
			stream_id,
			dirty_state: DirtyState::UpToDate,
			data: i as u32,
		});
		app.world_mut().get_mut::<ProducerFinishes<Number>>(entity).unwrap().finishes.push(stream_id);
		flush(app.world_mut());
		for (reader, ids) in [(a, a_ids), (b, b_ids)] {
			let reply = app.world().get::<stream::Pushed<Number>>(reader).unwrap();
			let finished = app.world().get::<stream::Finished<Number>>(reader).unwrap();
			assert_eq!(finished.finishes.len(), i);
			assert_eq!(reply.pushes.len(), i + 1);
			let push = &reply.pushes[i];
			assert_eq!((push.stream_id, push.param_id), ids);
			assert_eq!(push.data, i as u32);
			if i == 1 {
				assert_eq!((finished.finishes[0].stream_id, finished.finishes[0].param_id), ids);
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
	let mut ids = IdAllocator::<RequesterParamId>::default();
	let id = ids.alloc();
	requests.requests.push(StorageRequestArgs { param_id: id, params: 4, allowed_tick: DirtyState::UpToDate });
	let entity = app.world_mut().spawn(simple_reader(requests)).id();
	let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
	loop {
		app.update();
		if !app.world().get::<Passed<Sum>>(entity).unwrap().passed.is_empty() {
			break;
		}
		assert!(std::time::Instant::now() < deadline, "sum did not arrive");
	}
	assert_eq!(app.world().get::<Passed<Sum>>(entity).unwrap().passed[0].data, 9);
	let world = app.world_mut();
	let param_id = world.resource::<Storage<Number>>().params.id(&5).unwrap();
	let tick = world.resource::<StateTick>().dirtied_tick();
	world.query::<&mut Dirties<Number>>().single_mut(world).unwrap().dirtied.push(DirtyDataArgs { param_id, diff: None });
	app.update();
	let dirty = &app.world().get::<Dirtied<Sum>>(entity).unwrap().dirtied;
	assert_eq!(dirty.len(), 1);
	assert_eq!(dirty[0].param_id, id);
	assert_eq!(app.world().resource::<Storage<Sum>>().get(&4).unwrap().0, DirtyState::Dirty(tick));
}

#[test]
fn a_gather_without_producers_finishes_in_the_same_tick() {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_streaming_storage::<Number>().register_gather::<Number>();
	let mut requests = stream::Requests::<Number>::default();
	let mut pids = IdAllocator::<stream::RequesterParamId>::default();
	let mut sids = IdAllocator::<stream::RequesterStreamId>::default();
	let (stream_id, param_id) = (sids.alloc(), pids.alloc());
	requests.requests.push(stream_request(stream_id, param_id, 42));
	let entity = app.world_mut().spawn(stream_reader(requests)).id();
	app.update();
	let replies = app.world().get::<stream::Pushed<Number>>(entity).unwrap();
	let finished = app.world().get::<stream::Finished<Number>>(entity).unwrap();
	assert!(replies.pushes.is_empty());
	assert_eq!(finished.finishes.len(), 1);
	assert_eq!((finished.finishes[0].stream_id, finished.finishes[0].param_id), (stream_id, param_id));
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
		let mut pids = IdAllocator::<stream::RequesterParamId>::default();
		let mut sids = IdAllocator::<stream::RequesterStreamId>::default();
		let stream_id = sids.alloc();
		requests.requests.push(stream::StorageRequestArgs { stream_id, param_id: pids.alloc(), params: 12, allowed_tick: DirtyState::UpToDate });
		let reader = app.world_mut().spawn(stream_reader(requests)).id();
		let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
		while app.world().get::<stream::Finished<Sum>>(reader).unwrap().finishes.is_empty() {
			app.update();
			assert!(std::time::Instant::now() < deadline, "stream did not finish (gather = {gather})");
		}
		app.update();
		let replies = app.world().get::<stream::Pushed<Sum>>(reader).unwrap();
		let finished = app.world().get::<stream::Finished<Sum>>(reader).unwrap();
		assert_eq!(finished.finishes.len(), 1);
		assert_eq!(finished.finishes[0].stream_id, stream_id);
		assert_eq!(replies.pushes.iter().map(|push| push.data).collect::<Vec<_>>(), [12, 13]);
	}
}

#[test]
fn only_the_last_subscriber_cancels_the_upstream_stream() {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_streaming_storage::<Number>().register_gather::<Number>();
	let producer = app.world_mut().spawn(producer::<Number>()).id();
	let [first, second] = [0, 1].map(|_| {
		let mut requests = stream::Requests::<Number>::default();
		let mut pids = IdAllocator::<stream::RequesterParamId>::default();
		let mut sids = IdAllocator::<stream::RequesterStreamId>::default();
		requests.requests.push(stream_request(sids.alloc(), pids.alloc(), 10));
		app.world_mut().spawn(stream_reader(requests)).id()
	});
	flush(app.world_mut());
	let upstream = {
		let mut source = app.world_mut().resource_mut::<GatherRequests<Number>>();
		assert_eq!(source.requests.len(), 1);
		source.requests.pop().unwrap()
	};

	app.world_mut().despawn(first);
	flush(app.world_mut());
	assert!(app.world().resource::<GatherCancels<Number>>().cancels.is_empty());

	app.world_mut().despawn(second);
	flush(app.world_mut());
	let source = app.world().resource::<GatherCancels<Number>>();
	assert_eq!(source.cancels, [stream::CancelArgs { param_id: upstream.param_id, range: CancelRange::ALL }]);
}

#[test]
#[should_panic(expected = "expected one cost per request")]
fn storage_rejects_an_incomplete_cost_batch() {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_simple_storage::<Number>();
	app.world_mut().spawn(fulfiller::<Number>());
	let mut requests = Requests::<Number>::default();
	let mut ids = IdAllocator::<RequesterParamId>::default();
	requests.requests.push(request(ids.alloc(), 10));
	app.world_mut().spawn(simple_reader(requests));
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
	let source = app.world_mut().spawn(producer::<Number>()).id();
	let mut requests = Requests::<Sum>::default();
	let mut ids = IdAllocator::<RequesterParamId>::default();
	requests.requests.push(StorageRequestArgs { param_id: ids.alloc(), params: 1, allowed_tick: DirtyState::UpToDate });
	let reader = app.world_mut().spawn(simple_reader(requests)).id();
	app.update();
	assert!(app.world().resource::<GatherRequests<Number>>().requests.is_empty());
	app.update();
	let stream_id = app.world_mut().resource_mut::<GatherRequests<Number>>().requests.pop().expect("upstream request in the next request stage").stream_id;
	app.world_mut().get_mut::<ProducerPushes<Number>>(source).unwrap().pushes.push(stream::StoragePushArgs {
		stream_id,
		dirty_state: DirtyState::UpToDate,
		data: 5,
	});
	app.update();
	assert!(app.world().get::<Passed<Sum>>(reader).unwrap().passed.is_empty());

	app.world_mut().get_mut::<ProducerPushes<Number>>(source).unwrap().pushes.push(stream::StoragePushArgs {
		stream_id,
		dirty_state: DirtyState::UpToDate,
		data: 7,
	});
	app.world_mut().get_mut::<ProducerFinishes<Number>>(source).unwrap().finishes.push(stream_id);
	let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
	while app.world().get::<Passed<Sum>>(reader).unwrap().passed.is_empty() {
		app.update();
		assert!(std::time::Instant::now() < deadline, "collected stream did not arrive");
	}
	assert_eq!(app.world().get::<Passed<Sum>>(reader).unwrap().passed[0].data, 12);
}

#[test]
fn failures_preserve_past_snapshots_regardless_of_the_request_cutoff() {
	for oldest in [None, Some(bile_data::setup::DirtiedTick(1)), Some(bile_data::setup::DirtiedTick(99))] {
		let mut app = numbers();
		let mut requests = Requests::<Number>::default();
		let mut ids = IdAllocator::<RequesterParamId>::default();
		requests.requests.push(request(ids.alloc(), 42));
		let reader = app.world_mut().spawn(simple_reader(requests)).id();
		for _ in 0..3 {
			app.update();
		}
		let world = app.world_mut();
		let tick = world.resource::<StateTick>().dirtied_tick();
		let param_id = world.resource::<Storage<Number>>().params.id(&42).unwrap();
		world.query::<&mut Failures<Number>>().single_mut(world).unwrap().fails.push(FailArgs { param_id, oldest });
		app.update();
		assert_eq!(app.world().resource::<Storage<Number>>().get(&42), Some((DirtyState::Dirty(tick), 42)));
		assert_eq!(app.world().get::<Dirtied<Number>>(reader).unwrap().dirtied.len(), 1);
	}
}

#[test]
fn only_dirty_propagation_repeats() {
	use bile_data::{CancelSchedule, DirtyWork, PassDataSchedule, PropagateDirtySchedule, RequestSchedule};
	#[derive(Resource, Default)]
	struct Runs([usize; 4]);
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin))
		.init_resource::<Runs>()
		.add_systems(PropagateDirtySchedule, |mut runs: ResMut<Runs>, work: Res<DirtyWork>| {
			runs.0[0] += 1;
			if runs.0[0] < 3 {
				work.propagate_again();
			}
		})
		.add_systems(CancelSchedule, |mut runs: ResMut<Runs>| runs.0[1] += 1)
		.add_systems(RequestSchedule, |mut runs: ResMut<Runs>| runs.0[2] += 1)
		.add_systems(PassDataSchedule, |mut runs: ResMut<Runs>| runs.0[3] += 1);
	app.update();
	assert_eq!(app.world().resource::<Runs>().0, [3, 1, 1, 1]);
	assert_eq!(app.world().resource::<StateTick>().current_tick(), 1);
	app.update();
	assert_eq!(app.world().resource::<Runs>().0, [4, 2, 2, 2]);
	assert_eq!(app.world().resource::<StateTick>().current_tick(), 2);
}

#[test]
fn replacing_a_request_column_releases_the_previous_subscription() {
	let mut app = numbers();
	let mut requests = Requests::<Number>::default();
	let mut ids = IdAllocator::<RequesterParamId>::default();
	requests.requests.push(request(ids.alloc(), 1));
	let reader = app.world_mut().spawn(simple_reader(requests)).id();
	app.update();
	let mut replacement = Requests::<Number>::default();
	replacement.requests.push(request(ids.alloc(), 2));
	app.world_mut().entity_mut(reader).insert(replacement);
	app.update();
	let storage = app.world().resource::<Storage<Number>>();
	assert!(storage.get(&1).is_none());
	assert!(storage.get(&2).is_some());
}

#[test]
fn a_late_subscriber_starts_a_new_stream_after_the_first_push() {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_streaming_storage::<Number>().register_gather::<Number>();
	let producer = app.world_mut().spawn(producer::<Number>()).id();
	let mut first = stream::Requests::<Number>::default();
	let mut pids = IdAllocator::<stream::RequesterParamId>::default();
	let mut sids = IdAllocator::<stream::RequesterStreamId>::default();
	let id = pids.alloc();
	pids.free(id);
	first.requests.push(stream_request(sids.alloc(), pids.alloc(), 42));
	app.world_mut().spawn(stream_reader(first));
	app.update();
	let stream_id = app.world_mut().resource_mut::<GatherRequests<Number>>().requests.pop().unwrap().stream_id;
	app.world_mut().get_mut::<ProducerPushes<Number>>(producer).unwrap().pushes.push(stream::StoragePushArgs {
		stream_id,
		dirty_state: DirtyState::UpToDate,
		data: 1,
	});
	app.update();
	let mut late = stream::Requests::<Number>::default();
	let mut late_pids = IdAllocator::<stream::RequesterParamId>::default();
	let mut late_sids = IdAllocator::<stream::RequesterStreamId>::default();
	late.requests.push(stream_request(late_sids.alloc(), late_pids.alloc(), 42));
	app.world_mut().spawn(stream_reader(late));
	app.update();
	let source = app.world().resource::<GatherRequests<Number>>();
	assert_eq!(source.requests.len(), 1);
	assert_ne!(source.requests[0].stream_id, stream_id);
}

#[test]
fn dirty_notifications_cross_simple_and_gather_in_one_tick() {
	use bile_data::{PropagateDirtySchedule, simple, streaming};

	let mut app = numbers();
	app.add_streaming_storage::<Number>().register_gather::<Number>();
	let mut requests = Requests::<Number>::default();
	let mut ids = IdAllocator::<RequesterParamId>::default();
	let first = ids.alloc();
	let last = ids.alloc();
	requests.requests.push(request(first, 1));
	requests.requests.push(request(last, 2));
	let reader = app.world_mut().spawn(simple_reader(requests)).id();
	let mut streams = stream::Requests::<Number>::default();
	let mut pids = IdAllocator::<stream::RequesterParamId>::default();
	let mut sids = IdAllocator::<stream::RequesterStreamId>::default();
	streams.requests.push(stream_request(sids.alloc(), pids.alloc(), 3));
	let producer = app.world_mut().spawn((producer::<Number>(), stream_reader(streams))).id();
	app.update();
	let upstream = app.world_mut().resource_mut::<GatherRequests<Number>>().requests.pop().unwrap();
	app.world_mut().get_mut::<ProducerFinishes<Number>>(producer).unwrap().finishes.push(upstream.stream_id);
	app.update();

	// Both forwarding systems run after the destination has drained its column.
	let storage = app.world().resource::<Storage<Number>>();
	let start = storage.params.id(&1).unwrap();
	let end = storage.params.id(&2).unwrap();
	app.add_systems(
		PropagateDirtySchedule,
		(
			(move |mut input: Single<&mut Dirtied<Number>>, mut output: Single<&mut ProducerDirties<Number>>| {
				input.dirtied.retain(|dirty| {
					if dirty.param_id != first {
						return true;
					}
					output.dirtied.push(stream::DirtyDataArgs { param_id: upstream.param_id, diff: None });
					false
				});
			})
			.after(simple::DataSet::<Number>::PropagateDirty)
			.after(streaming::DataSet::<Number>::PropagateDirty),
			(move |mut input: Single<&mut stream::Dirtied<Number>>, mut output: Single<&mut Dirties<Number>>| {
				for _ in input.dirtied.drain(..) {
					output.dirtied.push(DirtyDataArgs { param_id: end, diff: None });
				}
			})
			.after(streaming::DataSet::<Number>::PropagateDirty)
			.after(simple::DataSet::<Number>::PropagateDirty),
		),
	);
	let world = app.world_mut();
	let tick = world.resource::<StateTick>().dirtied_tick();
	world.query::<&mut Dirties<Number>>().single_mut(world).unwrap().dirtied.push(DirtyDataArgs { param_id: start, diff: None });
	app.update();
	let replies = app.world().get::<Dirtied<Number>>(reader).unwrap();
	assert_eq!(replies.dirtied.len(), 1);
	assert_eq!(replies.dirtied[0].param_id, last);
	assert_eq!(app.world().resource::<Storage<Number>>().get(&2).unwrap().0, DirtyState::Dirty(tick));
}

#[test]
fn cancelling_a_newer_request_keeps_older_subscriptions_alive() {
	use bile_data::setup::DirtiedTick;

	let mut app = numbers();
	let mut requests = Requests::<Number>::default();
	let mut ids = IdAllocator::<RequesterParamId>::default();
	let id = ids.alloc();
	requests.requests.push(StorageRequestArgs { param_id: id, params: 1, allowed_tick: DirtyState::Dirty(DirtiedTick(1)) });
	requests.requests.push(request(id, 1));
	let reader = app.world_mut().spawn(simple_reader(requests)).id();
	app.update();
	let upstream = app.world().resource::<Storage<Number>>().params.id(&1).unwrap();
	cancel(app.world_mut(), reader, &[RequesterCancelArgs { param_id: id, range: CancelRange::after(Some(DirtiedTick(1))) }]);
	app.update();
	let world = app.world_mut();
	world.query::<&mut Dirties<Number>>().single_mut(world).unwrap().dirtied.push(DirtyDataArgs { param_id: upstream, diff: None });
	app.update();
	assert_eq!(app.world().get::<Dirtied<Number>>(reader).unwrap().dirtied.len(), 1);
	cancel(app.world_mut(), reader, &[RequesterCancelArgs { param_id: id, range: CancelRange::ALL }]);
	app.update();
	assert!(app.world().resource::<Storage<Number>>().params.is_empty());
}

#[test]
fn a_late_async_stream_gets_a_complete_run() {
	for gather in [false, true] {
		let mut app = App::new();
		app.add_plugins((MinimalPlugins, BileDataPlugin)).add_streaming_storage::<Number>();
		let (tx, rx) = std::sync::mpsc::channel();
		let produce = move |sender: StreamSender<Number>| {
			tx.send(sender).unwrap();
			async {}
		};
		if gather {
			app.compute_gather::<Number>().run(produce);
		} else {
			app.compute_stream::<Number>().run(produce);
		}
		let subscribe = |app: &mut App| {
			let mut requests = stream::Requests::<Number>::default();
			let mut pids = IdAllocator::<stream::RequesterParamId>::default();
			let mut sids = IdAllocator::<stream::RequesterStreamId>::default();
			requests.requests.push(stream_request(sids.alloc(), pids.alloc(), 42));
			app.world_mut().spawn(stream_reader(requests)).id()
		};
		let first = subscribe(&mut app);
		app.update();
		let sender = rx.try_recv().unwrap();
		sender.push(1);
		app.update();
		let late = subscribe(&mut app);
		sender.push(2);
		drop(sender);
		app.update();
		assert_eq!(app.world().get::<stream::Pushed<Number>>(first).unwrap().pushes.len(), 2);
		assert!(app.world().get::<stream::Pushed<Number>>(late).unwrap().pushes.is_empty());
		assert!(app.world().get::<stream::Finished<Number>>(late).unwrap().finishes.is_empty());
		assert!(app.world().get::<stream::Dirtied<Number>>(late).unwrap().dirtied.is_empty());
		let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
		while app.world().get::<stream::Finished<Number>>(late).unwrap().finishes.is_empty() {
			app.update();
			if let Ok(sender) = rx.try_recv() {
				sender.push(1);
				sender.push(2);
			}
			assert!(std::time::Instant::now() < deadline);
		}
		let replies = app.world().get::<stream::Pushed<Number>>(late).unwrap();
		let finished = app.world().get::<stream::Finished<Number>>(late).unwrap();
		assert_eq!(replies.pushes.iter().map(|p| p.data).collect::<Vec<_>>(), [1, 2]);
		assert_eq!(finished.finishes.len(), 1);
	}
}

#[test]
fn a_partial_async_result_leaves_fresher_requests_runnable() {
	use bile_data::setup::DirtiedTick;

	let mut app = numbers();
	let (tx, rx) = std::sync::mpsc::channel();
	app.add_simple_storage::<Sum>().compute_simple::<Sum>().before::<Simple<Number>>(|&n| n).run(
		move |_: Before<Simple<Number>>, sender: SimpleSender<Sum>| {
			tx.send(sender).unwrap();
			async {}
		},
	);
	let mut requests = Requests::<Sum>::default();
	let mut ids = IdAllocator::<RequesterParamId>::default();
	let id = ids.alloc();
	requests.requests.push(StorageRequestArgs { param_id: id, params: 7, allowed_tick: DirtyState::Dirty(DirtiedTick(0)) });
	let reader = app.world_mut().spawn(simple_reader(requests)).id();
	for _ in 0..3 {
		app.update();
	}
	let sender = rx.try_recv().unwrap();
	let world = app.world_mut();
	let param_id = world.resource::<Storage<Number>>().params.id(&7).unwrap();
	world.query::<&mut Dirties<Number>>().single_mut(world).unwrap().dirtied.push(DirtyDataArgs { param_id, diff: None });
	world.get_mut::<Requests<Sum>>(reader).unwrap().requests.push(StorageRequestArgs { param_id: id, params: 7, allowed_tick: DirtyState::UpToDate });
	sender.pass(1);
	app.update();
	assert_eq!(app.world().get::<Passed<Sum>>(reader).unwrap().passed[0].data, 1);
	for _ in 0..3 {
		app.update();
	}
	rx.try_recv().expect("a second run for the fresher request").pass(2);
	app.update();
	assert_eq!(app.world().get::<Passed<Sum>>(reader).unwrap().passed[1].data, 2);
}

#[test]
fn a_partially_delivered_stream_is_invalidated_before_it_finishes() {
	let mut app = numbers();
	let (tx, rx) = std::sync::mpsc::channel();
	app.add_streaming_storage::<Sum>().compute_stream::<Sum>().before::<Simple<Number>>(|&n| n).run(
		move |_: Before<Simple<Number>>, sender: StreamSender<Sum>| {
			tx.send(sender).unwrap();
			async {}
		},
	);
	let mut requests = stream::Requests::<Sum>::default();
	let mut pids = IdAllocator::<stream::RequesterParamId>::default();
	let mut sids = IdAllocator::<stream::RequesterStreamId>::default();
	let (stream_id, param_id) = (sids.alloc(), pids.alloc());
	requests.requests.push(stream::StorageRequestArgs { stream_id, param_id, params: 7, allowed_tick: DirtyState::UpToDate });
	let reader = app.world_mut().spawn(stream_reader(requests)).id();
	for _ in 0..3 {
		app.update();
	}
	let sender = rx.try_recv().unwrap();
	sender.push(1);
	app.update();
	let world = app.world_mut();
	let upstream = world.resource::<Storage<Number>>().params.id(&7).unwrap();
	world.query::<&mut Dirties<Number>>().single_mut(world).unwrap().dirtied.push(DirtyDataArgs { param_id: upstream, diff: None });
	app.update();
	let replies = app.world().get::<stream::Dirtied<Sum>>(reader).unwrap();
	let finished = app.world().get::<stream::Finished<Sum>>(reader).unwrap();
	assert_eq!(replies.dirtied.len(), 1);
	assert_eq!(replies.dirtied[0].param_id, param_id);
	assert_eq!(finished.finishes[0].stream_id, stream_id);
	assert!(sender.is_cancelled());
}

#[test]
fn a_custom_query_source_can_deliver_a_deferred_response() {
	use bevy::ecs::system::SystemParamItem;
	use bile_data::{
		ArenaId,
		ParamId,
		async_compute::{CompletedBatch, QuerySource},
		setup::DirtiedTick,
	};
	use rustc_hash::FxHashMap;
	use smallvec::SmallVec;

	#[derive(Resource, Default)]
	struct Deferred(Option<u32>);
	impl QuerySource for Deferred {
		type Access = ResMut<'static, Self>;
		type DirtyAccess = ();
		type Params = u32;
		type Output = u32;

		fn register_and_spawn_slot(app: &mut App) -> Entity { app.init_resource::<Self>().world_mut().spawn_empty().id() }

		fn acquire(
			access: &mut SystemParamItem<'_, '_, Self::Access>, _: Entity, requests: &[(&u32, DirtyState)],
		) -> SmallVec<[(ParamId, Option<(u32, DirtyState)>); 1]> {
			assert_eq!(requests.len(), 1);
			access.0 = Some(*requests[0].0);
			smallvec::smallvec![(ParamId::from_parts(0, 1), None)]
		}

		fn release(_: &mut SystemParamItem<'_, '_, Self::Access>, _: Entity, _: &[(ParamId, DirtyState)]) {}

		fn drain_dirtied(_: &mut SystemParamItem<'_, '_, Self::DirtyAccess>, _: Entity, out: &mut FxHashMap<ParamId, DirtiedTick>) { out.clear(); }

		fn drain_completed(access: &mut SystemParamItem<'_, '_, Self::Access>, _: Entity, out: &mut CompletedBatch<ParamId, u32>) {
			out.clear();
			if let Some(data) = access.0.take() {
				out.push(ParamId::from_parts(0, 1), DirtyState::UpToDate, data);
			}
		}
	}

	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_simple_storage::<Number>().compute_simple::<Number>().before::<Deferred>(|&n| n).run(
		|input: Before<Deferred>, sender: SimpleSender<Number>| {
			sender.pass(*input);
			async {}
		},
	);
	let mut requests = Requests::<Number>::default();
	let mut ids = IdAllocator::<RequesterParamId>::default();
	requests.requests.push(request(ids.alloc(), 11));
	let reader = app.world_mut().spawn(simple_reader(requests)).id();
	app.update();
	app.update();
	assert_eq!(app.world().get::<Passed<Number>>(reader).unwrap().passed.len(), 1);
}

#[test]
fn cancelling_submitted_work_preserves_unrelated_queued_requests() {
	let mut app = numbers();
	app.add_streaming_storage::<Number>().register_gather::<Number>();
	let producer = app.world_mut().spawn(producer::<Number>()).id();
	let mut simple = Requests::<Number>::default();
	let mut simple_ids = IdAllocator::<RequesterParamId>::default();
	let mut streaming = stream::Requests::<Number>::default();
	let mut stream_pids = IdAllocator::<stream::RequesterParamId>::default();
	let mut stream_sids = IdAllocator::<stream::RequesterStreamId>::default();
	let old = simple_ids.alloc();
	simple.requests.push(request(old, 1));
	let old_stream_param = stream_pids.alloc();
	streaming.requests.push(stream_request(stream_sids.alloc(), old_stream_param, 1));
	let reader = app.world_mut().spawn((simple_reader(simple), stream_reader(streaming))).id();
	app.update();
	let world = app.world_mut();
	let previous = world.resource_mut::<GatherRequests<Number>>().requests.pop().unwrap();
	let mut simple = world.get_mut::<Requests<Number>>(reader).unwrap();
	let next = simple_ids.alloc();
	simple.requests.push(request(next, 2));
	cancel(world, reader, &[RequesterCancelArgs { param_id: old, range: CancelRange::ALL }]);
	let (mut streaming, mut output) = world.query::<(&mut stream::Requests<Number>, &mut stream::Cancels<Number>)>().get_mut(world, reader).unwrap();
	streaming.requests.push(stream_request(stream_sids.alloc(), stream_pids.alloc(), 2));
	output.cancels.push(stream::RequesterCancelArgs { param_id: old_stream_param, range: CancelRange::ALL });
	app.update();

	let world = app.world();
	assert!(world.resource::<Storage<Number>>().get(&1).is_none());
	let passed = world.get::<Passed<Number>>(reader).unwrap().passed.last().unwrap();
	assert_eq!((passed.param_id, passed.data), (next, 2));
	let source = world.resource::<GatherCancels<Number>>();
	assert_eq!(source.cancels, [stream::CancelArgs { param_id: previous.param_id, range: CancelRange::ALL }]);
	let source = world.resource::<GatherRequests<Number>>();
	assert_eq!(source.requests.len(), 1);
	assert_eq!(source.requests[0].params, 2);
}

#[test]
fn async_dirty_propagation_leaves_request_and_completion_columns_available() {
	use bevy::ecs::system::{RunSystemOnce, StaticSystemParam};
	use bile_data::async_compute::QuerySource;

	// Bevy rejects overlapping mutable accesses when initializing this system.
	fn check_access(
		_: StaticSystemParam<<Simple<Number> as QuerySource>::DirtyAccess>, _: StaticSystemParam<<Stream<Number> as QuerySource>::DirtyAccess>,
		_: Query<(&mut Requests<Number>, &mut Cancels<Number>, &mut Passed<Number>, &mut Failed<Number>)>,
		_: Query<(&mut stream::Requests<Number>, &mut stream::Cancels<Number>, &mut stream::Pushed<Number>, &mut stream::Finished<Number>)>,
	) {
	}

	let mut world = World::new();
	world.init_resource::<StateTick>();
	world.run_system_once(check_access).unwrap();
}

#[test]
fn bidding_only_marks_the_cost_column_changed() {
	let mut world = World::new();
	let source = world.spawn(fulfiller::<Number>()).id();
	world.clear_trackers();
	world.get_mut::<FulfillerCosts<Number>>(source).unwrap().costs.push(Some(1.0));

	let source = world.entity(source);
	assert!(source.get_ref::<FulfillerCosts<Number>>().unwrap().is_changed());
	assert!(!source.get_ref::<FulfillerRequests<Number>>().unwrap().is_changed());
	assert!(!source.get_ref::<FulfillerCancels<Number>>().unwrap().is_changed());
	assert!(!source.get_ref::<Passes<Number>>().unwrap().is_changed());
	assert!(!source.get_ref::<Dirties<Number>>().unwrap().is_changed());
	assert!(!source.get_ref::<Failures<Number>>().unwrap().is_changed());
}

#[test]
fn streaming_failures_respect_cutoffs_and_dirty_started_streams() {
	use bile_data::setup::DirtiedTick;

	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_streaming_storage::<Number>();
	app.add_systems(
		RequestSchedule,
		(|costs: Res<bile_data::streaming::storage::Costs<Number>>, mut source: Single<&mut stream::FulfillerCosts<Number>>| {
			source.costs.resize(costs.requests.len(), Some(1.0));
		})
		.in_set(bile_data::streaming::DataSet::<Number>::ReturnCosts)
		.run_if(bile_data::streaming::storage::Costs::<Number>::pending),
	);
	let source = app
		.world_mut()
		.spawn((
			stream::FulfillerCosts::<Number>::default(),
			stream::FulfillerRequests::<Number>::default(),
			stream::FulfillerCancels::<Number>::default(),
			stream::Dirties::<Number>::default(),
			stream::Pushes::<Number>::default(),
			stream::Finishes::<Number>::default(),
			stream::Failures::<Number>::default(),
		))
		.id();

	let before = DirtyState::Dirty(DirtiedTick(5));
	let mut pids = IdAllocator::<stream::RequesterParamId>::default();
	let mut sids = IdAllocator::<stream::RequesterStreamId>::default();
	let old_param = pids.alloc();
	let new_param = pids.alloc();
	let mut old_reqs = stream::Requests::<Number>::default();
	old_reqs.requests.push(stream::StorageRequestArgs { stream_id: sids.alloc(), param_id: old_param, params: 7, allowed_tick: before });
	let mut new_reqs = stream::Requests::<Number>::default();
	new_reqs.requests.push(stream::StorageRequestArgs { stream_id: sids.alloc(), param_id: new_param, params: 7, allowed_tick: DirtyState::UpToDate });
	let old_reader = app.world_mut().spawn(stream_reader(old_reqs)).id();
	let new_reader = app.world_mut().spawn(stream_reader(new_reqs)).id();
	flush(app.world_mut());

	let dispatched: Vec<_> = app.world_mut().get_mut::<stream::FulfillerRequests<Number>>(source).unwrap().requests.drain(..).collect();
	let old_stream = dispatched.iter().find(|r| r.allowed_tick == before).unwrap();
	let new_stream = dispatched.iter().find(|r| r.allowed_tick == DirtyState::UpToDate).unwrap();
	// Start the newer stream so failing it also sends a dirty notification.
	app.world_mut().get_mut::<stream::Pushes<Number>>(source).unwrap().pushes.push(stream::StoragePushArgs {
		stream_id: new_stream.stream_id,
		dirty_state: DirtyState::UpToDate,
		data: 1,
	});
	flush(app.world_mut());

	app.world_mut().get_mut::<stream::Failures<Number>>(source).unwrap().fails.push(stream::FailArgs {
		param_id: new_stream.param_id,
		oldest: Some(DirtiedTick(5)),
	});
	flush(app.world_mut());

	assert!(app.world().get::<stream::Failed<Number>>(old_reader).unwrap().failed.is_empty());
	assert!(app.world().get::<stream::Dirtied<Number>>(old_reader).unwrap().dirtied.is_empty());
	assert_eq!(
		app.world().get::<stream::Failed<Number>>(new_reader).unwrap().failed,
		[stream::RequesterFailArgs { param_id: new_param, oldest: Some(DirtiedTick(5)) }],
	);
	assert_eq!(app.world().get::<stream::Dirtied<Number>>(new_reader).unwrap().dirtied.len(), 1);

	// The older stream is unaffected and can still push and finish.
	app.world_mut().get_mut::<stream::Pushes<Number>>(source).unwrap().pushes.push(stream::StoragePushArgs {
		stream_id: old_stream.stream_id,
		dirty_state: before,
		data: 9,
	});
	app.world_mut().get_mut::<stream::Finishes<Number>>(source).unwrap().finishes.push(old_stream.stream_id);
	flush(app.world_mut());
	assert_eq!(app.world().get::<stream::Pushed<Number>>(old_reader).unwrap().pushes.len(), 1);
	assert_eq!(app.world().get::<stream::Finished<Number>>(old_reader).unwrap().finishes.len(), 1);
}

#[test]
fn gathered_stream_failure_drops_stream_and_ignores_late_producer_output() {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_streaming_storage::<Number>().register_gather::<Number>();
	let a = app.world_mut().spawn(producer::<Number>()).id();
	let b = app.world_mut().spawn(producer::<Number>()).id();
	let mut pids = IdAllocator::<stream::RequesterParamId>::default();
	let mut sids = IdAllocator::<stream::RequesterStreamId>::default();
	let param_id = pids.alloc();
	let mut reqs = stream::Requests::<Number>::default();
	reqs.requests.push(stream_request(sids.alloc(), param_id, 5));
	let reader = app.world_mut().spawn(stream_reader(reqs)).id();
	flush(app.world_mut());

	let upstream = app.world_mut().resource_mut::<GatherRequests<Number>>().requests.pop().unwrap();
	app.world_mut().get_mut::<ProducerFailures<Number>>(a).unwrap().fails.push(stream::FailArgs {
		param_id: upstream.param_id,
		oldest: None,
	});
	flush(app.world_mut());
	assert_eq!(
		app.world().get::<stream::Failed<Number>>(reader).unwrap().failed,
		[stream::RequesterFailArgs { param_id, oldest: None }],
	);

	// Late output from the other producer is dropped cleanly.
	app.world_mut().get_mut::<ProducerPushes<Number>>(b).unwrap().pushes.push(stream::StoragePushArgs {
		stream_id: upstream.stream_id,
		dirty_state: DirtyState::UpToDate,
		data: 123,
	});
	app.world_mut().get_mut::<ProducerFinishes<Number>>(b).unwrap().finishes.push(upstream.stream_id);
	flush(app.world_mut());
	assert!(app.world().get::<stream::Pushed<Number>>(reader).unwrap().pushes.is_empty());
	assert!(app.world().get::<stream::Finished<Number>>(reader).unwrap().finishes.is_empty());
}
