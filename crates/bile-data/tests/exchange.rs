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
		fulfiller_api as fulfiller,
		requester_api as req,
		storage::{BileAddSimpleStorage, Storage},
	},
	streaming::{
		fulfiller_api as stream_fulfiller,
		gather::{BileRegisterGather, GatherCancels, GatherRequests, ProducerDirties, ProducerFailures, ProducerFinishes, ProducerPushes},
		requester_api as stream_req,
		storage::BileAddStreamingStorage,
	},
};

struct Number;
impl DataType for Number {
	type Params = u32;
	type Data = u32;
	type Diff = ();
}

fn request(param_id: req::RequesterParamId, params: u32) -> req::RequestArgs<Number> {
	req::RequestArgs { param_id, params, allowed_tick: DirtyState::UpToDate }
}

fn simple_reader<DT: DataType>(requests: req::Requests<DT>) -> impl Bundle {
	(requests, req::Cancels::<DT>::default(), req::Dirtied::<DT>::default(), req::Passed::<DT>::default(), req::Failed::<DT>::default())
}

fn stream_reader<DT: DataType>(requests: stream_req::Requests<DT>) -> impl Bundle {
	(
		requests,
		stream_req::Cancels::<DT>::default(),
		stream_req::Dirtied::<DT>::default(),
		stream_req::Pushed::<DT>::default(),
		stream_req::Finished::<DT>::default(),
		stream_req::Failed::<DT>::default(),
	)
}

fn cancel(world: &mut World, entity: Entity, args: &[req::CancelArgs]) {
	world.get_mut::<req::Cancels<Number>>(entity).unwrap().extend_from_slice(args);
}

fn stream_request(stream_id: stream_req::RequesterStreamId, param_id: stream_req::RequesterParamId, params: u32) -> stream_req::RequestArgs<Number> {
	stream_req::RequestArgs { stream_id, param_id, params, allowed_tick: DirtyState::UpToDate }
}

fn fulfiller<DT: DataType>() -> impl Bundle {
	(
		fulfiller::Costs::<DT>::default(),
		fulfiller::Requests::<DT>::default(),
		fulfiller::Cancels::<DT>::default(),
		fulfiller::Dirties::<DT>::default(),
		fulfiller::Passes::<DT>::default(),
		fulfiller::Failures::<DT>::default(),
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

fn only_gather_request(world: &World) -> &stream_fulfiller::RequestArgs<Number> {
	let requests = world.resource::<GatherRequests<Number>>();
	assert_eq!(requests.len(), 1);
	&requests[0]
}

fn numbers() -> App {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_simple_storage::<Number>();
	app.add_systems(
		RequestSchedule,
		(
			(|costs: Res<fulfiller::CostRequests<Number>>, mut source: Single<&mut fulfiller::Costs<Number>>| {
				source.resize(costs.len(), Some(1.0));
			})
			.in_set(DataSet::<Number>::ReturnCosts)
			.run_if(fulfiller::CostRequests::<Number>::pending),
			(|mut requests: Single<&mut fulfiller::Requests<Number>>, mut source: Single<&mut fulfiller::Passes<Number>>| {
				source.extend(requests.drain(..).map(|request| fulfiller::PassDataArgs {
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
	let mut a = req::Requests::<Number>::default();
	let mut b = req::Requests::<Number>::default();
	let mut a_ids = IdAllocator::<req::RequesterParamId>::default();
	let mut b_ids = IdAllocator::<req::RequesterParamId>::default();
	let other = a_ids.alloc();
	let a_id = a_ids.alloc();
	let b_id = b_ids.alloc();
	a.push(request(other, 10));
	a.push(request(a_id, 20));
	b.push(request(b_id, 20));
	assert_eq!(other, b_id);
	assert_ne!(a_id, b_id);
	let a = app.world_mut().spawn(simple_reader(a)).id();
	let b = app.world_mut().spawn(simple_reader(b)).id();
	app.update();
	assert_eq!(app.world().resource::<StateTick>().current_tick(), 1);
	for (entity, id) in [(a, a_id), (b, b_id)] {
		let passed = app.world().get::<req::Passed<Number>>(entity).unwrap();
		assert_eq!(passed.iter().find(|p| p.param_id == id).unwrap().data, 20);
	}
	cancel(
		app.world_mut(),
		a,
		&[req::CancelArgs { param_id: other, range: CancelRange::ALL }, req::CancelArgs { param_id: a_id, range: CancelRange::ALL }],
	);
	flush(app.world_mut());
	let storage = app.world().resource::<Storage<Number>>();
	assert_eq!(storage.get(&10), None);
	assert_eq!(storage.get(&20), Some((DirtyState::UpToDate, 20)));
	cancel(app.world_mut(), b, &[req::CancelArgs { param_id: b_id, range: CancelRange::ALL }]);
	flush(app.world_mut());
	assert!(app.world().resource::<Storage<Number>>().params.is_empty());
	assert_eq!(app.world().resource::<StateTick>().current_tick(), 1);
}

#[test]
fn a_cancelled_local_id_cannot_deliver_to_its_replacement() {
	let mut app = numbers();
	let mut ids = IdAllocator::<req::RequesterParamId>::default();
	let mut requests = req::Requests::<Number>::default();
	let first = ids.alloc();
	ids.free(first);
	let second = ids.alloc();
	assert_ne!(first, second);
	requests.push(request(second, 10));
	let entity = app.world_mut().spawn(simple_reader(requests)).id();
	flush(app.world_mut());
	let passed = app.world().get::<req::Passed<Number>>(entity).unwrap();
	assert_eq!(passed.len(), 1);
	assert_eq!(passed[0].param_id, second);
}

#[test]
fn gathered_streams_finish_after_all_producers_and_keep_local_ids() {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_streaming_storage::<Number>().register_gather::<Number>();
	let producers = [0, 1].map(|_| app.world_mut().spawn(producer::<Number>()).id());
	let mut a = stream_req::Requests::<Number>::default();
	let mut b = stream_req::Requests::<Number>::default();
	let mut a_pids = IdAllocator::<stream_req::RequesterParamId>::default();
	let mut a_sids = IdAllocator::<stream_req::RequesterStreamId>::default();
	let mut b_pids = IdAllocator::<stream_req::RequesterParamId>::default();
	let mut b_sids = IdAllocator::<stream_req::RequesterStreamId>::default();
	let a_other = (a_sids.alloc(), a_pids.alloc());
	a.push(stream_request(a_other.0, a_other.1, 10));
	let a_ids = (a_sids.alloc(), a_pids.alloc());
	a.push(stream_request(a_ids.0, a_ids.1, 20));
	let b_ids = (b_sids.alloc(), b_pids.alloc());
	b.push(stream_request(b_ids.0, b_ids.1, 20));
	assert_ne!(a_ids, b_ids);
	let a = app.world_mut().spawn(stream_reader(a)).id();
	let b = app.world_mut().spawn(stream_reader(b)).id();
	flush(app.world_mut());
	let stream_id = {
		let shared = app.world().resource::<GatherRequests<Number>>();
		assert_eq!(shared.len(), 2);
		shared.iter().find(|r| r.params == 20).unwrap().stream_id
	};
	for (i, entity) in producers.into_iter().enumerate() {
		app.world_mut().get_mut::<ProducerPushes<Number>>(entity).unwrap().push(stream_fulfiller::PushArgs {
			stream_id,
			dirty_state: DirtyState::UpToDate,
			data: i as u32,
		});
		app.world_mut().get_mut::<ProducerFinishes<Number>>(entity).unwrap().push(stream_id);
		flush(app.world_mut());
		for (reader, ids) in [(a, a_ids), (b, b_ids)] {
			let reply = app.world().get::<stream_req::Pushed<Number>>(reader).unwrap();
			let finished = app.world().get::<stream_req::Finished<Number>>(reader).unwrap();
			assert_eq!(finished.len(), i);
			assert_eq!(reply.len(), i + 1);
			let push = &reply[i];
			assert_eq!((push.stream_id, push.param_id), ids);
			assert_eq!(push.data, i as u32);
			if i == 1 {
				assert_eq!((finished[0].stream_id, finished[0].param_id), ids);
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
	let mut requests = req::Requests::<Sum>::default();
	let mut ids = IdAllocator::<req::RequesterParamId>::default();
	let id = ids.alloc();
	requests.push(req::RequestArgs { param_id: id, params: 4, allowed_tick: DirtyState::UpToDate });
	let entity = app.world_mut().spawn(simple_reader(requests)).id();
	let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
	loop {
		app.update();
		if !app.world().get::<req::Passed<Sum>>(entity).unwrap().is_empty() {
			break;
		}
		assert!(std::time::Instant::now() < deadline, "sum did not arrive");
	}
	assert_eq!(app.world().get::<req::Passed<Sum>>(entity).unwrap()[0].data, 9);
	let world = app.world_mut();
	let param_id = world.resource::<Storage<Number>>().params.id(&5).unwrap();
	let tick = world.resource::<StateTick>().dirtied_tick();
	world.query::<&mut fulfiller::Dirties<Number>>().single_mut(world).unwrap().push(fulfiller::DirtyDataArgs { param_id, diff: None });
	app.update();
	let dirty = app.world().get::<req::Dirtied<Sum>>(entity).unwrap();
	assert_eq!(dirty.len(), 1);
	assert_eq!(dirty[0].param_id, id);
	assert_eq!(app.world().resource::<Storage<Sum>>().get(&4).unwrap().0, DirtyState::Dirty(tick));
}

#[test]
fn a_gather_without_producers_finishes_in_the_same_tick() {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_streaming_storage::<Number>().register_gather::<Number>();
	let mut requests = stream_req::Requests::<Number>::default();
	let mut pids = IdAllocator::<stream_req::RequesterParamId>::default();
	let mut sids = IdAllocator::<stream_req::RequesterStreamId>::default();
	let (stream_id, param_id) = (sids.alloc(), pids.alloc());
	requests.push(stream_request(stream_id, param_id, 42));
	let entity = app.world_mut().spawn(stream_reader(requests)).id();
	app.update();
	let replies = app.world().get::<stream_req::Pushed<Number>>(entity).unwrap();
	let finished = app.world().get::<stream_req::Finished<Number>>(entity).unwrap();
	assert!(replies.is_empty());
	assert_eq!(finished.len(), 1);
	assert_eq!((finished[0].stream_id, finished[0].param_id), (stream_id, param_id));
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
		let mut requests = stream_req::Requests::<Sum>::default();
		let mut pids = IdAllocator::<stream_req::RequesterParamId>::default();
		let mut sids = IdAllocator::<stream_req::RequesterStreamId>::default();
		let stream_id = sids.alloc();
		requests.push(stream_req::RequestArgs { stream_id, param_id: pids.alloc(), params: 12, allowed_tick: DirtyState::UpToDate });
		let reader = app.world_mut().spawn(stream_reader(requests)).id();
		let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
		while app.world().get::<stream_req::Finished<Sum>>(reader).unwrap().is_empty() {
			app.update();
			assert!(std::time::Instant::now() < deadline, "stream did not finish (gather = {gather})");
		}
		app.update();
		let replies = app.world().get::<stream_req::Pushed<Sum>>(reader).unwrap();
		let finished = app.world().get::<stream_req::Finished<Sum>>(reader).unwrap();
		assert_eq!(finished.len(), 1);
		assert_eq!(finished[0].stream_id, stream_id);
		assert_eq!(replies.iter().map(|push| push.data).collect::<Vec<_>>(), [12, 13]);
	}
}

#[test]
fn only_the_last_subscriber_cancels_the_upstream_stream() {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_streaming_storage::<Number>().register_gather::<Number>();
	app.world_mut().spawn(producer::<Number>());
	let [(first, first_param), (second, second_param)] = [0, 1].map(|_| {
		let mut requests = stream_req::Requests::<Number>::default();
		let mut pids = IdAllocator::<stream_req::RequesterParamId>::default();
		let mut sids = IdAllocator::<stream_req::RequesterStreamId>::default();
		let local = pids.alloc();
		requests.push(stream_request(sids.alloc(), local, 10));
		(app.world_mut().spawn(stream_reader(requests)).id(), local)
	});
	flush(app.world_mut());
	let param_id = only_gather_request(app.world()).param_id;

	app.world_mut()
		.get_mut::<stream_req::Cancels<Number>>(first)
		.unwrap()
		.push(stream_req::CancelArgs { param_id: first_param, range: CancelRange::ALL });
	flush(app.world_mut());
	assert!(app.world().resource::<GatherRequests<Number>>().is_empty());
	assert!(app.world().resource::<GatherCancels<Number>>().is_empty());

	app.world_mut()
		.get_mut::<stream_req::Cancels<Number>>(second)
		.unwrap()
		.push(stream_req::CancelArgs { param_id: second_param, range: CancelRange::ALL });
	flush(app.world_mut());
	let source = app.world().resource::<GatherCancels<Number>>();
	assert_eq!(source.as_slice(), [stream_fulfiller::CancelArgs { param_id, range: CancelRange::ALL }]);

	flush(app.world_mut());
	assert!(app.world().resource::<GatherCancels<Number>>().is_empty());
}

#[test]
#[should_panic(expected = "expected one cost per request")]
fn storage_rejects_an_incomplete_cost_batch() {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_simple_storage::<Number>();
	app.world_mut().spawn(fulfiller::<Number>());
	let mut requests = req::Requests::<Number>::default();
	let mut ids = IdAllocator::<req::RequesterParamId>::default();
	requests.push(request(ids.alloc(), 10));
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
	let mut requests = req::Requests::<Sum>::default();
	let mut ids = IdAllocator::<req::RequesterParamId>::default();
	requests.push(req::RequestArgs { param_id: ids.alloc(), params: 1, allowed_tick: DirtyState::UpToDate });
	let reader = app.world_mut().spawn(simple_reader(requests)).id();
	app.update();
	assert!(app.world().resource::<GatherRequests<Number>>().is_empty());
	app.update();
	let stream_id = only_gather_request(app.world()).stream_id;
	app.world_mut().get_mut::<ProducerPushes<Number>>(source).unwrap().push(stream_fulfiller::PushArgs {
		stream_id,
		dirty_state: DirtyState::UpToDate,
		data: 5,
	});
	app.update();
	assert!(app.world().get::<req::Passed<Sum>>(reader).unwrap().is_empty());

	app.world_mut().get_mut::<ProducerPushes<Number>>(source).unwrap().push(stream_fulfiller::PushArgs {
		stream_id,
		dirty_state: DirtyState::UpToDate,
		data: 7,
	});
	app.world_mut().get_mut::<ProducerFinishes<Number>>(source).unwrap().push(stream_id);
	let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
	while app.world().get::<req::Passed<Sum>>(reader).unwrap().is_empty() {
		app.update();
		assert!(std::time::Instant::now() < deadline, "collected stream did not arrive");
	}
	assert_eq!(app.world().get::<req::Passed<Sum>>(reader).unwrap()[0].data, 12);
}

#[test]
fn failures_preserve_past_snapshots_regardless_of_the_request_cutoff() {
	for oldest in [None, Some(bile_data::setup::DirtiedTick(1)), Some(bile_data::setup::DirtiedTick(99))] {
		let mut app = numbers();
		let mut requests = req::Requests::<Number>::default();
		let mut ids = IdAllocator::<req::RequesterParamId>::default();
		requests.push(request(ids.alloc(), 42));
		let reader = app.world_mut().spawn(simple_reader(requests)).id();
		for _ in 0..3 {
			app.update();
		}
		let world = app.world_mut();
		let tick = world.resource::<StateTick>().dirtied_tick();
		let param_id = world.resource::<Storage<Number>>().params.id(&42).unwrap();
		world.query::<&mut fulfiller::Failures<Number>>().single_mut(world).unwrap().push(fulfiller::FailArgs { param_id, oldest });
		app.update();
		assert_eq!(app.world().resource::<Storage<Number>>().get(&42), Some((DirtyState::Dirty(tick), 42)));
		assert_eq!(app.world().get::<req::Dirtied<Number>>(reader).unwrap().len(), 1);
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
fn a_late_subscriber_starts_a_new_stream_after_the_first_push() {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_streaming_storage::<Number>().register_gather::<Number>();
	let producer = app.world_mut().spawn(producer::<Number>()).id();
	let mut first = stream_req::Requests::<Number>::default();
	let mut pids = IdAllocator::<stream_req::RequesterParamId>::default();
	let mut sids = IdAllocator::<stream_req::RequesterStreamId>::default();
	let id = pids.alloc();
	pids.free(id);
	first.push(stream_request(sids.alloc(), pids.alloc(), 42));
	app.world_mut().spawn(stream_reader(first));
	app.update();
	let stream_id = only_gather_request(app.world()).stream_id;
	app.world_mut().get_mut::<ProducerPushes<Number>>(producer).unwrap().push(stream_fulfiller::PushArgs {
		stream_id,
		dirty_state: DirtyState::UpToDate,
		data: 1,
	});
	app.update();
	let mut late = stream_req::Requests::<Number>::default();
	let mut late_pids = IdAllocator::<stream_req::RequesterParamId>::default();
	let mut late_sids = IdAllocator::<stream_req::RequesterStreamId>::default();
	late.push(stream_request(late_sids.alloc(), late_pids.alloc(), 42));
	app.world_mut().spawn(stream_reader(late));
	app.update();
	assert_ne!(only_gather_request(app.world()).stream_id, stream_id);
}

#[test]
fn dirty_notifications_cross_simple_and_gather_in_one_tick() {
	use bile_data::{PropagateDirtySchedule, simple, streaming};

	let mut app = numbers();
	app.add_streaming_storage::<Number>().register_gather::<Number>();
	let mut requests = req::Requests::<Number>::default();
	let mut ids = IdAllocator::<req::RequesterParamId>::default();
	let first = ids.alloc();
	let last = ids.alloc();
	requests.push(request(first, 1));
	requests.push(request(last, 2));
	let reader = app.world_mut().spawn(simple_reader(requests)).id();
	let mut streams = stream_req::Requests::<Number>::default();
	let mut pids = IdAllocator::<stream_req::RequesterParamId>::default();
	let mut sids = IdAllocator::<stream_req::RequesterStreamId>::default();
	streams.push(stream_request(sids.alloc(), pids.alloc(), 3));
	let producer = app.world_mut().spawn((producer::<Number>(), stream_reader(streams))).id();
	app.update();
	let &stream_fulfiller::RequestArgs { stream_id, param_id, .. } = only_gather_request(app.world());
	app.world_mut().get_mut::<ProducerFinishes<Number>>(producer).unwrap().push(stream_id);
	app.update();

	// Both forwarding systems run after the destination has drained its column.
	let storage = app.world().resource::<Storage<Number>>();
	let start = storage.params.id(&1).unwrap();
	let end = storage.params.id(&2).unwrap();
	app.add_systems(
		PropagateDirtySchedule,
		(
			(move |mut input: Single<&mut req::Dirtied<Number>>, mut output: Single<&mut ProducerDirties<Number>>| {
				input.retain(|dirty| {
					if dirty.param_id != first {
						return true;
					}
					output.push(stream_fulfiller::DirtyDataArgs { param_id, diff: None });
					false
				});
			})
			.after(simple::DataSet::<Number>::PropagateDirty)
			.after(streaming::DataSet::<Number>::PropagateDirty),
			(move |mut input: Single<&mut stream_req::Dirtied<Number>>, mut output: Single<&mut fulfiller::Dirties<Number>>| {
				for _ in input.drain(..) {
					output.push(fulfiller::DirtyDataArgs { param_id: end, diff: None });
				}
			})
			.after(streaming::DataSet::<Number>::PropagateDirty)
			.after(simple::DataSet::<Number>::PropagateDirty),
		),
	);
	let world = app.world_mut();
	let tick = world.resource::<StateTick>().dirtied_tick();
	world.query::<&mut fulfiller::Dirties<Number>>().single_mut(world).unwrap().push(fulfiller::DirtyDataArgs { param_id: start, diff: None });
	app.update();
	let replies = app.world().get::<req::Dirtied<Number>>(reader).unwrap();
	assert_eq!(replies.len(), 1);
	assert_eq!(replies[0].param_id, last);
	assert_eq!(app.world().resource::<Storage<Number>>().get(&2).unwrap().0, DirtyState::Dirty(tick));
}

#[test]
fn cancelling_a_newer_request_keeps_older_subscriptions_alive() {
	use bile_data::setup::DirtiedTick;

	let mut app = numbers();
	let mut requests = req::Requests::<Number>::default();
	let mut ids = IdAllocator::<req::RequesterParamId>::default();
	let id = ids.alloc();
	requests.push(req::RequestArgs { param_id: id, params: 1, allowed_tick: DirtyState::Dirty(DirtiedTick(1)) });
	requests.push(request(id, 1));
	let reader = app.world_mut().spawn(simple_reader(requests)).id();
	app.update();
	let upstream = app.world().resource::<Storage<Number>>().params.id(&1).unwrap();
	cancel(app.world_mut(), reader, &[req::CancelArgs { param_id: id, range: CancelRange::after(Some(DirtiedTick(1))) }]);
	app.update();
	let world = app.world_mut();
	world.query::<&mut fulfiller::Dirties<Number>>().single_mut(world).unwrap().push(fulfiller::DirtyDataArgs { param_id: upstream, diff: None });
	app.update();
	assert_eq!(app.world().get::<req::Dirtied<Number>>(reader).unwrap().len(), 1);
	cancel(app.world_mut(), reader, &[req::CancelArgs { param_id: id, range: CancelRange::ALL }]);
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
			let mut requests = stream_req::Requests::<Number>::default();
			let mut pids = IdAllocator::<stream_req::RequesterParamId>::default();
			let mut sids = IdAllocator::<stream_req::RequesterStreamId>::default();
			requests.push(stream_request(sids.alloc(), pids.alloc(), 42));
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
		assert_eq!(app.world().get::<stream_req::Pushed<Number>>(first).unwrap().len(), 2);
		assert!(app.world().get::<stream_req::Pushed<Number>>(late).unwrap().is_empty());
		assert!(app.world().get::<stream_req::Finished<Number>>(late).unwrap().is_empty());
		assert!(app.world().get::<stream_req::Dirtied<Number>>(late).unwrap().is_empty());
		let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
		while app.world().get::<stream_req::Finished<Number>>(late).unwrap().is_empty() {
			app.update();
			if let Ok(sender) = rx.try_recv() {
				sender.push(1);
				sender.push(2);
			}
			assert!(std::time::Instant::now() < deadline);
		}
		let replies = app.world().get::<stream_req::Pushed<Number>>(late).unwrap();
		let finished = app.world().get::<stream_req::Finished<Number>>(late).unwrap();
		assert_eq!(replies.iter().map(|p| p.data).collect::<Vec<_>>(), [1, 2]);
		assert_eq!(finished.len(), 1);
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
	let mut requests = req::Requests::<Sum>::default();
	let mut ids = IdAllocator::<req::RequesterParamId>::default();
	let id = ids.alloc();
	requests.push(req::RequestArgs { param_id: id, params: 7, allowed_tick: DirtyState::Dirty(DirtiedTick(0)) });
	let reader = app.world_mut().spawn(simple_reader(requests)).id();
	for _ in 0..3 {
		app.update();
	}
	let sender = rx.try_recv().unwrap();
	let world = app.world_mut();
	let param_id = world.resource::<Storage<Number>>().params.id(&7).unwrap();
	world.query::<&mut fulfiller::Dirties<Number>>().single_mut(world).unwrap().push(fulfiller::DirtyDataArgs { param_id, diff: None });
	world.get_mut::<req::Requests<Sum>>(reader).unwrap().push(req::RequestArgs { param_id: id, params: 7, allowed_tick: DirtyState::UpToDate });
	sender.pass(1);
	app.update();
	assert_eq!(app.world().get::<req::Passed<Sum>>(reader).unwrap()[0].data, 1);
	for _ in 0..3 {
		app.update();
	}
	rx.try_recv().expect("a second run for the fresher request").pass(2);
	app.update();
	assert_eq!(app.world().get::<req::Passed<Sum>>(reader).unwrap()[1].data, 2);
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
	let mut requests = stream_req::Requests::<Sum>::default();
	let mut pids = IdAllocator::<stream_req::RequesterParamId>::default();
	let mut sids = IdAllocator::<stream_req::RequesterStreamId>::default();
	let (stream_id, param_id) = (sids.alloc(), pids.alloc());
	requests.push(stream_req::RequestArgs { stream_id, param_id, params: 7, allowed_tick: DirtyState::UpToDate });
	let reader = app.world_mut().spawn(stream_reader(requests)).id();
	for _ in 0..3 {
		app.update();
	}
	let sender = rx.try_recv().unwrap();
	sender.push(1);
	app.update();
	let world = app.world_mut();
	let upstream = world.resource::<Storage<Number>>().params.id(&7).unwrap();
	world.query::<&mut fulfiller::Dirties<Number>>().single_mut(world).unwrap().push(fulfiller::DirtyDataArgs { param_id: upstream, diff: None });
	app.update();
	let replies = app.world().get::<stream_req::Dirtied<Sum>>(reader).unwrap();
	let finished = app.world().get::<stream_req::Finished<Sum>>(reader).unwrap();
	assert_eq!(replies.len(), 1);
	assert_eq!(replies[0].param_id, param_id);
	assert_eq!(finished[0].stream_id, stream_id);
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
	let mut requests = req::Requests::<Number>::default();
	let mut ids = IdAllocator::<req::RequesterParamId>::default();
	requests.push(request(ids.alloc(), 11));
	let reader = app.world_mut().spawn(simple_reader(requests)).id();
	app.update();
	app.update();
	assert_eq!(app.world().get::<req::Passed<Number>>(reader).unwrap().len(), 1);
}

#[test]
fn cancelling_submitted_work_preserves_unrelated_queued_requests() {
	let mut app = numbers();
	app.add_streaming_storage::<Number>().register_gather::<Number>();
	app.world_mut().spawn(producer::<Number>());
	let mut simple = req::Requests::<Number>::default();
	let mut simple_ids = IdAllocator::<req::RequesterParamId>::default();
	let mut streaming = stream_req::Requests::<Number>::default();
	let mut stream_pids = IdAllocator::<stream_req::RequesterParamId>::default();
	let mut stream_sids = IdAllocator::<stream_req::RequesterStreamId>::default();
	let old = simple_ids.alloc();
	simple.push(request(old, 1));
	let old_stream_param = stream_pids.alloc();
	streaming.push(stream_request(stream_sids.alloc(), old_stream_param, 1));
	let reader = app.world_mut().spawn((simple_reader(simple), stream_reader(streaming))).id();
	app.update();
	let world = app.world_mut();
	let previous = only_gather_request(world).param_id;
	let mut simple = world.get_mut::<req::Requests<Number>>(reader).unwrap();
	let next = simple_ids.alloc();
	simple.push(request(next, 2));
	cancel(world, reader, &[req::CancelArgs { param_id: old, range: CancelRange::ALL }]);
	let (mut streaming, mut output) = world.query::<(&mut stream_req::Requests<Number>, &mut stream_req::Cancels<Number>)>().get_mut(world, reader).unwrap();
	streaming.push(stream_request(stream_sids.alloc(), stream_pids.alloc(), 2));
	output.push(stream_req::CancelArgs { param_id: old_stream_param, range: CancelRange::ALL });
	app.update();

	let world = app.world();
	assert!(world.resource::<Storage<Number>>().get(&1).is_none());
	let passed = world.get::<req::Passed<Number>>(reader).unwrap().last().unwrap();
	assert_eq!((passed.param_id, passed.data), (next, 2));
	let source = world.resource::<GatherCancels<Number>>();
	assert_eq!(source.as_slice(), [stream_fulfiller::CancelArgs { param_id: previous, range: CancelRange::ALL }]);
	assert_eq!(only_gather_request(world).params, 2);
}

#[test]
fn async_dirty_propagation_leaves_request_and_completion_columns_available() {
	use bevy::ecs::system::{RunSystemOnce, StaticSystemParam};
	use bile_data::async_compute::QuerySource;

	// Bevy rejects overlapping mutable accesses when initializing this system.
	fn check_access(
		_: StaticSystemParam<<Simple<Number> as QuerySource>::DirtyAccess>, _: StaticSystemParam<<Stream<Number> as QuerySource>::DirtyAccess>,
		_: Query<(&mut req::Requests<Number>, &mut req::Cancels<Number>, &mut req::Passed<Number>, &mut req::Failed<Number>)>,
		_: Query<(&mut stream_req::Requests<Number>, &mut stream_req::Cancels<Number>, &mut stream_req::Pushed<Number>, &mut stream_req::Finished<Number>)>,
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
	world.get_mut::<fulfiller::Costs<Number>>(source).unwrap().push(Some(1.0));

	let source = world.entity(source);
	assert!(source.get_ref::<fulfiller::Costs<Number>>().unwrap().is_changed());
	assert!(!source.get_ref::<fulfiller::Requests<Number>>().unwrap().is_changed());
	assert!(!source.get_ref::<fulfiller::Cancels<Number>>().unwrap().is_changed());
	assert!(!source.get_ref::<fulfiller::Passes<Number>>().unwrap().is_changed());
	assert!(!source.get_ref::<fulfiller::Dirties<Number>>().unwrap().is_changed());
	assert!(!source.get_ref::<fulfiller::Failures<Number>>().unwrap().is_changed());
}

#[test]
fn streaming_failures_respect_cutoffs_and_dirty_started_streams() {
	use bile_data::setup::DirtiedTick;

	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_streaming_storage::<Number>();
	app.add_systems(
		RequestSchedule,
		(|costs: Res<stream_fulfiller::CostRequests<Number>>, mut source: Single<&mut stream_fulfiller::Costs<Number>>| {
			source.resize(costs.len(), Some(1.0));
		})
		.in_set(bile_data::streaming::DataSet::<Number>::ReturnCosts)
		.run_if(stream_fulfiller::CostRequests::<Number>::pending),
	);
	let source = app
		.world_mut()
		.spawn((
			stream_fulfiller::Costs::<Number>::default(),
			stream_fulfiller::Requests::<Number>::default(),
			stream_fulfiller::Cancels::<Number>::default(),
			stream_fulfiller::Dirties::<Number>::default(),
			stream_fulfiller::Pushes::<Number>::default(),
			stream_fulfiller::Finishes::<Number>::default(),
			stream_fulfiller::Failures::<Number>::default(),
		))
		.id();

	let before = DirtyState::Dirty(DirtiedTick(5));
	let mut pids = IdAllocator::<stream_req::RequesterParamId>::default();
	let mut sids = IdAllocator::<stream_req::RequesterStreamId>::default();
	let old_param = pids.alloc();
	let new_param = pids.alloc();
	let mut old_reqs = stream_req::Requests::<Number>::default();
	old_reqs.push(stream_req::RequestArgs { stream_id: sids.alloc(), param_id: old_param, params: 7, allowed_tick: before });
	let mut new_reqs = stream_req::Requests::<Number>::default();
	new_reqs.push(stream_req::RequestArgs { stream_id: sids.alloc(), param_id: new_param, params: 7, allowed_tick: DirtyState::UpToDate });
	let old_reader = app.world_mut().spawn(stream_reader(old_reqs)).id();
	let new_reader = app.world_mut().spawn(stream_reader(new_reqs)).id();
	flush(app.world_mut());

	let dispatched = std::mem::take(&mut *app.world_mut().get_mut::<stream_fulfiller::Requests<Number>>(source).unwrap());
	let old_stream = dispatched.iter().find(|r| r.allowed_tick == before).unwrap();
	let new_stream = dispatched.iter().find(|r| r.allowed_tick == DirtyState::UpToDate).unwrap();
	// Start the newer stream so failing it also sends a dirty notification.
	app.world_mut().get_mut::<stream_fulfiller::Pushes<Number>>(source).unwrap().push(stream_fulfiller::PushArgs {
		stream_id: new_stream.stream_id,
		dirty_state: DirtyState::UpToDate,
		data: 1,
	});
	flush(app.world_mut());

	app.world_mut().get_mut::<stream_fulfiller::Failures<Number>>(source).unwrap().push(stream_fulfiller::FailArgs {
		param_id: new_stream.param_id,
		oldest: Some(DirtiedTick(5)),
	});
	flush(app.world_mut());

	assert!(app.world().get::<stream_req::Failed<Number>>(old_reader).unwrap().is_empty());
	assert!(app.world().get::<stream_req::Dirtied<Number>>(old_reader).unwrap().is_empty());
	assert_eq!(
		app.world().get::<stream_req::Failed<Number>>(new_reader).unwrap().as_slice(),
		[stream_req::FailArgs { param_id: new_param, oldest: Some(DirtiedTick(5)) }],
	);
	assert_eq!(app.world().get::<stream_req::Dirtied<Number>>(new_reader).unwrap().len(), 1);

	// The older stream is unaffected and can still push and finish.
	app.world_mut().get_mut::<stream_fulfiller::Pushes<Number>>(source).unwrap().push(stream_fulfiller::PushArgs {
		stream_id: old_stream.stream_id,
		dirty_state: before,
		data: 9,
	});
	app.world_mut().get_mut::<stream_fulfiller::Finishes<Number>>(source).unwrap().push(old_stream.stream_id);
	flush(app.world_mut());
	assert_eq!(app.world().get::<stream_req::Pushed<Number>>(old_reader).unwrap().len(), 1);
	assert_eq!(app.world().get::<stream_req::Finished<Number>>(old_reader).unwrap().len(), 1);
}

#[test]
fn gathered_stream_failure_drops_stream_and_ignores_late_producer_output() {
	let mut app = App::new();
	app.add_plugins((MinimalPlugins, BileDataPlugin)).add_streaming_storage::<Number>().register_gather::<Number>();
	let a = app.world_mut().spawn(producer::<Number>()).id();
	let b = app.world_mut().spawn(producer::<Number>()).id();
	let mut pids = IdAllocator::<stream_req::RequesterParamId>::default();
	let mut sids = IdAllocator::<stream_req::RequesterStreamId>::default();
	let param_id = pids.alloc();
	let mut reqs = stream_req::Requests::<Number>::default();
	reqs.push(stream_request(sids.alloc(), param_id, 5));
	let reader = app.world_mut().spawn(stream_reader(reqs)).id();
	flush(app.world_mut());

	let &stream_fulfiller::RequestArgs { stream_id, param_id: upstream_param, .. } = only_gather_request(app.world());
	app.world_mut().get_mut::<ProducerFailures<Number>>(a).unwrap().push(stream_fulfiller::FailArgs {
		param_id: upstream_param,
		oldest: None,
	});
	flush(app.world_mut());
	assert_eq!(
		app.world().get::<stream_req::Failed<Number>>(reader).unwrap().as_slice(),
		[stream_req::FailArgs { param_id, oldest: None }],
	);

	// Late output from the other producer is dropped cleanly.
	app.world_mut().get_mut::<ProducerPushes<Number>>(b).unwrap().push(stream_fulfiller::PushArgs {
		stream_id,
		dirty_state: DirtyState::UpToDate,
		data: 123,
	});
	app.world_mut().get_mut::<ProducerFinishes<Number>>(b).unwrap().push(stream_id);
	flush(app.world_mut());
	assert!(app.world().get::<stream_req::Pushed<Number>>(reader).unwrap().is_empty());
	assert!(app.world().get::<stream_req::Finished<Number>>(reader).unwrap().is_empty());
}
