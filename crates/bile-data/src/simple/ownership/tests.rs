use bevy::{ecs::system::RunSystemOnce, prelude::*};
use bevy_trait_query::RegisterExt;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::{BileDataPlugin, DataType, DirtyState, ParamId};
use super::super::api::{CancelArgs, CostArgs, DataDirtier, DataPasser, DirtyDataArgs, PassDataArgs, RequestArgs, Requester, RequesterAPI, SimpleFulfillerAPI, SimpleRequesterAPI, StoragePassDataArgs, StorageRequestArgs};
use super::api::{DataTransferer, GainOwnershipArgs, SimpleOwnershipFulfillerAPI, TransferArgs};
use super::storage::{BileAddOwnershipStorage, BileRegisterOwnershipFulfiller};

const UP_TO_DATE: DirtyState = DirtyState::UpToDate;
const fn dirty(tick: u64) -> DirtyState { DirtyState::Dirty { tick } }

// ============================ Nodes ============================

struct Chunk;
impl DataType for Chunk {
	type Params = u32;
	type Data = u32;
	type Diff = u32;
}

#[derive(Component)]
struct Owner {
	owns_by_default: bool,
	owned: FxHashSet<u32>,
	disowned: FxHashSet<u32>,
	gain_immediately: bool,
	param_ids: FxHashMap<ParamId, u32>,
	by_param: FxHashMap<u32, ParamId>,
	requests: Vec<(u32, DirtyState)>,
	cancels: Vec<(u32, DirtyState, Option<u64>)>,
	events: Vec<String>,
}

impl Owner {
	fn default_owner() -> Self {
		Self {
			owns_by_default: true,
			owned: FxHashSet::default(),
			disowned: FxHashSet::default(),
			gain_immediately: false,
			param_ids: FxHashMap::default(),
			by_param: FxHashMap::default(),
			requests: Vec::new(),
			cancels: Vec::new(),
			events: Vec::new(),
		}
	}

	fn explicit_owner(gain_immediately: bool) -> Self {
		Self {
			owns_by_default: false,
			owned: FxHashSet::default(),
			disowned: FxHashSet::default(),
			gain_immediately,
			param_ids: FxHashMap::default(),
			by_param: FxHashMap::default(),
			requests: Vec::new(),
			cancels: Vec::new(),
			events: Vec::new(),
		}
	}

	fn owns(&self, params: u32) -> bool {
		if self.owns_by_default {
			!self.disowned.contains(&params)
		} else {
			self.owned.contains(&params)
		}
	}

	fn begin_acquiring(&mut self, params: u32) {
		self.owned.insert(params);
	}
}

impl SimpleFulfillerAPI<Chunk> for Owner {
	fn cost(&self, requests: &[CostArgs<'_, Chunk>]) -> SmallVec<[Option<f32>; 4]> {
		requests.iter().map(|request| self.owns(request.params).then_some(1.0)).collect()
	}
	fn request(&mut self, requests: &mut [Option<RequestArgs<Chunk>>]) {
		for req in requests {
			let Some(RequestArgs { param_id, params, allowed_tick }) = req.take() else { continue; };
			self.param_ids.insert(param_id, params);
			self.by_param.insert(params, param_id);
			self.requests.push((params, allowed_tick));
		}
	}
	fn cancel(&mut self, cancels: &[CancelArgs]) {
		for cancel in cancels {
			let params = self.param_ids[&cancel.param_id];
			self.cancels.push((params, cancel.latest, cancel.oldest));
		}
	}
}

impl SimpleOwnershipFulfillerAPI<Chunk> for Owner {
	fn lose_ownership(&mut self, params: &[&u32]) {
		for &params in params {
			self.owned.remove(params);
			self.disowned.insert(*params);
			self.events.push(format!("lose {params}"));
		}
	}
	fn gain_ownership(&mut self, gains: &mut [Option<GainOwnershipArgs<Chunk>>]) {
		for gain in gains {
			let Some(GainOwnershipArgs { params, dirty_state, data }) = gain.take() else { continue; };
			self.disowned.remove(&params);
			self.owned.insert(params);
			self.events.push(format!("gain {params} {dirty_state:?} {data:?}"));
			let _ = self.gain_immediately;
		}
	}
}

#[derive(Component, Default)]
struct Consumer {
	param_ids: FxHashMap<ParamId, u32>,
	by_param: FxHashMap<u32, ParamId>,
	events: Vec<String>,
}
impl SimpleRequesterAPI<Chunk> for Consumer {
	fn pass_data(&mut self, passed: &[PassDataArgs<'_, Chunk>]) {
		for pass in passed {
			let params = self.param_ids[&pass.param_id];
			self.events.push(format!("pass {} {:?} {}", params, pass.dirty_state, pass.data));
		}
	}
	fn dirty_data(&mut self, dirtied: &[DirtyDataArgs<'_, Chunk>]) {
		for dirty in dirtied {
			let params = self.param_ids[&dirty.param_id];
			self.events.push(format!("dirty {} {} {:?}", params, dirty.last_clean_tick, dirty.diff));
		}
	}
}

fn chunk_app() -> App {
	let mut app = App::new();
	app.add_plugins(BileDataPlugin);
	app.add_ownership_storage::<Chunk>()
		.register_ownership_fulfiller::<Chunk, Owner>()
		.register_component_as::<dyn RequesterAPI<Chunk>, Consumer>();
	app
}

fn request(app: &mut App, node: Entity, params: u32, allowed_tick: DirtyState) -> Option<(u32, DirtyState)> {
	let (param_id, data) = app.world_mut().run_system_once(move |mut requester: Requester<Chunk>| requester.request(node, &[StorageRequestArgs { params: &params, allowed_tick }])[0]).unwrap();
	let mut consumer = app.world_mut().get_mut::<Consumer>(node).unwrap();
	consumer.param_ids.insert(param_id, params);
	consumer.by_param.insert(params, param_id);
	data
}
fn cancel(app: &mut App, node: Entity, params: u32, latest: DirtyState, oldest: Option<u64>) {
	let param_id = app.world().get::<Consumer>(node).unwrap().by_param[&params];
	app.world_mut().run_system_once(move |mut requester: Requester<Chunk>| requester.cancel(node, &[CancelArgs { param_id, latest, oldest }])).unwrap();
}
fn pass(app: &mut App, source: Entity, params: u32, dirty_state: DirtyState, data: u32) {
	let param_id = app.world().get::<Owner>(source).unwrap().by_param[&params];
	app.world_mut().run_system_once(move |mut passer: DataPasser<Chunk>| passer.pass_data(&mut [Some(StoragePassDataArgs { fulfiller: source, param_id, dirty_state, data })])).unwrap();
	app.world_mut().run_system_once(super::storage::finish_transfers::<Chunk>).unwrap();
}
fn transfer(app: &mut App, to: Entity, params: u32) {
	app.world_mut().run_system_once(move |mut transferer: DataTransferer<Chunk>| transferer.transfer(&mut [Some(TransferArgs { to, params })])).unwrap()
}
fn mark_dirty(app: &mut App, source: Entity, params: u32, last_clean_tick: u64, diff: Option<u32>) {
	let param_id = app.world().get::<Owner>(source).unwrap().by_param[&params];
	app.world_mut().run_system_once(move |mut dirtier: DataDirtier<Chunk>| dirtier.mark_dirty(&[DirtyDataArgs { param_id, last_clean_tick, diff: diff.as_ref() }])).unwrap()
}
fn owner(app: &App, node: Entity) -> &Owner {
	app.world().get::<Owner>(node).unwrap()
}
fn consumer_events(app: &App, node: Entity) -> Vec<&str> {
	app.world().get::<Consumer>(node).unwrap().events.iter().map(String::as_str).collect()
}
fn owner_events(app: &App, node: Entity) -> Vec<&str> {
	app.world().get::<Owner>(node).unwrap().events.iter().map(String::as_str).collect()
}

// ============================ Ownership Tests ============================

#[test]
fn transfer_queries_current_owner_and_hands_data_to_new_owner() {
	let mut app = chunk_app();
	let gen_node = app.world_mut().spawn(Owner::default_owner()).id();
	let store = app.world_mut().spawn(Owner::explicit_owner(false)).id();
	let consumer = app.world_mut().spawn(Consumer::default()).id();

	transfer(&mut app, store, 7);
	assert_eq!(owner(&app, gen_node).requests, vec![(7, UP_TO_DATE)]);
	assert_eq!(owner_events(&app, gen_node), vec!["lose 7"]);
	assert!(owner_events(&app, store).is_empty());

	pass(&mut app, gen_node, 7, UP_TO_DATE, 42);
	assert_eq!(owner_events(&app, store), vec!["gain 7 UpToDate Some(42)"]);
	assert!(consumer_events(&app, consumer).is_empty());

	assert_eq!(request(&mut app, consumer, 7, UP_TO_DATE), None);
	assert_eq!(owner(&app, store).requests, vec![(7, UP_TO_DATE)]);
	pass(&mut app, store, 7, UP_TO_DATE, 99);
	assert_eq!(consumer_events(&app, consumer), vec!["pass 7 UpToDate 99"]);
}

#[test]
fn transfer_without_previous_owner_gains_none_immediately() {
	let mut app = chunk_app();
	let store = app.world_mut().spawn(Owner::explicit_owner(false)).id();

	transfer(&mut app, store, 5);
	assert_eq!(owner_events(&app, store), vec!["gain 5 UpToDate None"]);
	assert!(owner(&app, store).owns(5));
}

#[test]
fn consumer_request_during_transfer_waits_for_new_owner_when_acquiring() {
	let mut app = chunk_app();
	let gen_node = app.world_mut().spawn(Owner::default_owner()).id();
	let store = app.world_mut().spawn(Owner::explicit_owner(true)).id();
	let consumer = app.world_mut().spawn(Consumer::default()).id();

	app.world_mut().get_mut::<Owner>(store).unwrap().begin_acquiring(3);
	transfer(&mut app, store, 3);
	assert_eq!(owner(&app, gen_node).requests, vec![(3, UP_TO_DATE)]);

	// Consumer routes to `store` while transfer from `gen_node` is in flight.
	assert_eq!(request(&mut app, consumer, 3, UP_TO_DATE), None);
	assert_eq!(owner(&app, store).requests, vec![(3, UP_TO_DATE)]);

	// Passing from `gen_node` completes the transfer to `store`, not the consumer.
	pass(&mut app, gen_node, 3, UP_TO_DATE, 10);
	assert_eq!(owner_events(&app, store), vec!["gain 3 UpToDate Some(10)"]);
	assert!(consumer_events(&app, consumer).is_empty());

	pass(&mut app, store, 3, UP_TO_DATE, 15);
	assert_eq!(consumer_events(&app, consumer), vec!["pass 3 UpToDate 15"]);
}

#[test]
fn consumer_request_during_transfer_is_held_until_gain_ownership_when_not_acquiring() {
	let mut app = chunk_app();
	let gen_node = app.world_mut().spawn(Owner::default_owner()).id();
	let store = app.world_mut().spawn(Owner::explicit_owner(false)).id();
	let consumer = app.world_mut().spawn(Consumer::default()).id();

	transfer(&mut app, store, 9);
	assert_eq!(request(&mut app, consumer, 9, UP_TO_DATE), None);
	assert!(owner(&app, store).requests.is_empty());

	pass(&mut app, gen_node, 9, UP_TO_DATE, 20);
	assert_eq!(owner_events(&app, store), vec!["gain 9 UpToDate Some(20)"]);
	// Now `store` owns 9 and immediately receives the held request.
	assert_eq!(owner(&app, store).requests, vec![(9, UP_TO_DATE)]);
	assert!(consumer_events(&app, consumer).is_empty());

	pass(&mut app, store, 9, UP_TO_DATE, 25);
	assert_eq!(consumer_events(&app, consumer), vec!["pass 9 UpToDate 25"]);
}

#[test]
fn in_flight_consumer_request_is_retargeted_on_transfer() {
	let mut app = chunk_app();
	let gen_node = app.world_mut().spawn(Owner::default_owner()).id();
	let store = app.world_mut().spawn(Owner::explicit_owner(true)).id();
	let consumer = app.world_mut().spawn(Consumer::default()).id();

	assert_eq!(request(&mut app, consumer, 4, UP_TO_DATE), None);
	assert_eq!(owner(&app, gen_node).requests, vec![(4, UP_TO_DATE)]);

	app.world_mut().get_mut::<Owner>(store).unwrap().begin_acquiring(4);
	transfer(&mut app, store, 4);
	// No duplicate UpToDate request sent to `gen_node`; waiting request moved to `store`.
	assert_eq!(owner(&app, gen_node).requests.len(), 1);
	assert_eq!(owner(&app, store).requests, vec![(4, UP_TO_DATE)]);

	pass(&mut app, gen_node, 4, UP_TO_DATE, 50);
	assert_eq!(owner_events(&app, store), vec!["gain 4 UpToDate Some(50)"]);
	assert!(consumer_events(&app, consumer).is_empty());

	pass(&mut app, store, 4, UP_TO_DATE, 55);
	assert_eq!(consumer_events(&app, consumer), vec!["pass 4 UpToDate 55"]);
}

#[test]
fn cancelling_consumer_during_transfer_does_not_abort_transfer() {
	let mut app = chunk_app();
	let gen_node = app.world_mut().spawn(Owner::default_owner()).id();
	let store = app.world_mut().spawn(Owner::explicit_owner(false)).id();
	let consumer = app.world_mut().spawn(Consumer::default()).id();

	transfer(&mut app, store, 11);
	request(&mut app, consumer, 11, dirty(2));
	cancel(&mut app, consumer, 11, UP_TO_DATE, None);
	assert!(owner(&app, gen_node).cancels.is_empty());

	pass(&mut app, gen_node, 11, UP_TO_DATE, 77);
	assert_eq!(owner_events(&app, store), vec!["gain 11 UpToDate Some(77)"]);
	assert!(owner(&app, store).requests.is_empty());
}

#[test]
fn cached_data_is_invalidated_on_transfer_and_dirty_works_after_gain() {
	let mut app = chunk_app();
	let gen_node = app.world_mut().spawn(Owner::default_owner()).id();
	let store = app.world_mut().spawn(Owner::explicit_owner(true)).id();
	let a = app.world_mut().spawn(Consumer::default()).id();
	let b = app.world_mut().spawn(Consumer::default()).id();

	request(&mut app, a, 2, UP_TO_DATE);
	pass(&mut app, gen_node, 2, UP_TO_DATE, 100);
	assert_eq!(consumer_events(&app, a), vec!["pass 2 UpToDate 100"]);

	app.world_mut().get_mut::<Owner>(store).unwrap().begin_acquiring(2);
	transfer(&mut app, store, 2);
	mark_dirty(&mut app, gen_node, 2, 1, Some(1));
	assert_eq!(consumer_events(&app, a), vec!["pass 2 UpToDate 100", "dirty 2 1 Some(1)"]);

	// New requester does not receive stale cached 100 from `gen_node`.
	assert_eq!(request(&mut app, b, 2, UP_TO_DATE), None);
	pass(&mut app, gen_node, 2, UP_TO_DATE, 100);
	assert_eq!(owner_events(&app, store), vec!["gain 2 UpToDate Some(100)"]);
	pass(&mut app, store, 2, UP_TO_DATE, 105);
	assert_eq!(consumer_events(&app, b), vec!["pass 2 UpToDate 105"]);
}
