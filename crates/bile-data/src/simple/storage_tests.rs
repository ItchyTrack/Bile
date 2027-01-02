//! Human written unit tests. Stay away AI!

use std::collections::HashMap;

use bevy::prelude::*;

use crate::{
    BileDataPlugin,
    DataType,
    DirtiedTick,
    DirtyState,
    ParamIdAllocator,
    simple::{fulfiller_api, requester_api, requester_api::RequesterParamId, storage::BileAddSimpleStorage},
};

struct IntDT;

impl DataType for IntDT {
    type Params = u32;
    type Data = u32;
    type Diff = i32;
}

#[test]
fn nothing() {
    let mut app = App::new();
    app.add_plugins(BileDataPlugin);
    app.add_simple_storage::<IntDT>();
    for _ in 0..4 {
        app.update();
    }
}

#[test]
fn request_spam() {
    let mut app = App::new();
    app.add_plugins(BileDataPlugin);
    app.add_simple_storage::<IntDT>();
	let mut requester_param_id_allocator = ParamIdAllocator::default();
	let requester_param_id_42 = RequesterParamId(requester_param_id_allocator.allocate_owned(42).0);
	let requester_param_id_69 = RequesterParamId(requester_param_id_allocator.allocate_owned(69).0);
	let requester_param_id_0 = RequesterParamId(requester_param_id_allocator.allocate_owned(0).0);
    app.world_mut().spawn({
		let mut requests = requester_api::Requests::<IntDT>::default();
        requests.push(requester_api::RequestArgs { param_id: requester_param_id_42, params: 42, allowed_tick: DirtyState::Dirty(DirtiedTick(10)) });
        requests.push(requester_api::RequestArgs { param_id: requester_param_id_42, params: 42, allowed_tick: DirtyState::Dirty(DirtiedTick(10)) });
        requests.push(requester_api::RequestArgs { param_id: requester_param_id_69, params: 69, allowed_tick: DirtyState::UpToDate });
        requests.push(requester_api::RequestArgs { param_id: requester_param_id_0, params: 0, allowed_tick: DirtyState::Dirty(DirtiedTick(5)) });
        requests.push(requester_api::RequestArgs { param_id: requester_param_id_0, params: 0, allowed_tick: DirtyState::Dirty(DirtiedTick(10)) });
        requests
    });
    let fulfiller_entity = app.world_mut().spawn((fulfiller_api::Costs::<IntDT>::default(), fulfiller_api::Requests::<IntDT>::default())).id();
    app.add_systems(
        Update,
        (move |cost_requests: Res<fulfiller_api::CostRequests<IntDT>>, mut costs: Query<&mut fulfiller_api::Costs<IntDT>>| {
            assert_eq!(cost_requests.len(), 4);
			let mut hits = 0;
			for cost_request in cost_requests.iter() {
				match cost_request {
					fulfiller_api::CostRequestArgs { param_id: _, params: 42, allowed_tick: DirtyState::Dirty(DirtiedTick(10)) } => { hits |= 1; }
					fulfiller_api::CostRequestArgs { param_id: _, params: 69, allowed_tick: DirtyState::UpToDate } => { hits |= 2; }
					fulfiller_api::CostRequestArgs { param_id: _, params: 0, allowed_tick: DirtyState::Dirty(DirtiedTick(5)) } => { hits |= 4; }
					fulfiller_api::CostRequestArgs { param_id: _, params: 0, allowed_tick: DirtyState::Dirty(DirtiedTick(10)) } => { hits |= 8; }
					_ => panic!("Invalid CostRequestArgs recieved")
				}
			}
			assert_eq!(hits, 15);
            let mut costs = costs.get_mut(fulfiller_entity).unwrap();
            costs.push(Some(0.5));
            costs.push(Some(0.4));
            costs.push(Some(0.3));
            costs.push(Some(0.2));
        })
        .in_set(fulfiller_api::DataSet::<IntDT>::RequestCosts),
    );
    app.add_systems(
        Update,
        (move |requests: Query<&fulfiller_api::Requests<IntDT>>| {
            let requests = requests.get(fulfiller_entity).unwrap();
            assert_eq!(requests.len(), 4);
            let mut hits = 0;
			for request in requests.iter() {
				match request {
					fulfiller_api::RequestArgs { param_id: _, params: 42, allowed_tick: DirtyState::Dirty(DirtiedTick(10)) } => { hits |= 1; }
					fulfiller_api::RequestArgs { param_id: _, params: 69, allowed_tick: DirtyState::UpToDate } => { hits |= 2; }
					fulfiller_api::RequestArgs { param_id: _, params: 0, allowed_tick: DirtyState::Dirty(DirtiedTick(5)) } => { hits |= 4; }
					fulfiller_api::RequestArgs { param_id: _, params: 0, allowed_tick: DirtyState::Dirty(DirtiedTick(10)) } => { hits |= 8; }
					_ => panic!("Invalid RequestArgs recieved")
				}
			}
			assert_eq!(hits, 15);
        })
        .in_set(fulfiller_api::DataSet::<IntDT>::RequestData),
    );
    app.update();
}

// Any message sent to a storage.
enum Event {
	Request((Entity, requester_api::RequestArgs<IntDT>)),
	Cancel((Entity, requester_api::CancelArgs)),
	PassCost((Entity, fulfiller_api::CostArgs)),
	PassData((Entity, fulfiller_api::PassDataArgs<IntDT>)),
	Dirty((Entity, fulfiller_api::DirtyDataArgs<IntDT>)),
	Fail((Entity, fulfiller_api::FailArgs)),
}

// Any message sent from a storage.
enum Check {
	CostRequest
}

fn tester(events: HashMap<u32, Vec<Event>>, checks: HashMap<u32, Vec<Check>>) {
	let mut app = App::new();
	app.add_plugins(BileDataPlugin);
	app.add_simple_storage::<IntDT>();

}

#[test]
fn fuzzer() {

}
