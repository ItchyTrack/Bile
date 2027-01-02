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
fn request() {
    let mut app = App::new();
    app.add_plugins(BileDataPlugin);
    app.add_plugins(requester_api::RequesterApiPlugin::<IntDT>::default());
    app.add_plugins(fulfiller_api::FulfillerApiPlugin::<IntDT>::default());
    app.add_simple_storage::<IntDT>();
    let mut requester_param_id_allocator = ParamIdAllocator::default();
    let requester_param_id = RequesterParamId(requester_param_id_allocator.allocate_owned(42).0);
    app.world_mut().spawn({
        let mut requests = requester_api::Requests::<IntDT>::default();
        requests.push(requester_api::RequestArgs { param_id: requester_param_id, params: 42, allowed_tick: DirtyState::Dirty(DirtiedTick(10)) });
        requests
    });
    let fulfiller_entity = app.world_mut().spawn((fulfiller_api::Costs::<IntDT>::default(), fulfiller_api::Requests::<IntDT>::default())).id();
    app.add_systems(
        Update,
        (move |cost_requests: Res<fulfiller_api::CostRequests<IntDT>>, mut costs: Query<&mut fulfiller_api::Costs<IntDT>>| {
            assert_eq!(cost_requests.len(), 1);
            let cost_request = cost_requests.first().unwrap();
            assert_eq!(cost_request.params, 42);
            assert_eq!(cost_request.allowed_tick, DirtyState::Dirty(DirtiedTick(10)));
            let mut costs = costs.get_mut(fulfiller_entity).unwrap();
            costs.push(Some(0.5));
        })
        .in_set(fulfiller_api::DataSet::<IntDT>::RequestCosts),
    );
    app.add_systems(
        Update,
        (move |costs: Query<&fulfiller_api::Requests<IntDT>>| {
            let requests = costs.get(fulfiller_entity).unwrap();
            assert_eq!(requests.len(), 1);
            let request = requests.first().unwrap();
            assert_eq!(request.params, 42);
            assert_eq!(request.allowed_tick, DirtyState::Dirty(DirtiedTick(10)));
        })
        .in_set(fulfiller_api::DataSet::<IntDT>::RequestData),
    );
    app.update();
}
