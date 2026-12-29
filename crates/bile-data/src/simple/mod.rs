pub mod api;
pub mod cost;
pub mod diff;
pub mod ownership;
pub mod storage;

use crate::{DataType, setup::data_set};
use bevy::prelude::*;

data_set!(PropagateDirtySet { Storage, Notify });
data_set!(CancelSet { Storage, Handle });
data_set!(RequestSet { Receive, Cost, Dispatch, Handle });
data_set!(PassDataSet { Produce, Storage, Notify });

pub fn configure<DT: DataType>(app: &mut App) {
	use crate::{CancelSchedule, PassDataSchedule, PropagateDirtySchedule, RequestSchedule};
	app.init_resource::<api::Removed<DT>>().add_observer(api::remove::<DT>);
	app.configure_sets(PropagateDirtySchedule, (PropagateDirtySet::<DT>::Storage, PropagateDirtySet::<DT>::Notify).chain())
		.configure_sets(CancelSchedule, (CancelSet::<DT>::Storage, CancelSet::<DT>::Handle).chain())
		.configure_sets(
			RequestSchedule,
			(RequestSet::<DT>::Receive, RequestSet::<DT>::Cost, RequestSet::<DT>::Dispatch, RequestSet::<DT>::Handle).chain(),
		)
		.configure_sets(PassDataSchedule, (PassDataSet::<DT>::Produce, PassDataSet::<DT>::Storage, PassDataSet::<DT>::Notify).chain());
}
