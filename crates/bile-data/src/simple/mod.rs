pub mod api;
pub mod cost;
pub mod diff;
pub mod ownership;
pub mod storage;

use crate::{DataType, setup::data_set};
use bevy::prelude::*;

data_set!(DataSet { PropagateDirty, Cancel, RequestCosts, ReturnCosts, RequestData, PassData });

pub fn configure<DT: DataType>(app: &mut App) {
	app.init_resource::<api::Removed<DT>>().add_observer(api::remove::<DT>);
	app.configure_sets(crate::RequestSchedule, (DataSet::<DT>::RequestCosts, DataSet::<DT>::ReturnCosts, DataSet::<DT>::RequestData).chain());
}
