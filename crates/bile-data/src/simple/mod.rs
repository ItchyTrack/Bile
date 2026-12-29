pub mod diff;
pub mod fulfiller_api;
pub mod ownership;
pub mod requester_api;
pub mod storage;

use crate::{DataType, setup::data_set};
use bevy::prelude::*;

data_set!(DataSet { PropagateDirty, Cancel, RequestCosts, ReturnCosts, RequestData, PassData });

pub fn configure<DT: DataType>(app: &mut App) {
	app.configure_sets(crate::RequestSchedule, (DataSet::<DT>::RequestCosts, DataSet::<DT>::ReturnCosts, DataSet::<DT>::RequestData).chain());
}
