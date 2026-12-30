pub mod diff;
pub mod fulfiller_api;
pub mod ownership;
pub mod requester_api;
pub mod storage;

use crate::setup::data_set;

data_set!(DataSet { PropagateDirty, Cancel, RequestCosts, ReturnCosts, RequestData, PassData });
