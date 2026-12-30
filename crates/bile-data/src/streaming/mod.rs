pub mod fulfiller_api;
pub mod gather;
pub mod requester_api;
pub mod storage;

use crate::setup::data_set;

data_set!(DataSet { PropagateDirty, Cancel, RequestCosts, ReturnCosts, RequestData, PassData });
