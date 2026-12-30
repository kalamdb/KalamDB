use serde::{Deserialize, Serialize};

use super::InnerJoinPlan;

/// JSON control frame, independent of the negotiated source row encoding.
#[derive(Serialize, Deserialize)]
pub struct InnerJoinAck {
    pub inner_join_v1: InnerJoinPlan,
}
