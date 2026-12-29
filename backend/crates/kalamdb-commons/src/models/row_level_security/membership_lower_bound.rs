#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

/// A BIGINT lower bound from the same membership row as the equality key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct MembershipLowerBound {
    pub protected_column: u64,
    pub relation_column: u64,
    pub inclusive: bool,
}
