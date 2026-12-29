#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

use super::{AuthorizationRelation, BoundExprShape, MembershipLowerBound};

/// Authorization semantics compiled from one policy expression.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(
    feature = "serde",
    derive(Serialize, Deserialize),
    serde(rename_all = "snake_case")
)]
pub enum PolicyProgram {
    RowLocal {
        expr: BoundExprShape,
    },
    AuthorizationRelation(AuthorizationRelation),
    // A separate variant prevents older readers from silently discarding a bound.
    BoundedMembership {
        relation: AuthorizationRelation,
        bound: MembershipLowerBound,
    },
}

impl PolicyProgram {
    pub fn relation(&self) -> Option<&AuthorizationRelation> {
        match self {
            Self::RowLocal { .. } => None,
            Self::AuthorizationRelation(relation) | Self::BoundedMembership { relation, .. } => {
                Some(relation)
            },
        }
    }

    pub fn lower_bound(&self) -> Option<MembershipLowerBound> {
        match self {
            Self::BoundedMembership { bound, .. } => Some(*bound),
            _ => None,
        }
    }
}
