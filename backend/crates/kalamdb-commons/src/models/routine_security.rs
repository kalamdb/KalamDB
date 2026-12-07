//! Routine security mode persisted on `system.routines`.

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

/// PostgreSQL-style routine security.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub enum RoutineSecurityMode {
    /// Run as the calling principal (`SECURITY INVOKER`).
    #[default]
    Invoker,
    /// Run as the routine owner (`SECURITY DEFINER`).
    Definer,
}

impl RoutineSecurityMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Invoker => "INVOKER",
            Self::Definer => "DEFINER",
        }
    }
}
