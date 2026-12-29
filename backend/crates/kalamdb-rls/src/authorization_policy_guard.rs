use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};

use kalamdb_commons::TableId;

use crate::epochs::PolicyCatalogEpoch;

#[derive(Clone)]
enum PolicyEpochSource {
    Atomic(Arc<AtomicU64>),
    Trait(Arc<dyn PolicyCatalogEpoch>),
}

/// Captures the policy-catalog generation used by a bound live evaluator.
///
/// CREATE/ALTER/DROP POLICY must fail closed for already-bound subscriptions.
#[derive(Clone)]
pub struct AuthorizationPolicyGuard {
    table_id: TableId,
    expected_generation: u64,
    source: PolicyEpochSource,
}

impl std::fmt::Debug for AuthorizationPolicyGuard {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AuthorizationPolicyGuard")
            .field("table_id", &self.table_id)
            .field("expected_generation", &self.expected_generation)
            .finish_non_exhaustive()
    }
}

impl AuthorizationPolicyGuard {
    pub fn capture(table_id: TableId, source: Arc<dyn PolicyCatalogEpoch>) -> Result<Self, String> {
        if let Some(atomic) = source.policy_generation_atomic(&table_id)? {
            let expected_generation = atomic.load(Ordering::Acquire);
            return Ok(Self {
                table_id,
                expected_generation,
                source: PolicyEpochSource::Atomic(atomic),
            });
        }
        let expected_generation = source.policy_generation(&table_id)?;
        Ok(Self {
            table_id,
            expected_generation,
            source: PolicyEpochSource::Trait(source),
        })
    }

    #[inline]
    pub fn is_current(&self) -> bool {
        match &self.source {
            PolicyEpochSource::Atomic(atomic) => {
                atomic.load(Ordering::Acquire) == self.expected_generation
            },
            PolicyEpochSource::Trait(source) => {
                source.policy_generation(&self.table_id).ok() == Some(self.expected_generation)
            },
        }
    }
}
