use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};

use crate::epochs::MembershipEpoch;

/// Number of cache-line-aligned epoch stripes per registered RLS relation scope.
///
/// 1024 stripes × 64 bytes = 64 KiB fixed memory per scope, keeping false
/// invalidation under 0.1% at high user concurrency with zero per-user heap
/// allocations and zero eviction/ABA complexity.
pub const PRINCIPAL_EPOCH_STRIPES: usize = 1024;

/// Cache-line-aligned `(generation, active_mutations)` seqlock counter.
#[repr(align(64))]
#[derive(Debug, Default)]
pub struct EpochCounter {
    generation: AtomicU64,
    active_mutations: AtomicU64,
}

impl EpochCounter {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn begin(&self) {
        self.active_mutations.fetch_add(1, Ordering::SeqCst);
        self.generation.fetch_add(1, Ordering::SeqCst);
    }

    #[inline]
    pub fn end(&self) {
        self.generation.fetch_add(1, Ordering::SeqCst);
        self.active_mutations.fetch_sub(1, Ordering::SeqCst);
    }

    #[inline]
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    #[inline]
    pub fn has_active_mutations(&self) -> bool {
        self.active_mutations.load(Ordering::Acquire) != 0
    }
}

/// Fixed-size striped epoch table for one `(principal_column, input_columns)` scope.
#[derive(Debug)]
pub struct StripedEpochTable {
    global: EpochCounter,
    stripes: Box<[EpochCounter]>,
}

impl Default for StripedEpochTable {
    fn default() -> Self {
        Self {
            global: EpochCounter::default(),
            stripes: std::iter::repeat_with(EpochCounter::default)
                .take(PRINCIPAL_EPOCH_STRIPES)
                .collect(),
        }
    }
}

impl StripedEpochTable {
    #[inline]
    pub fn stripe_index(principal: &str) -> usize {
        // 64-bit FNV-1a hash; zero dependencies and uniform across UUIDs and numeric IDs.
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for byte in principal.as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        (hash as usize) & (PRINCIPAL_EPOCH_STRIPES - 1)
    }

    #[inline]
    pub fn global(&self) -> &EpochCounter {
        &self.global
    }

    #[inline]
    pub fn stripe(&self, index: usize) -> &EpochCounter {
        &self.stripes[index & (PRINCIPAL_EPOCH_STRIPES - 1)]
    }
}

/// Principal-scoped [`MembershipEpoch`] combining table-global, scope-global,
/// and principal-stripe monotonic counters into one monotonic `u64` sum.
#[derive(Debug, Clone)]
pub struct PrincipalEpochView {
    table_global: Arc<EpochCounter>,
    scope: Arc<StripedEpochTable>,
    stripe: usize,
}

impl PrincipalEpochView {
    pub fn new(
        table_global: Arc<EpochCounter>,
        scope: Arc<StripedEpochTable>,
        principal: &str,
    ) -> Self {
        Self {
            table_global,
            scope,
            stripe: StripedEpochTable::stripe_index(principal),
        }
    }
}

impl MembershipEpoch for PrincipalEpochView {
    #[inline]
    fn authorization_generation(&self) -> u64 {
        self.table_global
            .generation()
            .wrapping_add(self.scope.global().generation())
            .wrapping_add(self.scope.stripe(self.stripe).generation())
    }

    #[inline]
    fn has_active_authorization_mutations(&self) -> bool {
        self.table_global.has_active_mutations()
            || self.scope.global().has_active_mutations()
            || self.scope.stripe(self.stripe).has_active_mutations()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stripes_isolate_unrelated_principals_while_globals_advance_all() {
        let table_global = Arc::new(EpochCounter::new());
        let scope = Arc::new(StripedEpochTable::default());
        let alice = PrincipalEpochView::new(Arc::clone(&table_global), Arc::clone(&scope), "alice");
        let bob = PrincipalEpochView::new(Arc::clone(&table_global), Arc::clone(&scope), "bob");
        assert_ne!(
            StripedEpochTable::stripe_index("alice"),
            StripedEpochTable::stripe_index("bob")
        );

        let (alice_gen, bob_gen) =
            (alice.authorization_generation(), bob.authorization_generation());
        let bob_stripe = StripedEpochTable::stripe_index("bob");
        scope.stripe(bob_stripe).begin();
        assert!(
            bob.has_active_authorization_mutations() && !alice.has_active_authorization_mutations()
        );
        assert_eq!(alice.authorization_generation(), alice_gen);
        scope.stripe(bob_stripe).end();
        assert_eq!(
            (alice.authorization_generation(), bob.authorization_generation()),
            (alice_gen, bob_gen + 2)
        );

        table_global.begin();
        assert!(alice.has_active_authorization_mutations());
        table_global.end();
        scope.global().begin();
        assert!(alice.has_active_authorization_mutations());
        scope.global().end();
        assert_eq!(alice.authorization_generation(), alice_gen + 4);
    }
}
