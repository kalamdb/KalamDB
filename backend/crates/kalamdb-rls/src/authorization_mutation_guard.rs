use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, LazyLock,
};

use crate::principal_epochs::{EpochCounter, StripedEpochTable};

/// One counter (table-global, scope-global, or principal-stripe) held by an
/// [`AuthorizationMutationGuard`].
pub enum EpochTarget {
    TableGlobal(Arc<EpochCounter>),
    ScopeGlobal(Arc<StripedEpochTable>),
    ScopeStripe(Arc<StripedEpochTable>, usize),
}

impl EpochTarget {
    #[inline]
    fn begin(&self) {
        match self {
            Self::TableGlobal(counter) => counter.begin(),
            Self::ScopeGlobal(scope) => scope.global().begin(),
            Self::ScopeStripe(scope, stripe) => scope.stripe(*stripe).begin(),
        }
    }

    #[inline]
    fn end(&self) {
        match self {
            Self::TableGlobal(counter) => counter.end(),
            Self::ScopeGlobal(scope) => scope.global().end(),
            Self::ScopeStripe(scope, stripe) => scope.stripe(*stripe).end(),
        }
    }
}

enum Targets {
    One(Option<EpochTarget>),
    Many(Vec<EpochTarget>),
}

// Procedures may consult multiple relations. Only registered membership
// mutations participate. The unscoped write fast path takes no extra atomics.
static REPLAY_EPOCH: LazyLock<EpochCounter> = LazyLock::new(EpochCounter::new);

/// Marks a membership table (or specific principal stripes within it) as unstable
/// while a logical mutation is visible.
pub struct AuthorizationMutationGuard {
    any_active: Arc<AtomicU64>,
    targets: Targets,
    tracks_replay: bool,
}

impl AuthorizationMutationGuard {
    pub fn replay_generation() -> Option<u64> {
        let generation = REPLAY_EPOCH.generation();
        (!REPLAY_EPOCH.has_active_mutations()).then_some(generation)
    }

    pub fn begin_one(any_active: Arc<AtomicU64>, target: Option<EpochTarget>) -> Self {
        any_active.fetch_add(1, Ordering::SeqCst);
        if let Some(ref target) = target {
            REPLAY_EPOCH.begin();
            target.begin();
        }
        Self {
            any_active,
            tracks_replay: target.is_some(),
            targets: Targets::One(target),
        }
    }

    /// Wrap an already-incremented `(any_active, target)` pair so callers using
    /// a lock-free fast path can verify state before entering the guard.
    pub fn from_started_one(any_active: Arc<AtomicU64>, target: EpochTarget) -> Self {
        Self {
            any_active,
            targets: Targets::One(Some(target)),
            tracks_replay: false,
        }
    }

    pub fn begin_many(any_active: Arc<AtomicU64>, mut targets: Vec<EpochTarget>) -> Self {
        if targets.len() <= 1 {
            return Self::begin_one(any_active, targets.pop());
        }
        any_active.fetch_add(1, Ordering::SeqCst);
        REPLAY_EPOCH.begin();
        for target in &targets {
            target.begin();
        }
        Self {
            any_active,
            targets: Targets::Many(targets),
            tracks_replay: true,
        }
    }
}

impl Drop for AuthorizationMutationGuard {
    fn drop(&mut self) {
        match &self.targets {
            Targets::One(Some(target)) => target.end(),
            Targets::One(None) => {},
            Targets::Many(targets) => targets.iter().for_each(EpochTarget::end),
        }
        if self.tracks_replay {
            REPLAY_EPOCH.end();
        }
        self.any_active.fetch_sub(1, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registered_membership_changes_fence_replays_until_all_writers_finish() {
        let active = Arc::new(AtomicU64::new(0));
        let target = || EpochTarget::TableGlobal(Arc::new(EpochCounter::new()));
        let before = AuthorizationMutationGuard::replay_generation().unwrap();
        let single = AuthorizationMutationGuard::begin_one(active.clone(), Some(target()));
        let batch = AuthorizationMutationGuard::begin_many(active, vec![target(), target()]);
        assert!(AuthorizationMutationGuard::replay_generation().is_none());
        drop(single);
        assert!(AuthorizationMutationGuard::replay_generation().is_none());
        drop(batch);
        assert_ne!(AuthorizationMutationGuard::replay_generation().unwrap(), before);
    }
}
