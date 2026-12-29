use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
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

/// Marks a membership table (or specific principal stripes within it) as unstable
/// while a logical mutation is visible.
pub struct AuthorizationMutationGuard {
    any_active: Arc<AtomicU64>,
    targets: Targets,
}

impl AuthorizationMutationGuard {
    pub fn begin_one(any_active: Arc<AtomicU64>, target: Option<EpochTarget>) -> Self {
        any_active.fetch_add(1, Ordering::SeqCst);
        if let Some(ref target) = target {
            target.begin();
        }
        Self {
            any_active,
            targets: Targets::One(target),
        }
    }

    /// Wrap an already-incremented `(any_active, target)` pair so callers using
    /// a lock-free fast path can verify state before entering the guard.
    pub fn from_started_one(any_active: Arc<AtomicU64>, target: EpochTarget) -> Self {
        Self {
            any_active,
            targets: Targets::One(Some(target)),
        }
    }

    pub fn begin_many(any_active: Arc<AtomicU64>, mut targets: Vec<EpochTarget>) -> Self {
        if targets.len() <= 1 {
            return Self::begin_one(any_active, targets.pop());
        }
        any_active.fetch_add(1, Ordering::SeqCst);
        for target in &targets {
            target.begin();
        }
        Self {
            any_active,
            targets: Targets::Many(targets),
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
        self.any_active.fetch_sub(1, Ordering::SeqCst);
    }
}
