//! Chaos, planted-bug, and disk-full robustness tests.
//!
//! Fast suite:
//! ```text
//! cargo nextest run -p kalamdb-server --test test_robustness
//! ```
//!
//! Slow randomized chaos:
//! ```text
//! cargo nextest run -p kalamdb-server --test test_robustness --run-ignored ignored-only
//! ```

mod support;

#[cfg(unix)]
mod chaos;
#[cfg(unix)]
mod disk_full;
#[cfg(unix)]
mod planted;
