//! KalamDB Server Library
#![recursion_limit = "256"]
//!
//! This library exposes server modules for integration testing.

/// Reference the early-memory constructor so the linker keeps its object file.
///
/// The C function is a process constructor. This does not call it.
#[doc(hidden)]
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
pub mod early_memory {
    unsafe extern "C" {
        fn kalamdb_early_memory_policy();
    }

    #[doc(hidden)]
    pub fn keep_linked() {
        std::hint::black_box(kalamdb_early_memory_policy as unsafe extern "C" fn());
    }
}

/// Install aws-lc-rs before any `reqwest::Client::build()` / rustls config in
/// this process (covers integration tests that never enter `main()`).
#[ctor::ctor(unsafe)]
fn install_rustls_provider_before_main() {
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    early_memory::keep_linked();
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

pub mod connection_guard;
mod jwt_secret;

pub mod http_runtime;
pub mod http_server;
pub mod lifecycle;
pub mod logging;
pub mod middleware;
pub mod process;
pub mod routes;
pub mod shutdown;
pub mod startup;
