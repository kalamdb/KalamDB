//! KalamDB Server Library
//!
//! This library exposes server modules for integration testing.

/// Install aws-lc-rs before any `reqwest::Client::build()` / rustls config in
/// this process (covers integration tests that never enter `main()`).
#[ctor::ctor(unsafe)]
fn install_rustls_provider_before_main() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

pub mod connection_guard;
pub mod http_runtime;
pub mod http_server;
pub mod lifecycle;
pub mod logging;
pub mod middleware;
pub mod process;
pub mod routes;
pub mod shutdown;
pub mod startup;
