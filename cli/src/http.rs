//! Shared HTTP client construction for the CLI.
//!
//! Workspace reqwest uses `rustls-tls-native-roots-no-provider`, so every
//! `Client::build()` needs a process CryptoProvider. Binary `main` installs
//! one, but unit tests and library call sites do not enter `main`.

/// Install the aws-lc-rs rustls CryptoProvider (idempotent).
pub fn ensure_rustls_crypto_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

#[ctor::ctor(unsafe)]
fn install_rustls_provider_before_main() {
    ensure_rustls_crypto_provider();
}

/// `reqwest::Client::builder()` after ensuring a CryptoProvider is installed.
pub fn client_builder() -> reqwest::ClientBuilder {
    ensure_rustls_crypto_provider();
    reqwest::Client::builder()
}
