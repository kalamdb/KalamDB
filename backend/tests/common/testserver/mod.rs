#![allow(dead_code)]


/// reqwest client for tests. Workspace reqwest uses rustls no-provider.
pub fn http_client() -> reqwest::Client {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    reqwest::Client::builder()
        .build()
        .expect("test HTTP client")
}

pub mod auth_helper;
pub mod cluster;
pub mod consolidated_helpers;
pub mod fixtures;
pub mod flush;
pub mod flush_helpers;
pub mod http_server;
pub mod jobs;
pub mod query_helpers;
pub mod query_result_ext;
pub mod test_server;

// Re-export commonly used helpers
pub use query_result_ext::QueryResultTestExt;
pub use test_server::TestServer;
