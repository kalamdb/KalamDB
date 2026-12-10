//! Library entry point for kalam-cli components.
//!
//! Exposes reusable modules (formatter, session, config, etc.) so integration
//! tests and other crates can leverage CLI formatting and behaviors without
//! going through the binary entry point.

/// CLI version constant (avoids repeated env! macro calls)
pub const CLI_VERSION: &str = env!("CARGO_PKG_VERSION");

/// UTC build timestamp captured at compile time.
pub const CLI_BUILD_DATE: &str = match option_env!("BUILD_DATE") {
    Some(value) => value,
    None => "unknown",
};

pub mod agent_error;
pub mod completer;
pub mod config;
pub mod credentials;
pub mod design;
pub mod error;
pub mod formatter;
pub mod fs_atomic;
pub mod history;
pub mod history_menu;
pub mod http;
pub mod identifiers;
pub mod output;
pub mod parser;
pub mod process;
pub mod release_download;
pub mod release_target;
pub mod release_version;
pub mod self_update;
pub mod session;
pub mod sql_batch;
pub mod terminal_input;
pub mod terminal_ui;
pub mod update_check;
pub mod versions_manifest;
pub mod workflow;

pub use agent_error::{AgentError, AgentErrorCode};
pub use config::CLIConfiguration;
pub use credentials::FileCredentialStore;
pub use error::{CLIError, Result};
pub use formatter::OutputFormatter;
pub use session::{CLISession, OutputFormat};
