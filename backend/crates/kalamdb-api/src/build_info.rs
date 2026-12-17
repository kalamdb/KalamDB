//! Commit identity compiled into the API crate.
//!
//! This stays out of `kalamdb-observability`. That crate is below the rest of
//! the server graph, and a git hash embedded there rebuilds every dependent
//! crate on the next commit.

pub const BUILD_DATE: &str = match option_env!("BUILD_DATE") {
    Some(value) => value,
    None => "unknown",
};
