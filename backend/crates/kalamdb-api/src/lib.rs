// KalamDB API Library
#![recursion_limit = "256"]
// This crate provides the REST API layer for KalamDB,
// including HTTP handlers, routes, and request/response models.

mod build_info;

pub mod http;
pub mod limiter;
pub mod routes;
pub mod ui;
pub mod ws;
