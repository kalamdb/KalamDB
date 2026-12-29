//! User models for system.users.

mod auth_data;
mod user;

pub use auth_data::{AuthData, OidcLink};
// Re-export from kalamdb-commons for convenience
pub use kalamdb_commons::models::{AuthType, Role};
pub use user::{User, DEFAULT_LOCKOUT_DURATION_MINUTES, DEFAULT_MAX_FAILED_ATTEMPTS};
