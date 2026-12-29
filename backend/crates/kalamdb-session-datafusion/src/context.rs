use std::any::Any;

use datafusion::{
    common::config::{ConfigEntry, ConfigExtension, ExtensionOptions},
    execution::context::SessionState,
};
use kalamdb_commons::{
    models::{ReadContext, Role, UserId},
    PolicyCommand,
};
use kalamdb_session::UserContext;

/// Install a config extension on a session state.
///
/// Callers share this so user, transaction, and diagnostics extensions are
/// attached the same way.
#[inline]
pub fn install_extension<T: ConfigExtension>(state: &mut SessionState, extension: T) {
    state.config_mut().options_mut().extensions.insert(extension);
}

macro_rules! empty_config_extension {
    ($ty:ty, $prefix:literal) => {
        impl ExtensionOptions for $ty {
            fn as_any(&self) -> &dyn Any {
                self
            }

            fn as_any_mut(&mut self) -> &mut dyn Any {
                self
            }

            fn cloned(&self) -> Box<dyn ExtensionOptions> {
                Box::new(self.clone())
            }

            fn set(&mut self, _key: &str, _value: &str) -> datafusion::common::Result<()> {
                Ok(())
            }

            fn entries(&self) -> Vec<ConfigEntry> {
                Vec::new()
            }
        }

        impl ConfigExtension for $ty {
            const PREFIX: &'static str = $prefix;
        }
    };
}

/// Session-level user context stored in DataFusion config extensions.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SessionUserContext {
    pub user_id: UserId,
    pub role: Role,
    /// Original caller for delegated USER table mutations.
    pub authenticated_role: Role,
    pub read_context: ReadContext,
    pub missing_partition_user: bool,
}

impl Default for SessionUserContext {
    fn default() -> Self {
        Self::from(UserContext::default())
    }
}

impl SessionUserContext {
    #[inline]
    pub fn new(user_id: UserId, role: Role, read_context: ReadContext) -> Self {
        Self {
            user_id,
            role,
            authenticated_role: role,
            read_context,
            missing_partition_user: false,
        }
    }

    #[inline]
    pub fn into_user_context(self) -> UserContext {
        UserContext::new(self.user_id, self.role, self.read_context)
    }
}

impl From<UserContext> for SessionUserContext {
    fn from(value: UserContext) -> Self {
        Self {
            user_id: value.user_id,
            role: value.role,
            authenticated_role: value.role,
            read_context: value.read_context,
            missing_partition_user: false,
        }
    }
}

impl From<&UserContext> for SessionUserContext {
    fn from(value: &UserContext) -> Self {
        Self {
            user_id: value.user_id.clone(),
            role: value.role,
            authenticated_role: value.role,
            read_context: value.read_context,
            missing_partition_user: false,
        }
    }
}

empty_config_extension!(SessionUserContext, "kalamdb_user");

/// DataFusion adapter for the shared connection/request setting state.
#[derive(Clone, Debug, Default)]
pub struct SessionConfigValues(pub kalamdb_session::SessionSettings);

impl SessionConfigValues {
    pub fn new() -> Self {
        Self::default()
    }
}
impl std::ops::Deref for SessionConfigValues {
    type Target = kalamdb_session::SessionSettings;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
empty_config_extension!(SessionConfigValues, "kalamdb_session_config");

/// Per-operation RLS command used while a provider performs DML visibility scans.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RlsCommandContext {
    pub command: PolicyCommand,
}

impl Default for RlsCommandContext {
    fn default() -> Self {
        Self {
            command: PolicyCommand::Select,
        }
    }
}

empty_config_extension!(RlsCommandContext, "kalamdb_rls_command");

/// Session flag used to opt into scan-level diagnostics for `EXPLAIN ANALYZE`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct ScanDiagnosticsContext {
    enabled: bool,
}

impl ScanDiagnosticsContext {
    #[inline]
    pub fn enabled() -> Self {
        Self { enabled: true }
    }

    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.enabled
    }
}

empty_config_extension!(ScanDiagnosticsContext, "kalamdb_scan_diagnostics");

/// Marks a session whose `SELECT *` must omit storage columns.
///
/// The PostgreSQL wire and the extension bridge install this. The Kalam SQL
/// API does not, so `SELECT *` there still returns `_version` and `_deleted`.
#[derive(Debug, Clone, Default)]
pub struct PostgresStar;

empty_config_extension!(PostgresStar, "kalamdb_postgres_star");
