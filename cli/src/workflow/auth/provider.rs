use kalam_client::{credentials::CredentialStore, AuthProvider};

use crate::{
    error::{CLIError, Result},
    workflow::{
        auth::credentials::open_credentials_store,
        dev::server::local_server_root_password,
        project::{
            connection_url::server_urls_match,
            resolve::{resolve_kalam_profile, ResolvedEnvironment},
        },
        WorkflowContext,
    },
};

pub(crate) fn load_project_profile_token(
    ctx: &WorkflowContext,
    environment: &ResolvedEnvironment,
) -> Result<Option<String>> {
    let Some(profile) = resolve_kalam_profile(&ctx.project_root)? else {
        return Ok(None);
    };

    let store = open_credentials_store()?;
    let credentials = store.get_credentials(&profile).map_err(|error| {
        CLIError::ConfigurationError(format!(
            "failed to load credentials for profile '{profile}': {error}"
        ))
    })?;

    let Some(credentials) = credentials else {
        return Ok(None);
    };

    if let Some(stored_url) = credentials.server_url.as_deref() {
        if !server_urls_match(stored_url, &environment.url) {
            return Ok(None);
        }
    }

    if credentials.is_expired() {
        return Ok(None);
    }

    Ok(Some(credentials.jwt_token))
}

pub(crate) fn resolve_workflow_auth_provider(
    ctx: &WorkflowContext,
    environment: &ResolvedEnvironment,
) -> Result<AuthProvider> {
    // Explicit override (isolated `dev --exec`) must win over project profile credentials and
    // must not depend on `dev.auto_start_db`, which does not gate `--exec`.
    if let Some(password) = ctx.root_password_override.clone() {
        return Ok(AuthProvider::system_user_auth(password));
    }

    if let Some(token) = load_project_profile_token(ctx, environment)? {
        return Ok(AuthProvider::jwt_token(token));
    }

    if let Some(profile) = resolve_kalam_profile(&ctx.project_root)? {
        let mut expired_for_this_server = false;
        if let Ok(store) = open_credentials_store() {
            if let Ok(Some(credentials)) = store.get_credentials(&profile) {
                if credentials
                    .server_url
                    .as_deref()
                    .is_some_and(|stored| !server_urls_match(stored, &environment.url))
                {
                    return Err(CLIError::ConfigurationError(format!(
                        "profile '{profile}' was saved for {} but this project uses {}; run \
                         `kalam login --instance {profile}` from the project directory or pass \
                         `--url`",
                        credentials.server_url.as_deref().unwrap_or("another server"),
                        environment.url
                    )));
                }
                if credentials.is_expired() {
                    expired_for_this_server = true;
                }
            }
        }
        if !expired_for_this_server {
            return Err(CLIError::ConfigurationError(format!(
                "profile '{profile}' from .env was not found in ~/.kalam credentials; run `kalam \
                 login --instance {profile}`"
            )));
        }
    }

    if ctx.config.dev.auto_start_db {
        if let Some(password) = local_server_root_password(&ctx.project_root, &ctx.config)? {
            return Ok(AuthProvider::system_user_auth(password));
        }
    }

    if let Some(token) = ctx.cli_config.auth.as_ref().and_then(|auth| auth.jwt_token.clone()) {
        return Ok(AuthProvider::jwt_token(token));
    }

    let store = open_credentials_store()?;
    if let Some(credentials) =
        store.get_workflow_env_credentials(&environment.name).map_err(|error| {
            CLIError::ConfigurationError(format!("failed to load workflow credentials: {error}"))
        })?
    {
        return Ok(AuthProvider::jwt_token(credentials.jwt_token));
    }

    Ok(AuthProvider::none())
}
