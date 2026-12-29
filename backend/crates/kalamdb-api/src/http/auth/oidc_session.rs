//! Shared OIDC broker session issuance for device flow and code/token exchange.

#![expect(clippy::result_large_err)] // actix HttpResponse as Err
use std::sync::Arc;

use actix_web::{cookie::Cookie, HttpResponse};
use kalamdb_auth::{
    auth_cookie_config, authenticate, create_auth_cookie, create_refresh_cookie, issue_auth_tokens,
    AuthRequest, IssuedAuthTokens, UserRepository,
};
use kalamdb_commons::{models::ConnectionInfo, AuthType, Role};
use kalamdb_configs::{AuthOidcSettings, AuthSettings};
use kalamdb_core::app_context::AppContext;

use super::{
    audit, map_auth_error_to_response,
    models::{AuthErrorResponse, UserInfo},
};

/// Brokered OIDC login endpoints cannot issue KalamDB-local user sessions when
/// OIDC is disabled or configured for mapped external user IDs.
pub(super) fn oidc_broker_login_disabled(oidc: &AuthOidcSettings) -> bool {
    oidc.mapped_user_ids || !oidc.enabled
}

pub(super) struct IssuedOidcSession {
    pub(super) auth_cookie: Cookie<'static>,
    pub(super) refresh_cookie: Cookie<'static>,
    pub(super) tokens: IssuedAuthTokens,
    pub(super) user: UserInfo,
    pub(super) admin_ui_access: bool,
}

pub(super) async fn issue_oidc_session(
    app_context: &Arc<AppContext>,
    user_repo: &Arc<dyn UserRepository>,
    config: &AuthSettings,
    id_token: String,
    connection_info: &ConnectionInfo,
    flow_label: &str,
) -> Result<IssuedOidcSession, HttpResponse> {
    if config.oidc.mapped_user_ids {
        return Err(HttpResponse::Forbidden().finish());
    }

    let auth_result =
        authenticate(AuthRequest::Jwt { token: id_token }, connection_info, user_repo)
            .await
            .map_err(|error| {
                log::warn!("OIDC {flow_label} authentication failed: {error}");
                map_auth_error_to_response(error)
            })?;

    let user = auth_result.user;
    let admin_ui_access = matches!(user.role, Role::Dba | Role::System);
    let tokens =
        issue_auth_tokens(&user.user_id, &user.role, user.email.as_deref(), AuthType::Oidc, config)
            .map_err(|error| {
                log::error!("Error generating tokens after OIDC {flow_label}: {error}");
                HttpResponse::InternalServerError()
                    .json(AuthErrorResponse::new("internal_error", "Failed to generate token"))
            })?;

    let cookie_config = auth_cookie_config(config);
    let auth_cookie =
        create_auth_cookie(&tokens.access_token, tokens.access_expires_in, &cookie_config);
    let refresh_cookie =
        create_refresh_cookie(&tokens.refresh_token, tokens.refresh_expires_in, &cookie_config);

    let created_at = chrono::DateTime::from_timestamp_millis(user.created_at)
        .unwrap_or_else(chrono::Utc::now)
        .to_rfc3339();
    let updated_at = chrono::DateTime::from_timestamp_millis(user.updated_at)
        .unwrap_or_else(chrono::Utc::now)
        .to_rfc3339();

    if admin_ui_access {
        audit::record_admin_login(app_context, &user.user_id, connection_info).await;
    }

    Ok(IssuedOidcSession {
        auth_cookie,
        refresh_cookie,
        tokens,
        user: UserInfo {
            id: user.user_id,
            role: user.role,
            name: user.name,
            email: user.email,
            created_at,
            updated_at,
        },
        admin_ui_access,
    })
}
