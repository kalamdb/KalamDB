use std::sync::Arc;

use actix_web::{web, HttpRequest, HttpResponse};
use kalamdb_auth::{extract_client_ip_secure, UserRepository};
use kalamdb_configs::{AuthOidcSettings, AuthSettings};
use kalamdb_core::app_context::AppContext;
use oauth2_reqwest::ReqwestClient as OidcHttpClient;
use openidconnect::{
    core::{CoreClient, CoreProviderMetadata},
    AuthType, AuthorizationCode, ClientId, ClientSecret, IssuerUrl, PkceCodeVerifier, RedirectUrl,
    TokenResponse as OidcTokenResponse,
};

use super::{
    models::{AuthErrorResponse, LoginResponse, OidcCodeExchangeRequest, OidcTokenExchangeRequest},
    oidc_session::{issue_oidc_session, oidc_broker_login_disabled},
};
use crate::limiter::RateLimiter;

pub async fn oidc_code_exchange_handler(
    req: HttpRequest,
    app_context: web::Data<Arc<AppContext>>,
    user_repo: web::Data<Arc<dyn UserRepository>>,
    config: web::Data<AuthSettings>,
    rate_limiter: web::Data<Arc<RateLimiter>>,
    body: web::Json<OidcCodeExchangeRequest>,
) -> HttpResponse {
    let connection_info = extract_client_ip_secure(&req);
    if !rate_limiter.get_ref().check_auth_rate(&connection_info) {
        return HttpResponse::TooManyRequests().json(AuthErrorResponse::new(
            "rate_limited",
            "Too many authentication attempts. Please retry shortly.",
        ));
    }

    let oidc = &app_context.config().auth.oidc;
    if oidc_broker_login_disabled(oidc) {
        return HttpResponse::NotImplemented()
            .json(AuthErrorResponse::new("oidc_unavailable", "OIDC login is not configured"));
    }

    let id_token = match exchange_authorization_code(oidc, &body).await {
        Ok(token) => token,
        Err(message) => {
            log::warn!("OIDC code exchange failed: {}", message);
            return HttpResponse::Unauthorized()
                .json(AuthErrorResponse::new("unauthorized", "Invalid credentials"));
        },
    };

    complete_oidc_login(app_context, user_repo, config, id_token, connection_info).await
}

pub async fn oidc_token_exchange_handler(
    req: HttpRequest,
    app_context: web::Data<Arc<AppContext>>,
    user_repo: web::Data<Arc<dyn UserRepository>>,
    config: web::Data<AuthSettings>,
    rate_limiter: web::Data<Arc<RateLimiter>>,
    body: web::Json<OidcTokenExchangeRequest>,
) -> HttpResponse {
    let connection_info = extract_client_ip_secure(&req);
    if !rate_limiter.get_ref().check_auth_rate(&connection_info) {
        return HttpResponse::TooManyRequests().json(AuthErrorResponse::new(
            "rate_limited",
            "Too many authentication attempts. Please retry shortly.",
        ));
    }

    complete_oidc_login(app_context, user_repo, config, body.token.clone(), connection_info).await
}

async fn exchange_authorization_code(
    oidc: &AuthOidcSettings,
    request: &OidcCodeExchangeRequest,
) -> Result<String, String> {
    let issuer = oidc.issuer_str().ok_or_else(|| "auth.oidc.issuer is required".to_string())?;
    let client_id = oidc
        .client_id_str()
        .ok_or_else(|| "auth.oidc.client_id is required".to_string())?;
    let issuer = IssuerUrl::new(issuer.to_string()).map_err(|error| error.to_string())?;
    // Workspace reqwest uses rustls-no-provider; process provider comes from
    // server/cli main (or install_default here for library/test call sites).
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let http_client = reqwest::ClientBuilder::new()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map(OidcHttpClient::from)
        .map_err(|error| error.to_string())?;
    let metadata = CoreProviderMetadata::discover_async(issuer, &http_client)
        .await
        .map_err(|error| error.to_string())?;
    let client_secret = oidc
        .client_secret
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| ClientSecret::new(value.to_string()));
    let redirect_url = RedirectUrl::new(request.redirect_uri.clone())
        .map_err(|error| format!("invalid OIDC redirect_uri in exchange request: {error}"))?;
    let client = CoreClient::from_provider_metadata(
        metadata,
        ClientId::new(client_id.to_string()),
        client_secret,
    )
    .set_auth_type(AuthType::RequestBody)
    .set_redirect_uri(redirect_url);

    let token_response = client
        .exchange_code(AuthorizationCode::new(request.code.clone()))
        .map_err(|error| error.to_string())?
        .set_pkce_verifier(PkceCodeVerifier::new(request.code_verifier.clone()))
        .request_async(&http_client)
        .await
        .map_err(|error| error.to_string())?;

    OidcTokenResponse::id_token(&token_response)
        .map(|token| token.to_string())
        .ok_or_else(|| "OIDC provider did not return an ID token".to_string())
}

async fn complete_oidc_login(
    app_context: web::Data<Arc<AppContext>>,
    user_repo: web::Data<Arc<dyn UserRepository>>,
    config: web::Data<AuthSettings>,
    id_token: String,
    connection_info: kalamdb_commons::models::ConnectionInfo,
) -> HttpResponse {
    let session = match issue_oidc_session(
        app_context.get_ref(),
        user_repo.get_ref(),
        config.get_ref(),
        id_token,
        &connection_info,
        "login",
    )
    .await
    {
        Ok(session) => session,
        Err(response) => return response,
    };

    HttpResponse::Ok()
        .cookie(session.auth_cookie)
        .cookie(session.refresh_cookie)
        .json(LoginResponse {
            user: session.user,
            admin_ui_access: session.admin_ui_access,
            expires_at: session.tokens.expires_at.to_rfc3339(),
            access_token: session.tokens.access_token,
            refresh_token: session.tokens.refresh_token,
            refresh_expires_at: session.tokens.refresh_expires_at.to_rfc3339(),
        })
}
