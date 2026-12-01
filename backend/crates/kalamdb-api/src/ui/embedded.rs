//! Embedded Admin UI assets
//!
//! This module embeds the compiled React Admin UI into the server binary.
//! Files are compressed at compile time and served with proper MIME types.
//!
//! To update the embedded UI:
//! 1. Run `npm run build` in the `ui/` directory
//! 2. Rebuild the server with `cargo build`

use std::{borrow::Cow, sync::{Arc, OnceLock}};

use actix_web::{web, HttpRequest, HttpResponse};
use kalamdb_auth::UserRepository;
use kalamdb_configs::AuthSettings;
use log::debug;
use rust_embed::Embed;

use super::{current_ui_auth_mode, RenderedAdminDocuments, UiRuntimeConfig};

/// Embedded UI assets from ui/dist directory
/// Files are compressed at compile time using rust-embed's compression feature
#[derive(Embed)]
#[folder = "../../../ui/dist"]
#[prefix = ""]
#[exclude = "*.map"]
struct UiAssets;

fn embedded_index_html() -> Option<&'static str> {
    static HTML: OnceLock<Option<String>> = OnceLock::new();
    HTML.get_or_init(|| {
        UiAssets::get("index.html")
            .map(|content| String::from_utf8_lossy(content.data.as_ref()).into_owned())
    })
    .as_deref()
}

fn static_asset_cache_control(path: &str) -> Option<&'static str> {
    // Hashed Vite files are safe to cache forever. Dev builds read ui/dist from disk, so a
    // year-long cache would hide a rebuild.
    if cfg!(debug_assertions) || !path.starts_with("assets/") {
        return None;
    }
    Some("public, max-age=31536000, immutable")
}

async fn admin_ui_document(
    documents: &RenderedAdminDocuments,
    user_repo: &dyn UserRepository,
    auth: &AuthSettings,
) -> HttpResponse {
    let mode = current_ui_auth_mode(user_repo, auth).await;
    documents.response(mode)
}

fn embedded_asset_body(data: Cow<'static, [u8]>) -> web::Bytes {
    match data {
        Cow::Borrowed(bytes) => web::Bytes::from_static(bytes),
        Cow::Owned(bytes) => web::Bytes::from(bytes),
    }
}

fn is_missing_static_asset(path: &str) -> bool {
    const ASSET_EXTENSIONS: &[&str] = &[
        "css", "gif", "ico", "jpeg", "jpg", "js", "map", "otf", "png", "svg", "ttf", "wasm",
        "webp", "woff", "woff2",
    ];
    path.rsplit_once('.')
        .map(|(_, ext)| ASSET_EXTENSIONS.iter().any(|asset| ext.eq_ignore_ascii_case(asset)))
        .unwrap_or(false)
}

/// Serve embedded UI assets
///
/// Handles requests to /ui/* and serves the appropriate static file.
/// Falls back to index.html for client-side routing (SPA behavior).
pub async fn serve_embedded_ui(
    req: HttpRequest,
    documents: Option<web::Data<RenderedAdminDocuments>>,
    user_repo: web::Data<Arc<dyn UserRepository>>,
    auth: web::Data<AuthSettings>,
) -> HttpResponse {
    let path = req.match_info().query("path");

    // Normalize path - remove leading slash if present
    let path = path.trim_start_matches('/');

    // Empty path means index.html
    let path = if path.is_empty() { "index.html" } else { path };

    debug!("[embedded_ui] Serving path: {}", path);

    // Try to find the exact file
    if path == "index.html" {
        if let Some(documents) = documents.as_ref() {
            return admin_ui_document(documents, user_repo.get_ref().as_ref(), auth.get_ref())
                .await;
        }
    } else if let Some(content) = UiAssets::get(path) {
        let mime_type = mime_guess::from_path(path).first_or_octet_stream().to_string();

        debug!("[embedded_ui] Found file: {} (mime: {})", path, mime_type);

        let mut response = HttpResponse::Ok();
        response.content_type(mime_type);
        if let Some(cache_control) = static_asset_cache_control(path) {
            response.insert_header(("Cache-Control", cache_control));
        }
        return response.body(embedded_asset_body(content.data));
    }

    if is_missing_static_asset(path) {
        debug!("[embedded_ui] Static asset not found: {}", path);
        return HttpResponse::NotFound().finish();
    }

    debug!("[embedded_ui] File not found: {}, falling back to index.html", path);

    // For non-existent paths, serve index.html (SPA fallback)
    // This allows client-side routing to work
    if let Some(documents) = documents.as_ref() {
        return admin_ui_document(documents, user_repo.get_ref().as_ref(), auth.get_ref()).await;
    }

    // No UI built - show helpful message
    HttpResponse::NotFound().body(
        "<html><body><h1>Admin UI Not Built</h1><p>The Admin UI assets were not found in the \
         binary.</p><p>To build the UI:</p><ol><li>Run <code>cd ui && npm install && npm run \
         build</code></li><li>Rebuild the server with <code>cargo \
         build</code></li></ol></body></html>",
    )
}

/// Configure embedded UI routes
///
/// Mounts the embedded UI at /ui with fallback for SPA routing.
pub fn configure_embedded_ui(cfg: &mut web::ServiceConfig, runtime_config: UiRuntimeConfig) {
    if let Some(html) = embedded_index_html() {
        cfg.app_data(web::Data::new(RenderedAdminDocuments::from_html(
            html,
            &runtime_config,
        )));
    }

    cfg.app_data(web::Data::new(runtime_config)).service(
        web::scope("/ui")
            .route("/runtime-config.js", web::get().to(super::serve_runtime_config_script))
            // Catch-all for UI routes
            .route("", web::get().to(serve_embedded_ui))
            .route("/", web::get().to(serve_embedded_ui))
            .route("/{path:.*}", web::get().to(serve_embedded_ui)),
    );
}

/// Check if UI assets are available in the binary
pub fn is_ui_embedded() -> bool {
    UiAssets::get("index.html").is_some()
}

#[cfg(test)]
mod tests {
    use super::{is_missing_static_asset, is_ui_embedded};

    #[test]
    fn embedded_ui_packs_index_html() {
        assert!(
            is_ui_embedded(),
            "embedded-ui is enabled but ui/dist/index.html was not packed into the binary"
        );
    }

    #[test]
    fn missing_favicon_is_a_static_asset() {
        assert!(is_missing_static_asset("functions/concerts_e2e.book_tickets/favicon.png"));
        assert!(!is_missing_static_asset("functions/concerts_e2e.book_tickets"));
        assert!(!is_missing_static_asset("functions/concerts_e2e.book_tickets/test"));
    }
}
