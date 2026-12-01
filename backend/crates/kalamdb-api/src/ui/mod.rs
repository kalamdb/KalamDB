//! UI transport helpers for embedded and filesystem-served admin assets.

#[cfg(feature = "embedded-ui")]
mod embedded;

use std::{path::PathBuf, sync::Arc};

use actix_web::{web, HttpResponse};
use kalamdb_auth::UserRepository;
use kalamdb_configs::AuthSettings;

/// Response header on the Admin UI HTML document.
///
/// `setup` means the first-run wizard. `login` means the server already has a
/// root password and the visitor must sign in. Page script cannot read the
/// headers of the navigation that loaded it, so the same value is also written
/// into `<meta name="kalam-auth">`.
pub const KALAM_AUTH_HEADER: &str = "X-Kalam-Auth";

#[derive(Debug, Clone)]
pub struct UiRuntimeConfig {
    backend_origin: Option<String>,
}

impl UiRuntimeConfig {
    pub fn new(backend_origin: Option<String>) -> Self {
        Self {
            backend_origin: backend_origin
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(|value| value.trim_end_matches('/').to_string()),
        }
    }

    fn script_body(&self) -> String {
        let mut payload = serde_json::Map::new();
        if let Some(backend_origin) = &self.backend_origin {
            payload.insert(
                "backendOrigin".to_string(),
                serde_json::Value::String(backend_origin.clone()),
            );
        }

        let payload = serde_json::Value::Object(payload);
        format!("window.__KALAMDB_RUNTIME_CONFIG__ = Object.freeze({payload});")
    }
}

pub(crate) fn ui_auth_mode(needs_setup: bool) -> &'static str {
    if needs_setup {
        "setup"
    } else {
        "login"
    }
}

fn strip_runtime_config_script(html: &str) -> String {
    let Some(marker) = html.find("runtime-config.js") else {
        return html.to_string();
    };
    let start = html[..marker].rfind("<script").unwrap_or(marker);
    let end = html[marker..]
        .find("</script>")
        .map(|offset| marker + offset + "</script>".len())
        .unwrap_or(html.len());
    let mut document = String::with_capacity(html.len().saturating_sub(end - start));
    document.push_str(&html[..start]);
    document.push_str(html[end..].trim_start_matches(['\n', '\r']));
    document
}

pub(crate) fn render_admin_document(html: &str, config: &UiRuntimeConfig, mode: &str) -> String {
    let html = strip_runtime_config_script(html);
    // The origin is server config, but it is still interpolated into HTML.
    let script = config.script_body().replace('<', "\\u003c");
    let injection =
        format!(r#"<meta name="kalam-auth" content="{mode}"><script>{script}</script>"#);
    match html.find("</head>") {
        Some(index) => {
            let mut document = String::with_capacity(html.len() + injection.len());
            document.push_str(&html[..index]);
            document.push_str(&injection);
            document.push_str(&html[index..]);
            document
        },
        None => format!("{injection}{html}"),
    }
}

/// Both auth screens, built once. Serving a page only picks one and bumps a refcount.
pub(crate) struct RenderedAdminDocuments {
    setup: web::Bytes,
    login: web::Bytes,
}

impl RenderedAdminDocuments {
    pub(crate) fn from_html(html: &str, config: &UiRuntimeConfig) -> Self {
        Self {
            setup: web::Bytes::from(render_admin_document(html, config, "setup")),
            login: web::Bytes::from(render_admin_document(html, config, "login")),
        }
    }

    pub(crate) fn response(&self, mode: &str) -> HttpResponse {
        let (header, body) = if mode == "setup" {
            ("setup", self.setup.clone())
        } else {
            ("login", self.login.clone())
        };
        HttpResponse::Ok()
            .insert_header((KALAM_AUTH_HEADER, header))
            .insert_header(("Cache-Control", "no-store"))
            .content_type("text/html; charset=utf-8")
            .body(body)
    }
}

pub(crate) async fn current_ui_auth_mode(
    user_repo: &dyn UserRepository,
    config: &AuthSettings,
) -> &'static str {
    match crate::http::auth::needs_initial_setup(user_repo, config).await {
        Ok(needs_setup) => ui_auth_mode(needs_setup),
        Err(error) => {
            log::error!("Failed to read Admin UI auth mode: {error}");
            ui_auth_mode(false)
        },
    }
}

async fn serve_runtime_config_script(runtime_config: web::Data<UiRuntimeConfig>) -> HttpResponse {
    HttpResponse::Ok()
        .insert_header(("Cache-Control", "no-store"))
        .content_type("application/javascript; charset=utf-8")
        .body(runtime_config.script_body())
}

async fn serve_admin_index(
    documents: web::Data<RenderedAdminDocuments>,
    user_repo: web::Data<Arc<dyn UserRepository>>,
    auth: web::Data<AuthSettings>,
) -> HttpResponse {
    let mode = current_ui_auth_mode(user_repo.get_ref().as_ref(), auth.get_ref()).await;
    documents.response(mode)
}

#[cfg(feature = "embedded-ui")]
pub fn configure_embedded_ui_routes(cfg: &mut web::ServiceConfig, runtime_config: UiRuntimeConfig) {
    embedded::configure_embedded_ui(cfg, runtime_config);
}

#[cfg(feature = "embedded-ui")]
pub fn is_embedded_ui_available() -> bool {
    embedded::is_ui_embedded()
}

#[cfg(not(feature = "embedded-ui"))]
pub fn is_embedded_ui_available() -> bool {
    false
}

pub fn configure_filesystem_ui_routes(
    cfg: &mut web::ServiceConfig,
    ui_path: &str,
    runtime_config: UiRuntimeConfig,
) {
    let ui_path = PathBuf::from(ui_path);
    let index_path = ui_path.join("index.html");

    let index_content = std::fs::read_to_string(&index_path).unwrap_or_else(|_| {
        "<html><body><h1>Admin UI not built</h1><p>Run 'pnpm build' in ui/ \
         directory</p></body></html>"
            .to_string()
    });
    let documents = web::Data::new(RenderedAdminDocuments::from_html(
        &index_content,
        &runtime_config,
    ));
    let runtime_config = web::Data::new(runtime_config);

    cfg.app_data(documents)
        .app_data(runtime_config)
        .route("/ui/runtime-config.js", web::get().to(serve_runtime_config_script))
        .route("/ui", web::get().to(serve_admin_index))
        .route("/ui/", web::get().to(serve_admin_index))
        .route("/ui/index.html", web::get().to(serve_admin_index))
        .service(
            actix_files::Files::new("/ui", ui_path).default_handler(web::to(serve_admin_index)),
        );
}

#[cfg(test)]
mod tests {
    use super::{render_admin_document, UiRuntimeConfig};

    #[test]
    fn test_runtime_config_script_includes_backend_origin_when_configured() {
        let script =
            UiRuntimeConfig::new(Some("https://kalamdb.masky.app/".to_string())).script_body();

        assert!(script.contains("backendOrigin"));
        assert!(script.contains("https://kalamdb.masky.app"));
    }

    #[test]
    fn test_runtime_config_script_omits_backend_origin_when_unset() {
        let script = UiRuntimeConfig::new(Some("   ".to_string())).script_body();

        assert_eq!(script, "window.__KALAMDB_RUNTIME_CONFIG__ = Object.freeze({});");
    }

    #[test]
    fn admin_document_inlines_config_and_drops_the_extra_script() {
        let html = "<html><head></head><body>\n<script src=\"/ui/runtime-config.js\"></script>\n\
                    <div id=\"root\"></div></body></html>";
        let rendered = render_admin_document(
            html,
            &UiRuntimeConfig::new(Some("https://db.example".to_string())),
            "login",
        );

        assert!(rendered.contains(r#"<meta name="kalam-auth" content="login">"#));
        assert!(rendered.contains("https://db.example"));
        assert!(!rendered.contains("runtime-config.js"));
        assert!(rendered.contains(r#"<div id="root">"#));
    }
}
