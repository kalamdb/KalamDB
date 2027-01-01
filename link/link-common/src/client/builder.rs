use std::{
    fs,
    path::Path,
    sync::{Arc, Once, OnceLock, RwLock},
    time::Duration,
};

use rustls::pki_types::{pem::PemObject, CertificateDer};
#[cfg(feature = "healthcheck")]
use tokio::sync::Mutex;

#[cfg(feature = "healthcheck")]
use super::HealthCheckCache;
use super::{
    network::{Network, PoolSettings},
    KalamLinkClient, KalamLinkClientBuilder,
};
use crate::{
    auth::{AuthProvider, ResolvedAuth},
    error::{KalamLinkError, Result},
    models::{ConnectionOptions, HttpVersion, LoginResponse},
    query::AuthRefreshCallback,
    timeouts::KalamLinkTimeouts,
};

fn ensure_rustls_crypto_provider() {
    static INSTALL_RUSTLS_PROVIDER: Once = Once::new();

    INSTALL_RUSTLS_PROVIDER.call_once(|| {
        // Lazy fallback only: do not install from a process constructor. Apps
        // may call install_default() in main(); a ctor would win the write-once
        // slot first and panic those callers.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    });
}

/// Cache one rustls client config so each `reqwest::Client::build()` does not
/// reload macOS Keychain / platform native roots (~80ms, serialized).
pub(crate) fn shared_rustls_client_config(version: HttpVersion) -> rustls::ClientConfig {
    static CONFIG: OnceLock<rustls::ClientConfig> = OnceLock::new();
    let mut config = CONFIG
        .get_or_init(|| {
            ensure_rustls_crypto_provider();
            let native = rustls_native_certs::load_native_certs();
            if !native.errors.is_empty() {
                log::warn!(
                    "[CLIENT] native TLS root load reported {} error(s); continuing with {} \
                     cert(s)",
                    native.errors.len(),
                    native.certs.len()
                );
            }
            let mut roots = rustls::RootCertStore::empty();
            for cert in native.certs {
                let _ = roots.add(cert);
            }
            // Android's system store is a directory of PEM files. rustls-native-certs
            // only probes OpenSSL paths, which are empty inside an Android app, so
            // wss:// fails with "no native root CA certificates found".
            if roots.is_empty() {
                let added = load_android_system_roots(&mut roots);
                if added == 0 {
                    log::warn!(
                        "[CLIENT] No TLS roots from the native store or the Android system CA \
                         directory"
                    );
                } else {
                    log::info!("[CLIENT] Loaded {added} Android system CA certificates");
                }
            }
            let provider = rustls::crypto::CryptoProvider::get_default()
                .cloned()
                .unwrap_or_else(|| Arc::new(rustls::crypto::aws_lc_rs::default_provider()));
            rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .expect("rustls default protocol versions must be supported")
                .with_root_certificates(roots)
                .with_no_client_auth()
        })
        .clone();
    // Preconfigured TLS must offer only protocols enabled on this transport.
    config.alpn_protocols = match version {
        #[cfg(feature = "http2")]
        HttpVersion::Auto => vec![b"h2".to_vec(), b"http/1.1".to_vec()],
        #[cfg(feature = "http2")]
        HttpVersion::Http2 => vec![b"h2".to_vec()],
        _ => vec![b"http/1.1".to_vec()],
    };
    config
}

fn load_android_system_roots(roots: &mut rustls::RootCertStore) -> usize {
    const DIRS: &[&str] = &[
        "/system/etc/security/cacerts",
        "/apex/com.android.conscrypt/cacerts",
    ];
    let mut added = 0;
    for dir in DIRS {
        added += load_pem_cert_dir(roots, Path::new(dir));
    }
    added
}

fn load_pem_cert_dir(roots: &mut rustls::RootCertStore, dir: &Path) -> usize {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(_) => return 0,
    };
    let mut added = 0;
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Ok(bytes) = fs::read(&path) else {
            continue;
        };
        for cert in CertificateDer::pem_slice_iter(&bytes).flatten() {
            if roots.add(cert).is_ok() {
                added += 1;
            }
        }
    }
    added
}

pub(super) fn build_http_client(settings: &PoolSettings) -> Result<reqwest::Client> {
    let mut client_builder = reqwest::Client::builder()
        .timeout(settings.timeout)
        .connect_timeout(settings.connect_timeout)
        .pool_max_idle_per_host(settings.max_idle)
        .pool_idle_timeout(Duration::from_secs(90))
        .tls_backend_preconfigured(shared_rustls_client_config(settings.version));

    client_builder = match settings.version {
        HttpVersion::Http1 => {
            log::debug!("[CLIENT] Using HTTP/1.1 only");
            client_builder.http1_only()
        },
        #[cfg(feature = "http2")]
        HttpVersion::Http2 => {
            log::debug!("[CLIENT] Using HTTP/2 with prior knowledge");
            client_builder.http2_prior_knowledge()
        },
        #[cfg(not(feature = "http2"))]
        HttpVersion::Http2 => {
            log::warn!(
                "[CLIENT] HTTP/2 requested but 'http2' feature is not enabled; falling back \
                     to HTTP/1.1"
            );
            client_builder.http1_only()
        },
        HttpVersion::Auto => {
            log::debug!("[CLIENT] Using automatic HTTP version negotiation");
            client_builder
        },
    };

    client_builder
        .build()
        .map_err(|error| KalamLinkError::ConfigurationError(error.to_string()))
}

impl KalamLinkClientBuilder {
    pub(crate) fn new() -> Self {
        Self {
            base_url: None,
            timeout: Duration::from_secs(30),
            resolved_auth: ResolvedAuth::default(),
            max_retries: 3,
            http_pool_max_idle_per_host: 10,
            timeouts: KalamLinkTimeouts::default(),
            connection_options: ConnectionOptions::default(),
            event_handlers: crate::event_handlers::EventHandlers::default(),
            custom_auth_refresher: None,
        }
    }

    /// Set the base URL for the KalamDB server
    pub fn base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = Some(url.into());
        self
    }

    /// Set request timeout (for HTTP requests)
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Set JWT token authentication
    pub fn jwt_token(mut self, token: impl Into<String>) -> Self {
        self.resolved_auth = ResolvedAuth::Static(AuthProvider::jwt_token(token.into()));
        self
    }

    /// Set authentication provider directly
    pub fn auth(mut self, auth: AuthProvider) -> Self {
        self.resolved_auth = ResolvedAuth::Static(auth);
        self
    }

    /// Set a dynamic (async) authentication provider.
    pub fn auth_provider(mut self, provider: crate::auth::ArcDynAuthProvider) -> Self {
        self.resolved_auth = ResolvedAuth::Dynamic(provider);
        self
    }

    /// Set maximum number of retries for failed requests
    pub fn max_retries(mut self, retries: u32) -> Self {
        self.max_retries = retries;
        self
    }

    /// Set the maximum number of idle HTTP keep-alive connections to retain per host.
    pub fn http_pool_max_idle_per_host(mut self, max_idle_per_host: usize) -> Self {
        self.http_pool_max_idle_per_host = max_idle_per_host;
        self
    }

    /// Set a custom auth-refresh callback for TOKEN_EXPIRED recovery.
    pub fn auth_refresher(mut self, refresher: AuthRefreshCallback) -> Self {
        self.custom_auth_refresher = Some(refresher);
        self
    }

    /// Set comprehensive timeout configuration for all operations
    pub fn timeouts(mut self, timeouts: KalamLinkTimeouts) -> Self {
        self.timeout = timeouts.receive_timeout;
        self.timeouts = timeouts;
        self
    }

    /// Set connection options for HTTP and WebSocket behavior
    pub fn connection_options(mut self, options: ConnectionOptions) -> Self {
        self.connection_options = options;
        self
    }

    /// Set the HTTP protocol version to use
    pub fn http_version(mut self, version: HttpVersion) -> Self {
        self.connection_options.http_version = version;
        self
    }

    /// Set connection lifecycle event handlers.
    pub fn event_handlers(mut self, handlers: crate::event_handlers::EventHandlers) -> Self {
        self.event_handlers = handlers;
        self
    }

    /// Build the client
    pub fn build(self) -> Result<KalamLinkClient> {
        ensure_rustls_crypto_provider();

        let base_url = self
            .base_url
            .ok_or_else(|| KalamLinkError::ConfigurationError("base_url is required".into()))?;

        let static_auth = match &self.resolved_auth {
            ResolvedAuth::Static(provider) => provider.clone(),
            ResolvedAuth::Dynamic(_) => AuthProvider::none(),
        };

        let network = Network::new(PoolSettings {
            timeout: self.timeout,
            connect_timeout: self.timeouts.connection_timeout,
            max_idle: self.http_pool_max_idle_per_host,
            version: self.connection_options.http_version,
        })?;

        let mut query_executor = crate::query::QueryExecutor::new(
            base_url.clone(),
            network.clone(),
            static_auth.clone(),
            self.max_retries,
        );

        let refresher = if let Some(custom) = self.custom_auth_refresher {
            custom
        } else {
            let shared_auth = Arc::new(RwLock::new(self.resolved_auth.clone()));
            let login_url = format!("{}/v1/api/auth/login", base_url);
            let login_client = network.clone();

            let default_refresher: AuthRefreshCallback = Arc::new(move || {
                let shared = Arc::clone(&shared_auth);
                let url = login_url.clone();
                let client = login_client.http();
                Box::pin(async move {
                    let resolved = { shared.read().unwrap().clone() };
                    let auth = resolved.resolve().await?;
                    match auth {
                        AuthProvider::BasicAuth(username, password) => {
                            let body = serde_json::json!({
                                "user": username,
                                "password": password,
                            });
                            let response = client.post(&url).json(&body).send().await.map_err(
                                |error: reqwest::Error| {
                                    KalamLinkError::NetworkError(error.to_string())
                                },
                            )?;
                            if !response.status().is_success() {
                                let message = response.text().await.unwrap_or_default();
                                return Err(KalamLinkError::AuthenticationError(format!(
                                    "Login failed during token refresh: {}",
                                    message
                                )));
                            }
                            let login_response = response.json::<LoginResponse>().await.map_err(
                                |error: reqwest::Error| {
                                    KalamLinkError::NetworkError(error.to_string())
                                },
                            )?;
                            log::debug!("[LINK_HTTP] Reauthenticated via basic login");
                            Ok(AuthProvider::jwt_token(login_response.access_token))
                        },
                        other => Ok(other),
                    }
                })
            });
            default_refresher
        };
        query_executor.set_auth_refresher(refresher);

        Ok(KalamLinkClient {
            base_url,
            network,
            resolved_auth: self.resolved_auth.clone(),
            auth: static_auth,
            query_executor,
            #[cfg(feature = "healthcheck")]
            health_cache: Arc::new(Mutex::new(HealthCheckCache::default())),
            timeouts: self.timeouts,
            connection_options: self.connection_options,
            event_handlers: self.event_handlers,
            shared_resolved_auth: Arc::new(RwLock::new(self.resolved_auth)),
            connection: Arc::new(tokio::sync::Mutex::new(None)),
            connection_gate: Arc::new(tokio::sync::Mutex::new(())),
            resume_cache: Arc::new(crate::connection::SharedResumeCache::default()),
        })
    }
}

#[test]
fn tls_offers_only_the_enabled_protocols() {
    let offer = |version| shared_rustls_client_config(version).alpn_protocols;
    assert_eq!(HttpVersion::default(), HttpVersion::Auto);
    assert_eq!(offer(HttpVersion::Http1), [b"http/1.1".to_vec()]);
    if cfg!(feature = "http2") {
        assert_eq!(offer(HttpVersion::Http2), [b"h2".to_vec()]);
        assert_eq!(offer(HttpVersion::Auto), [b"h2".to_vec(), b"http/1.1".to_vec()]);
    } else {
        assert_eq!(offer(HttpVersion::Http2), offer(HttpVersion::Http1));
        assert_eq!(offer(HttpVersion::Auto), offer(HttpVersion::Http1));
    }
}
