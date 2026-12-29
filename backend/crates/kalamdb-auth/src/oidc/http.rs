use std::time::Duration;

use oauth2_reqwest::ReqwestClient;

pub(crate) type OidcHttpClient = ReqwestClient;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OidcHttpClientConfig {
    pub timeout: Duration,
}

impl Default for OidcHttpClientConfig {
    fn default() -> Self {
        Self {
            // Keep discovery bounded so a down IdP cannot stall actix workers.
            timeout: Duration::from_secs(3),
        }
    }
}

pub(crate) fn redirect_disabled_reqwest_client(
    config: OidcHttpClientConfig,
) -> Result<OidcHttpClient, reqwest::Error> {
    // Workspace reqwest uses rustls-no-provider. Library tests
    // and callers that never enter kalamdb-server/kalam main still need a
    // process CryptoProvider before Client::build().
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    reqwest::ClientBuilder::new()
        .timeout(config.timeout)
        .connect_timeout(Duration::from_secs(1))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map(ReqwestClient::from)
}

pub(crate) fn default_oidc_http_client() -> Result<OidcHttpClient, reqwest::Error> {
    redirect_disabled_reqwest_client(OidcHttpClientConfig::default())
}
