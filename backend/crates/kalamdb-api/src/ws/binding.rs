//! Optional deployment-owned binding proof. The private authority receives
//! only a verified effective owner. No bearer leaves the authentication path.
#![expect(clippy::result_large_err)] // actix HttpResponse as Err

use std::{env, sync::LazyLock, time::Duration};

use actix_web::{http::header::HeaderValue, HttpRequest, HttpResponse};
use kalamdb_auth::providers::jwt_config::get_jwt_config;
use kalamdb_commons::{AuthType, Role};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    time::timeout,
};

use super::context::{PendingAuthError, PendingUpgradeAuth};

static AUTHORITY: LazyLock<Option<std::ffi::OsString>> =
    LazyLock::new(|| env::var_os("KALAMDB_WS_BINDING_SOCKET"));

pub(super) async fn resolve(
    req: &HttpRequest,
    pending: Option<PendingUpgradeAuth>,
) -> Result<(Option<PendingUpgradeAuth>, Option<HeaderValue>), HttpResponse> {
    let Some(path) = AUTHORITY.as_ref() else {
        return Ok((pending, None));
    };
    if req.headers().get("x-kalam-binding").map(HeaderValue::as_bytes) != Some(b"1".as_slice()) {
        return Ok((pending, None));
    }
    let Some(pending) = pending else {
        return Err(HttpResponse::Unauthorized().finish());
    };
    let verified = match pending.auth_task.await {
        Ok(Ok(result)) => result,
        Ok(Err(PendingAuthError::RateLimited)) => {
            return Err(HttpResponse::TooManyRequests().finish())
        },
        _ => return Err(HttpResponse::Unauthorized().finish()),
    };
    let user = &verified.user;
    let Some((epoch, observed, expiry)) = &user.bearer_lease else {
        return Err(HttpResponse::Forbidden().finish());
    };
    if !get_jwt_config().oidc_mapped_user_ids
        || user.auth_type != AuthType::Oidc
        || user.role != Role::User
    {
        return Err(HttpResponse::Forbidden().finish());
    }
    let read = async {
        let mut stream = UnixStream::connect(path).await?;
        stream.write_all(user.user_id.as_str().as_bytes()).await?;
        stream.shutdown().await?;
        let mut reply = Vec::new();
        stream.take(129).read_to_end(&mut reply).await?;
        Ok::<_, std::io::Error>(reply)
    };
    let Ok(Ok(bytes)) = timeout(Duration::from_millis(500), read).await else {
        return Err(HttpResponse::ServiceUnavailable().finish());
    };
    if bytes.is_empty()
        || bytes.len() > 128
        || !bytes.iter().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        || epoch.load(std::sync::atomic::Ordering::Acquire) != *observed
        || std::time::UNIX_EPOCH
            .elapsed()
            .map_or(true, |now| now.as_secs() >= *expiry as u64)
    {
        return Err(HttpResponse::Forbidden().finish());
    }
    let proof = HeaderValue::from_bytes(&bytes).map_err(|_| HttpResponse::Forbidden().finish())?;
    // The ordinary upgrade path still installs the revocation lease and owns
    // the AuthSuccess frame. Do not perform a second credential lookup.
    Ok((
        Some(PendingUpgradeAuth {
            protocol: pending.protocol,
            auth_task: tokio::spawn(async move { Ok(verified) }),
        }),
        Some(proof),
    ))
}
