use std::{future::Future, pin::Pin, sync::Mutex};

use flutter_rust_bridge::DartFnFuture;
use kalam_client::{AuthProvider, DynamicAuthProvider, KalamLinkError, Result};

use crate::models::DartAuthProvider;

type SocketVerifier =
    Box<dyn Fn(String, String, Option<String>) -> DartFnFuture<bool> + Send + Sync>;

type RejectionHandler = Box<dyn Fn(u16, bool) -> DartFnFuture<bool> + Send + Sync>;

pub(crate) struct WebSocketAuth {
    verify: std::sync::OnceLock<(SocketVerifier, RejectionHandler)>,
    pending: Mutex<Option<AuthProvider>>,
    provider: Box<dyn Fn() -> DartFnFuture<Option<DartAuthProvider>> + Send + Sync>,
}

impl WebSocketAuth {
    pub(crate) fn new(
        initial: AuthProvider,
        provider: impl Fn() -> DartFnFuture<Option<DartAuthProvider>> + Send + Sync + 'static,
    ) -> Self {
        Self {
            verify: std::sync::OnceLock::new(),
            pending: Mutex::new(Some(initial)),
            provider: Box::new(provider),
        }
    }

    pub(crate) fn install_verifier(
        &self,
        verify: SocketVerifier,
        reject: RejectionHandler,
    ) -> bool {
        self.verify.set((verify, reject)).is_ok()
    }

    pub(crate) fn update(&self, auth: AuthProvider) {
        *self.pending.lock().unwrap() = Some(auth);
    }
}

impl DynamicAuthProvider for WebSocketAuth {
    fn request_binding(&self) -> bool {
        self.verify.get().is_some()
    }

    fn socket_rejected(
        &self,
        status: u16,
        retry_allowed: bool,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(async move {
            match self.verify.get() {
                Some((_, reject)) => reject(status, retry_allowed).await,
                None => false,
            }
        })
    }

    fn verify_socket(
        &self,
        user: String,
        role: String,
        generation: Option<String>,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(async move {
            match self.verify.get() {
                Some((verify, _)) => verify(user, role, generation).await,
                None => true,
            }
        })
    }

    fn get_auth(&self) -> Pin<Box<dyn Future<Output = Result<AuthProvider>> + Send + '_>> {
        let pending = self.pending.lock().unwrap().take();
        Box::pin(async move {
            if let Some(auth) = pending {
                return Ok(auth);
            }
            (self.provider)().await.map(DartAuthProvider::into_native).ok_or_else(|| {
                KalamLinkError::AuthenticationError("Dart credential provider failed".into())
            })
        })
    }
}
