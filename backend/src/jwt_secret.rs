//! Resolve the process signing secret before auth runtime initialization.
//!
//! `auto`, an empty value, and shipped placeholder secrets are stored once at
//! `{data_path}/secrets/jwt.key`. Explicit secrets and `KALAMDB_JWT_SECRET`
//! win over that file. Cluster nodes never generate a private key.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    net::IpAddr,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

use anyhow::{anyhow, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use kalamdb_configs::ServerConfig;
use rand::{rngs::SysRng, TryRng};

#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

const SECRET_BYTES: usize = 32;
const MIN_EXPLICIT_SECRET_LEN: usize = 32;
const KEY_FILE_NAME: &str = "jwt.key";
const RETIRED_JWT_SECRETS: &[&str] = &["kalamdb-local-dev-2026-02-23-strong-jwt-secret-32plus"];

const LEGACY_JWT_SECRET_PLACEHOLDERS: &[&str] = &[
    "CHANGE_ME_IN_PRODUCTION",
    "kalamdb-dev-secret-key-change-in-production",
    "your-secret-key-at-least-32-chars-change-me-in-production",
    "kalamdb-docker-dev-secret-please-change-32chars",
    "dev-local-jwt-secret-minimum-32-chars",
];

const WEAK_EXPLICIT_JWT_SECRETS: &[&str] = &["test", "secret", "password"];

static STAGING_NONCE: AtomicU64 = AtomicU64::new(1);

/// Where the effective signing secret came from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum JwtKeySource {
    Configured,
    Persisted { path: PathBuf },
    Generated { path: PathBuf },
    Ephemeral { reason: String },
}

enum ResolveFailure {
    Persistence { path: PathBuf, reason: String },
    Fatal(anyhow::Error),
}

enum PublishOutcome {
    Created,
    LostRace,
}

/// Reject the retired shipped signing secret.
///
/// Callers that skip [`resolve_jwt_secret`] still pass through here.
pub(crate) fn validate_retired_jwt_secret(secret: &str) -> Result<()> {
    if RETIRED_JWT_SECRETS.contains(&secret) {
        return Err(anyhow!(
            "refusing to start with a retired JWT secret; configure a new random secret"
        ));
    }
    Ok(())
}

/// Replace automatic secret requests with the effective signing secret.
///
/// Call this before [`crate::startup::configure_auth_runtime`]. Environment
/// overrides are already applied by the time process startup reaches here.
pub(crate) fn resolve_jwt_secret(config: &mut ServerConfig) -> Result<JwtKeySource> {
    if !requests_automatic_secret(&config.auth.jwt_secret) {
        validate_explicit_jwt_secret(&config.auth.jwt_secret)?;
        return Ok(JwtKeySource::Configured);
    }
    if is_clustered(config) {
        return Err(cluster_requires_shared_secret());
    }
    adopt_stored_secret(config)
}

fn adopt_stored_secret(config: &mut ServerConfig) -> Result<JwtKeySource> {
    let path = jwt_key_path(config);
    match load_or_create(&path) {
        Ok(stored) => {
            config.auth.jwt_secret = stored.value;
            Ok(stored.source)
        },
        Err(ResolveFailure::Persistence { path, reason }) => {
            ephemeral_or_refuse(config, &path, &reason)
        },
        Err(ResolveFailure::Fatal(error)) => Err(error),
    }
}

fn ephemeral_or_refuse(
    config: &mut ServerConfig,
    path: &Path,
    reason: &str,
) -> Result<JwtKeySource> {
    if !is_loopback_bind(&config.server.host) {
        return Err(unwritable_secret(path, reason));
    }
    config.auth.jwt_secret = generate_jwt_secret()?;
    Ok(JwtKeySource::Ephemeral {
        reason: format!("{}: {reason}", path.display()),
    })
}

pub(crate) fn jwt_key_startup_message(source: &JwtKeySource) -> Option<String> {
    match source {
        JwtKeySource::Configured => None,
        JwtKeySource::Persisted { path } => {
            Some(format!("Using persisted JWT signing key at {}", path.display()))
        },
        JwtKeySource::Generated { path } => {
            Some(format!("Generated a JWT signing key at {}", path.display()))
        },
        JwtKeySource::Ephemeral { reason } => Some(format!(
            "⚠️  JWT signing key persistence is unavailable ({reason}). Using an ephemeral \
             signing key for this standalone development process. Existing sessions will be \
             invalid after restart."
        )),
    }
}

pub(crate) fn report_jwt_key_source(source: &JwtKeySource) {
    if let Some(message) = jwt_key_startup_message(source) {
        eprintln!("{message}");
    }
}

fn requests_automatic_secret(secret: &str) -> bool {
    let trimmed = secret.trim();
    trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("auto")
        || LEGACY_JWT_SECRET_PLACEHOLDERS.contains(&trimmed)
}

fn validate_explicit_jwt_secret(secret: &str) -> Result<()> {
    validate_retired_jwt_secret(secret)?;
    if secret.len() < MIN_EXPLICIT_SECRET_LEN || WEAK_EXPLICIT_JWT_SECRETS.contains(&secret) {
        return Err(weak_explicit_secret());
    }
    Ok(())
}

fn cluster_requires_shared_secret() -> anyhow::Error {
    anyhow!(
        "clustered nodes require one shared JWT signing secret. Set the same \
         auth.jwt_secret or KALAMDB_JWT_SECRET, at least {MIN_EXPLICIT_SECRET_LEN} \
         characters, on every node"
    )
}

fn weak_explicit_secret() -> anyhow::Error {
    anyhow!(
        "refusing to start with an explicitly configured JWT secret that is shorter than \
         {MIN_EXPLICIT_SECRET_LEN} characters or a known weak value. Set auth.jwt_secret or \
         KALAMDB_JWT_SECRET to at least {MIN_EXPLICIT_SECRET_LEN} random characters, or use \
         \"auto\" to generate and persist one"
    )
}

fn unwritable_secret(path: &Path, reason: &str) -> anyhow::Error {
    anyhow!(
        "refusing to start because the JWT signing secret could not be stored at {} ({reason}). \
         Make the data directory writable, or set auth.jwt_secret or KALAMDB_JWT_SECRET to at \
         least {MIN_EXPLICIT_SECRET_LEN} random characters",
        path.display()
    )
}

fn is_clustered(config: &ServerConfig) -> bool {
    config.cluster.as_ref().is_some_and(|cluster| !cluster.peers.is_empty())
}

fn is_loopback_bind(host: &str) -> bool {
    let host = host.trim().trim_matches(['[', ']']);
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    matches!(host.parse::<IpAddr>(), Ok(ip) if ip.is_loopback())
}

fn jwt_key_path(config: &ServerConfig) -> PathBuf {
    PathBuf::from(&config.storage.data_path).join("secrets").join(KEY_FILE_NAME)
}

struct StoredSecret {
    value: String,
    source: JwtKeySource,
}

fn load_or_create(path: &Path) -> Result<StoredSecret, ResolveFailure> {
    if let Some(stored) = reuse_existing(path)? {
        return Ok(stored);
    }
    ensure_secret_directory(path)?;
    if let Some(stored) = reuse_existing(path)? {
        return Ok(stored);
    }
    write_new_secret(path)
}

fn reuse_existing(path: &Path) -> Result<Option<StoredSecret>, ResolveFailure> {
    Ok(read_persisted(path)?.map(|value| StoredSecret {
        value,
        source: JwtKeySource::Persisted {
            path: path.to_path_buf(),
        },
    }))
}

fn write_new_secret(path: &Path) -> Result<StoredSecret, ResolveFailure> {
    let secret = generate_jwt_secret().map_err(ResolveFailure::Fatal)?;
    match publish_new_secret(path, &secret)? {
        PublishOutcome::Created => Ok(StoredSecret {
            value: secret,
            source: JwtKeySource::Generated {
                path: path.to_path_buf(),
            },
        }),
        PublishOutcome::LostRace => read_publish_winner(path),
    }
}

fn read_publish_winner(path: &Path) -> Result<StoredSecret, ResolveFailure> {
    reuse_existing(path)?.ok_or_else(|| {
        ResolveFailure::Fatal(anyhow!(
            "JWT signing secret at {} disappeared during concurrent initialization",
            path.display()
        ))
    })
}

fn read_persisted(path: &Path) -> Result<Option<String>, ResolveFailure> {
    let Some(metadata) = key_metadata(path)? else {
        return Ok(None);
    };
    reject_unsafe_key_file(path, &metadata)?;
    let text = read_key_text(path)?;
    Ok(Some(usable_persisted_secret(path, &text)?))
}

fn key_metadata(path: &Path) -> Result<Option<fs::Metadata>, ResolveFailure> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(persistence(path, error)),
    }
}

fn reject_unsafe_key_file(path: &Path, metadata: &fs::Metadata) -> Result<(), ResolveFailure> {
    if metadata.file_type().is_symlink() {
        return Err(ResolveFailure::Fatal(anyhow!(
            "refusing to read a JWT signing secret from symlink {}",
            path.display()
        )));
    }
    if metadata.is_dir() {
        return Err(ResolveFailure::Fatal(anyhow!(
            "persisted JWT signing secret path {} is a directory",
            path.display()
        )));
    }
    Ok(())
}

fn read_key_text(path: &Path) -> Result<String, ResolveFailure> {
    fs::read_to_string(path).map_err(|error| {
        if error.kind() == io::ErrorKind::NotFound {
            persistence(path, error)
        } else {
            ResolveFailure::Fatal(anyhow!(
                "failed to read persisted JWT signing secret at {}: {error}",
                path.display()
            ))
        }
    })
}

fn usable_persisted_secret(path: &Path, text: &str) -> Result<String, ResolveFailure> {
    let secret = text.trim();
    if secret.len() < MIN_EXPLICIT_SECRET_LEN || requests_automatic_secret(secret) {
        return Err(ResolveFailure::Fatal(anyhow!(
            "persisted JWT signing secret at {} is unusable. Restore the original file or set \
             auth.jwt_secret to an explicit secret of at least {MIN_EXPLICIT_SECRET_LEN} characters",
            path.display()
        )));
    }
    Ok(secret.to_string())
}

fn ensure_secret_directory(key_path: &Path) -> Result<(), ResolveFailure> {
    let Some(dir) = key_path.parent() else {
        return Ok(());
    };
    if secret_dir_missing(dir)? {
        create_secret_dir(dir)?;
    }
    restrict_owner(dir, 0o700).map_err(|error| persistence(dir, error))
}

fn secret_dir_missing(dir: &Path) -> Result<bool, ResolveFailure> {
    match fs::symlink_metadata(dir) {
        Ok(metadata) if metadata.file_type().is_symlink() => Err(ResolveFailure::Fatal(anyhow!(
            "refusing to store the JWT signing secret through symlink {}",
            dir.display()
        ))),
        Ok(metadata) if !metadata.is_dir() => Err(persistence(dir, not_a_directory())),
        Ok(_) => Ok(false),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(true),
        Err(error) => Err(persistence(dir, error)),
    }
}

fn create_secret_dir(dir: &Path) -> Result<(), ResolveFailure> {
    if let Some(parent) = dir.parent() {
        fs::create_dir_all(parent).map_err(|error| persistence(dir, error))?;
    }
    match fs::create_dir(dir) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        Err(error) => Err(persistence(dir, error)),
    }
}

fn not_a_directory() -> io::Error {
    io::Error::new(io::ErrorKind::AlreadyExists, "JWT secret directory path is not a directory")
}

fn publish_new_secret(path: &Path, secret: &str) -> Result<PublishOutcome, ResolveFailure> {
    let staging = staging_path(path);
    let published = match write_private_file(&staging, secret) {
        Ok(()) => exclusive_publish(&staging, path),
        Err(error) => {
            let _ = fs::remove_file(&staging);
            return Err(persistence(path, error));
        },
    };
    let _ = fs::remove_file(&staging);
    finish_publish(path, published)
}

fn finish_publish(
    path: &Path,
    published: io::Result<()>,
) -> Result<PublishOutcome, ResolveFailure> {
    match published {
        Ok(()) => {
            sync_parent_dir(path);
            Ok(PublishOutcome::Created)
        },
        Err(error) if is_already_exists(&error) => Ok(PublishOutcome::LostRace),
        Err(error) => Err(persistence(path, error)),
    }
}

fn staging_path(destination: &Path) -> PathBuf {
    let nonce = STAGING_NONCE.fetch_add(1, Ordering::Relaxed);
    let file_name = format!(".jwt.key.{pid}.{nonce}.tmp", pid = std::process::id(), nonce = nonce);
    destination.with_file_name(file_name)
}

fn write_private_file(path: &Path, contents: &str) -> io::Result<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(contents.as_bytes())?;
    file.sync_all()?;
    restrict_owner(path, 0o600)?;
    Ok(())
}

fn exclusive_publish(staging: &Path, destination: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        fs::hard_link(staging, destination)
    }
    #[cfg(not(unix))]
    {
        fs::rename(staging, destination)
    }
}

fn sync_parent_dir(path: &Path) {
    let Some(parent) = path.parent() else {
        return;
    };
    if let Ok(dir) = File::open(parent) {
        let _ = dir.sync_all();
    }
}

fn restrict_owner(path: &Path, mode: u32) -> io::Result<()> {
    #[cfg(unix)]
    {
        fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
    }
    #[cfg(windows)]
    {
        let _ = mode;
        windows_acl::restrict_to_current_user(path)?;
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (path, mode);
    }
    Ok(())
}

fn persistence(path: &Path, error: io::Error) -> ResolveFailure {
    ResolveFailure::Persistence {
        path: path.to_path_buf(),
        reason: error.to_string(),
    }
}

fn is_already_exists(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::AlreadyExists || matches!(error.raw_os_error(), Some(17 | 183))
}

fn generate_jwt_secret() -> Result<String> {
    let mut bytes = [0u8; SECRET_BYTES];
    SysRng.try_fill_bytes(&mut bytes).map_err(|error| {
        anyhow!("failed to read from the operating system random number generator: {error}")
    })?;
    Ok(STANDARD.encode(bytes))
}

#[cfg(windows)]
mod windows_acl {
    use std::{ffi::c_void, fs, io, os::windows::ffi::OsStrExt, path::Path};

    const TOKEN_QUERY: u32 = 0x0008;
    const TOKEN_USER: i32 = 1;
    const SDDL_REVISION_1: u32 = 1;
    const SE_FILE_OBJECT: i32 = 1;
    const DACL_SECURITY_INFORMATION: u32 = 0x4;
    const PROTECTED_DACL_SECURITY_INFORMATION: u32 = 0x8000_0000;

    #[repr(C)]
    struct SidAndAttributes {
        sid: *mut c_void,
        attributes: u32,
    }

    #[repr(C)]
    struct TokenUser {
        user: SidAndAttributes,
    }

    struct Handle(*mut c_void);

    impl Drop for Handle {
        fn drop(&mut self) {
            if !self.0.is_null() {
                unsafe {
                    CloseHandle(self.0);
                }
            }
        }
    }

    struct SecurityDescriptor(*mut c_void);

    impl Drop for SecurityDescriptor {
        fn drop(&mut self) {
            if !self.0.is_null() {
                unsafe {
                    LocalFree(self.0);
                }
            }
        }
    }

    pub(super) fn restrict_to_current_user(path: &Path) -> io::Result<()> {
        let absolute = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        let mut wide_path = wide_path(&absolute);
        unsafe {
            let sid = current_user_sid()?;
            let descriptor = security_descriptor_for_sid(&sid)?;
            apply_protected_dacl(wide_path.as_mut_ptr(), &descriptor)
        }
    }

    unsafe fn current_user_sid() -> io::Result<String> {
        let mut token = std::ptr::null_mut();
        if OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) == 0 {
            return Err(io::Error::last_os_error());
        }
        let _token = Handle(token);
        let sid = token_user_sid(token)?;
        sid_to_string(sid)
    }

    unsafe fn token_user_sid(token: *mut c_void) -> io::Result<*mut u16> {
        let mut length = 0u32;
        let _ = GetTokenInformation(token, TOKEN_USER, std::ptr::null_mut(), 0, &mut length);
        if length == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut buffer = vec![0u64; length.div_ceil(8) as usize];
        if GetTokenInformation(token, TOKEN_USER, buffer.as_mut_ptr().cast(), length, &mut length)
            == 0
        {
            return Err(io::Error::last_os_error());
        }
        let token_user = &*(buffer.as_ptr().cast::<TokenUser>());
        // Convert while `buffer` still owns the SID bytes.
        let mut copied = std::ptr::null_mut();
        if ConvertSidToStringSidW(token_user.user.sid, &mut copied) == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(copied)
    }

    unsafe fn sid_to_string(sid_string: *mut u16) -> io::Result<String> {
        let sid = wide_to_string(sid_string);
        LocalFree(sid_string.cast());
        Ok(sid)
    }

    unsafe fn security_descriptor_for_sid(sid: &str) -> io::Result<SecurityDescriptor> {
        let sddl = wide(&format!("D:P(A;;FA;;;{sid})"));
        let mut descriptor = std::ptr::null_mut();
        if ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            SDDL_REVISION_1,
            &mut descriptor,
            std::ptr::null_mut(),
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(SecurityDescriptor(descriptor))
    }

    unsafe fn apply_protected_dacl(
        path: *mut u16,
        descriptor: &SecurityDescriptor,
    ) -> io::Result<()> {
        let dacl = descriptor_dacl(descriptor.0)?;
        let status = SetNamedSecurityInfoW(
            path,
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            dacl,
            std::ptr::null_mut(),
        );
        if status != 0 {
            return Err(io::Error::from_raw_os_error(status as i32));
        }
        Ok(())
    }

    unsafe fn descriptor_dacl(descriptor: *mut c_void) -> io::Result<*mut c_void> {
        let mut dacl_present = 0i32;
        let mut dacl = std::ptr::null_mut();
        let mut dacl_defaulted = 0i32;
        let dacl_ok = GetSecurityDescriptorDacl(
            descriptor,
            &mut dacl_present,
            &mut dacl,
            &mut dacl_defaulted,
        );
        if dacl_ok == 0 || dacl_present == 0 {
            return Err(io::Error::other(
                "current-user DACL is missing from the security descriptor",
            ));
        }
        Ok(dacl)
    }

    fn wide(value: &str) -> Vec<u16> {
        value.encode_utf16().chain(Some(0)).collect()
    }

    fn wide_path(path: &Path) -> Vec<u16> {
        path.as_os_str().encode_wide().chain(Some(0)).collect()
    }

    unsafe fn wide_to_string(value: *const u16) -> String {
        let mut length = 0usize;
        while !value.is_null() && *value.add(length) != 0 {
            length += 1;
        }
        String::from_utf16_lossy(std::slice::from_raw_parts(value, length))
    }

    #[link(name = "advapi32")]
    extern "system" {
        fn OpenProcessToken(process: *mut c_void, access: u32, token: *mut *mut c_void) -> i32;
        fn GetTokenInformation(
            token: *mut c_void,
            class: i32,
            info: *mut c_void,
            length: u32,
            returned: *mut u32,
        ) -> i32;
        fn ConvertSidToStringSidW(sid: *mut c_void, string: *mut *mut u16) -> i32;
        fn ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl: *const u16,
            revision: u32,
            security_descriptor: *mut *mut c_void,
            size: *mut u32,
        ) -> i32;
        fn GetSecurityDescriptorDacl(
            security_descriptor: *mut c_void,
            present: *mut i32,
            dacl: *mut *mut c_void,
            defaulted: *mut i32,
        ) -> i32;
        fn SetNamedSecurityInfoW(
            name: *mut u16,
            object_type: i32,
            security_info: u32,
            owner: *mut c_void,
            group: *mut c_void,
            dacl: *mut c_void,
            sacl: *mut c_void,
        ) -> u32;
    }

    #[link(name = "kernel32")]
    extern "system" {
        fn GetCurrentProcess() -> *mut c_void;
        fn CloseHandle(handle: *mut c_void) -> i32;
        fn LocalFree(memory: *mut c_void) -> *mut c_void;
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, path::PathBuf, thread};

    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    use base64::engine::general_purpose::STANDARD;
    use kalamdb_auth::{
        create_and_sign_token, providers::jwt_auth::validate_jwt_token, KALAMDB_ISSUER,
    };
    use kalamdb_commons::{Role, UserId};
    use kalamdb_configs::{ClusterConfig, PeerConfig, ServerConfig};

    use super::*;

    fn test_config(data_path: &Path, host: &str, secret: &str) -> ServerConfig {
        let mut config = ServerConfig::default();
        config.server.host = host.to_string();
        config.storage.data_path = data_path.to_string_lossy().into_owned();
        config.auth.jwt_secret = secret.to_string();
        config
    }

    fn clustered(config: &mut ServerConfig) {
        config.cluster = Some(ClusterConfig {
            cluster_id: "test-cluster".to_string(),
            node_id: 1,
            rpc_addr: "127.0.0.1:2910".to_string(),
            api_addr: "http://127.0.0.1:2900".to_string(),
            peers: vec![PeerConfig {
                node_id: 2,
                rpc_addr: "127.0.0.1:2911".to_string(),
                api_addr: "http://127.0.0.1:2901".to_string(),
                rpc_server_name: None,
            }],
            user_shards: 8,
            shared_shards: 4,
            heartbeat_interval_ms: 250,
            election_timeout_ms: (500, 1000),
            snapshot_policy: "LogsSinceLast(50000)".to_string(),
            max_snapshots_to_keep: 3,
            replication_timeout_ms: 5000,
            reconnect_interval_ms: 3000,
            peer_wait_max_retries: None,
            peer_wait_initial_delay_ms: None,
            peer_wait_max_delay_ms: None,
        });
    }

    fn assert_generated_secret(secret: &str) {
        let bytes = STANDARD.decode(secret).expect("generated secret should be standard base64");
        assert!(bytes.len() >= SECRET_BYTES);
    }

    #[test]
    fn first_start_persists_secret_and_restart_reuses_it() {
        let temp = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(temp.path(), "127.0.0.1", "auto");

        let created = resolve_jwt_secret(&mut config).expect("first start");
        let secret = config.auth.jwt_secret.clone();
        assert_generated_secret(&secret);
        assert!(matches!(created, JwtKeySource::Generated { .. }));
        let path = temp.path().join("secrets").join("jwt.key");
        assert_eq!(fs::read_to_string(&path).expect("key file").trim(), secret);

        let mut restarted = test_config(temp.path(), "127.0.0.1", "auto");
        let loaded = resolve_jwt_secret(&mut restarted).expect("restart");
        assert_eq!(restarted.auth.jwt_secret, secret);
        assert!(matches!(loaded, JwtKeySource::Persisted { .. }));

        let message = jwt_key_startup_message(&created).expect("startup message");
        assert!(!message.contains(&secret));
        assert!(message.contains("Generated a JWT signing key"));
    }

    #[test]
    fn missing_empty_and_legacy_placeholders_generate_one_secret() {
        let placeholders = [
            "auto",
            "AUTO",
            "",
            "   ",
            "CHANGE_ME_IN_PRODUCTION",
            "your-secret-key-at-least-32-chars-change-me-in-production",
            "kalamdb-dev-secret-key-change-in-production",
            "kalamdb-docker-dev-secret-please-change-32chars",
            "dev-local-jwt-secret-minimum-32-chars",
        ];
        for placeholder in placeholders {
            let temp = tempfile::tempdir().expect("tempdir");
            let mut config = test_config(temp.path(), "0.0.0.0", placeholder);
            resolve_jwt_secret(&mut config).expect(placeholder);
            assert_generated_secret(&config.auth.jwt_secret);
            assert_ne!(config.auth.jwt_secret, placeholder.trim());
        }
    }

    #[test]
    fn default_config_generates_without_an_explicit_secret() {
        let temp = tempfile::tempdir().expect("tempdir");
        let mut config = ServerConfig::default();
        config.storage.data_path = temp.path().to_string_lossy().into_owned();
        assert_eq!(config.auth.jwt_secret, "auto");
        assert_eq!(config.server.host, "127.0.0.1");

        resolve_jwt_secret(&mut config).expect("default config");
        assert_generated_secret(&config.auth.jwt_secret);
    }

    #[test]
    fn explicit_secret_wins_over_environment_shaped_value_and_persisted_file() {
        let temp = tempfile::tempdir().expect("tempdir");
        let mut generated = test_config(temp.path(), "0.0.0.0", "auto");
        resolve_jwt_secret(&mut generated).expect("persist");
        let persisted = fs::read_to_string(temp.path().join("secrets/jwt.key")).expect("read");

        let explicit = "operator-generated-unique-jwt-secret-32plus";
        let mut config = test_config(temp.path(), "0.0.0.0", explicit);
        let source = resolve_jwt_secret(&mut config).expect("explicit");
        assert_eq!(source, JwtKeySource::Configured);
        assert_eq!(config.auth.jwt_secret, explicit);
        assert_eq!(
            fs::read_to_string(temp.path().join("secrets/jwt.key")).expect("unchanged"),
            persisted
        );
        assert!(jwt_key_startup_message(&source).is_none());
    }

    #[test]
    fn explicit_weak_secrets_are_rejected_on_localhost_and_non_local_binds() {
        for host in ["127.0.0.1", "localhost", "::1", "0.0.0.0"] {
            for secret in ["secret", "password", "test", "short-but-custom"] {
                let temp = tempfile::tempdir().expect("tempdir");
                let mut config = test_config(temp.path(), host, secret);
                let error = resolve_jwt_secret(&mut config).expect_err(secret);
                let message = error.to_string();
                assert!(message.contains("explicitly configured JWT secret"), "{message}");
                if secret != "secret" {
                    assert!(!message.contains(secret), "{message}");
                }
                assert!(!temp.path().join("secrets/jwt.key").exists());
            }
        }
    }

    #[test]
    fn retired_explicit_secret_is_rejected() {
        let temp = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(
            temp.path(),
            "127.0.0.1",
            "kalamdb-local-dev-2026-02-23-strong-jwt-secret-32plus",
        );
        let error = resolve_jwt_secret(&mut config).expect_err("retired");
        assert!(error.to_string().contains("retired JWT secret"));
        assert!(!error.to_string().contains("kalamdb-local-dev-2026"));
    }

    #[test]
    fn cluster_refuses_to_generate_a_node_local_secret() {
        let temp = tempfile::tempdir().expect("tempdir");
        for secret in ["auto", "", "CHANGE_ME_IN_PRODUCTION"] {
            let mut config = test_config(temp.path(), "0.0.0.0", secret);
            clustered(&mut config);
            let error = resolve_jwt_secret(&mut config).expect_err("cluster");
            assert!(error.to_string().contains("shared JWT signing secret"), "{error}");
            assert!(!temp.path().join("secrets/jwt.key").exists());
        }
    }

    #[test]
    fn cluster_accepts_one_explicit_shared_secret() {
        let temp = tempfile::tempdir().expect("tempdir");
        let mut config =
            test_config(temp.path(), "0.0.0.0", "cluster-shared-jwt-secret-at-least-32-characters");
        clustered(&mut config);
        let source = resolve_jwt_secret(&mut config).expect("shared secret");
        assert_eq!(source, JwtKeySource::Configured);
        assert!(!temp.path().join("secrets/jwt.key").exists());
    }

    #[test]
    fn single_node_cluster_section_can_generate_a_secret() {
        let temp = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(temp.path(), "127.0.0.1", "auto");
        clustered(&mut config);
        config.cluster.as_mut().expect("cluster").peers.clear();
        resolve_jwt_secret(&mut config).expect("single node");
        assert!(temp.path().join("secrets/jwt.key").is_file());
    }

    #[test]
    fn concurrent_initialization_agrees_on_one_secret() {
        let temp = tempfile::tempdir().expect("tempdir");
        let data_path = temp.path().to_path_buf();
        let secrets = thread::scope(|scope| {
            let handles = (0..8).map(|_| {
                let data_path = data_path.clone();
                scope.spawn(move || {
                    let mut config = test_config(&data_path, "127.0.0.1", "auto");
                    resolve_jwt_secret(&mut config).expect("concurrent start");
                    config.auth.jwt_secret
                })
            });
            handles.map(|handle| handle.join().expect("thread")).collect::<Vec<_>>()
        });
        assert!(secrets.iter().all(|secret| secret == &secrets[0]));
        assert_generated_secret(&secrets[0]);
    }

    #[test]
    fn unavailable_storage_is_ephemeral_only_for_loopback_development() {
        let temp = tempfile::tempdir().expect("tempdir");
        let blocked = temp.path().join("not-a-directory");
        fs::write(&blocked, b"x").expect("blocker");

        let mut local = test_config(&blocked, "127.0.0.1", "auto");
        let source = resolve_jwt_secret(&mut local).expect("ephemeral");
        assert!(matches!(source, JwtKeySource::Ephemeral { .. }));
        assert_generated_secret(&local.auth.jwt_secret);
        let message = jwt_key_startup_message(&source).expect("warning");
        assert!(message.contains("invalid after restart"));
        assert!(!message.contains(&local.auth.jwt_secret));

        let mut exposed = test_config(&blocked, "0.0.0.0", "auto");
        let error = resolve_jwt_secret(&mut exposed).expect_err("docker-style bind");
        assert!(error.to_string().contains("could not be stored"));
        assert_eq!(exposed.auth.jwt_secret, "auto");
    }

    #[cfg(unix)]
    #[test]
    fn read_only_directory_uses_ephemeral_secret_on_localhost() {
        let temp = tempfile::tempdir().expect("tempdir");
        let data = temp.path().join("data");
        fs::create_dir(&data).expect("data dir");
        let mut permissions = fs::metadata(&data).expect("metadata").permissions();
        permissions.set_mode(0o555);
        fs::set_permissions(&data, permissions).expect("chmod");

        struct Restore(PathBuf);
        impl Drop for Restore {
            fn drop(&mut self) {
                let mut permissions = fs::metadata(&self.0).expect("metadata").permissions();
                permissions.set_mode(0o755);
                let _ = fs::set_permissions(&self.0, permissions);
            }
        }
        let _restore = Restore(data.clone());

        if fs::write(data.join("probe"), b"x").is_ok() {
            let _ = fs::remove_file(data.join("probe"));
            return;
        }

        let mut config = test_config(&data, "localhost", "auto");
        let source = resolve_jwt_secret(&mut config).expect("read-only localhost");
        assert!(matches!(source, JwtKeySource::Ephemeral { .. }));
        assert!(!data.join("secrets/jwt.key").exists());
    }

    #[cfg(unix)]
    #[test]
    fn persisted_secret_file_is_owner_only() {
        let temp = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(temp.path(), "0.0.0.0", "auto");
        resolve_jwt_secret(&mut config).expect("create");

        let directory_mode =
            fs::metadata(temp.path().join("secrets")).expect("dir").permissions().mode() & 0o777;
        let file_mode = fs::metadata(temp.path().join("secrets/jwt.key"))
            .expect("file")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(directory_mode, 0o700);
        assert_eq!(file_mode, 0o600);
    }

    #[cfg(windows)]
    #[test]
    fn windows_secret_file_remains_readable_by_owner() {
        let temp = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(temp.path(), "127.0.0.1", "auto");
        resolve_jwt_secret(&mut config).expect("create");
        let persisted =
            fs::read_to_string(temp.path().join("secrets/jwt.key")).expect("owner read");
        assert_eq!(persisted.trim(), config.auth.jwt_secret);
    }

    #[test]
    fn token_signed_before_restart_validates_with_the_persisted_secret() {
        let temp = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(temp.path(), "127.0.0.1", "auto");
        resolve_jwt_secret(&mut config).expect("first");
        let (token, _) = create_and_sign_token(
            &UserId::new("user_restart"),
            &Role::User,
            Some("user@example.com"),
            Some(1),
            &config.auth.jwt_secret,
        )
        .expect("sign");

        let mut restarted = test_config(temp.path(), "127.0.0.1", "CHANGE_ME_IN_PRODUCTION");
        resolve_jwt_secret(&mut restarted).expect("restart");
        validate_jwt_token(&token, &restarted.auth.jwt_secret, &[KALAMDB_ISSUER.to_string()])
            .expect("token remains valid");
    }

    #[test]
    fn startup_diagnostics_do_not_include_the_signing_secret() {
        let temp = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(temp.path(), "127.0.0.1", "auto");
        let source = resolve_jwt_secret(&mut config).expect("resolve");
        let rendered =
            format!("{config:?}{}", jwt_key_startup_message(&source).unwrap_or_default());
        assert!(!rendered.contains(&config.auth.jwt_secret));
        assert!(rendered.contains("<redacted>"));
        config.auth.root_password = Some("should-not-appear-in-debug".into());
        config.auth.pg_auth_token = Some("should-not-appear-in-debug-token".into());
        config.auth.oidc.client_secret = Some("should-not-appear-in-debug-oidc".into());
        let auth_debug = format!("{:?}", config.auth);
        assert!(!auth_debug.contains("should-not-appear-in-debug"));
        assert!(auth_debug.contains("<redacted>"));
    }
}
