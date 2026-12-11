use std::{env, fs, time::Duration};

use kalam_cli::{
    release_download::{
        create_temp_dir, detect_platform, download_bytes, download_text, extract_archive,
        verify_checksum,
    },
    release_target::{ReleaseTarget, CLI_ARTIFACT_PREFIX},
    release_version::ReleaseVersion,
    self_update::replace_installed_binary,
    terminal_ui,
    update_check::{self, UpdateChannel, UpdateDecision},
    workflow::dev::server::{install_managed_server_version, managed_server_install_dir},
    CLIError, Result, CLI_BUILD_DATE, CLI_VERSION,
};

use crate::args::{Cli, UpdateArgs};

const RELEASE_BASE_URL_ENV: &str = "KALAM_CLI_RELEASE_BASE_URL";

pub async fn handle_update(cli: &Cli, args: &UpdateArgs) -> Result<bool> {
    if !cli.agent && !cli.json && !cli.csv {
        terminal_ui::print_command_header("update", !cli.no_color);
    }
    let client = kalam_cli::http::client_builder()
        .timeout(Duration::from_secs(cli.timeout.max(30)))
        .user_agent(format!("kalam-cli/{}", CLI_VERSION))
        .build()
        .map_err(|error| {
            CLIError::ConfigurationError(format!("Failed to create HTTP client: {}", error))
        })?;

    let version = resolve_version(&client, args).await?;
    if should_skip_downgrade(version.as_str(), args) {
        if args.dry_run {
            println!("Current version: {}", CLI_VERSION);
            println!("Target version: {}", version);
        }
        println!(
            "kalam is already at {}, which is newer than {}; skipping downgrade",
            CLI_VERSION, version
        );
        return Ok(true);
    }

    let platform = detect_platform()?;
    let target = ReleaseTarget::new(CLI_ARTIFACT_PREFIX, version, &platform)?;
    let archive_name = target.archive_name();
    let archive_url = target.archive_url(RELEASE_BASE_URL_ENV)?;
    let checksums_url = target.checksums_url(RELEASE_BASE_URL_ENV)?;
    let current_exe = env::current_exe().map_err(|error| {
        CLIError::ConfigurationError(format!("Failed to locate current executable: {}", error))
    })?;

    if args.dry_run {
        println!("Current version: {}", CLI_VERSION);
        println!("Current build date: {}", CLI_BUILD_DATE);
        println!("Target version: {}", target.version());
        println!("Platform: {}", target.platform());
        println!("Archive: {}", archive_name);
        println!("Download URL: {}", archive_url);
        println!("Install path: {}", current_exe.display());
        if should_install_managed_server(&target, args) {
            println!("Managed server install path: {}", managed_server_install_dir().display());
        }
        return Ok(true);
    }

    let (archive_bytes, checksums, remote_build_date) =
        if target.version().as_str() == CLI_VERSION && !args.force {
            match resolve_same_version_update(
                &client,
                target.version().as_str(),
                &archive_url,
                &checksums_url,
                &archive_name,
                !cli.no_spinner,
            )
            .await?
            {
                SameVersionUpdate::UpToDate => {
                    println!(
                        "kalam is already at version {} (built {})",
                        target.version(),
                        CLI_BUILD_DATE
                    );
                    return Ok(true);
                },
                SameVersionUpdate::NeedsInstall {
                    archive_bytes,
                    checksums,
                    remote_build_date,
                } => (archive_bytes, checksums, remote_build_date),
            }
        } else {
            let archive_bytes =
                download_bytes(&client, &archive_url, &archive_name, !cli.no_spinner).await?;
            let checksums = download_text(&client, &checksums_url, "checksum file").await?;
            verify_checksum(&archive_name, &archive_bytes, &checksums)?;
            (archive_bytes, checksums, None)
        };

    verify_checksum(&archive_name, &archive_bytes, &checksums)?;
    eprintln!("Checksum verified");

    if target.version().as_str() == CLI_VERSION {
        if let Some(remote_build_date) = remote_build_date.as_deref() {
            println!(
                "Updating kalam {} from build {} to build {}",
                target.version(),
                CLI_BUILD_DATE,
                remote_build_date
            );
        } else {
            println!("Updating kalam {} to a newer build", target.version());
        }
    } else {
        println!("Updating kalam from {} to {}", CLI_VERSION, target.version());
    }

    if should_install_managed_server(&target, args) {
        install_managed_server_after_cli_update(&target, !cli.no_spinner).await?;
    }

    eprintln!("Extracting binary");
    let temp_dir = create_temp_dir("kalam-update")?;
    let binary_path = {
        extract_archive(&archive_bytes, target.archive_kind(), &temp_dir)?;
        target.find_binary(&temp_dir).ok_or_else(|| {
            CLIError::ConfigurationError(format!(
                "Could not find '{}' binary in archive",
                target.binary_name()
            ))
        })?
    };

    replace_installed_binary(&current_exe, &binary_path)?;
    let _ = fs::remove_dir_all(&temp_dir);

    if let Some(remote_build_date) = remote_build_date {
        println!(
            "Installed kalam {} (built {}) to {}",
            target.version(),
            remote_build_date,
            current_exe.display()
        );
    } else {
        println!("Installed kalam {} to {}", target.version(), current_exe.display());
    }

    Ok(true)
}

fn should_install_managed_server(target: &ReleaseTarget, args: &UpdateArgs) -> bool {
    if skip_managed_server_update() {
        return false;
    }
    args.force || target.version().as_str() != CLI_VERSION
}

fn skip_managed_server_update() -> bool {
    matches!(env::var("KALAM_SKIP_MANAGED_SERVER_UPDATE").as_deref(), Ok("1"))
        || (env::var(RELEASE_BASE_URL_ENV).is_ok()
            && env::var("KALAMDB_SERVER_RELEASE_BASE_URL").is_err())
}

async fn install_managed_server_after_cli_update(
    target: &ReleaseTarget,
    show_progress: bool,
) -> Result<()> {
    eprintln!("Downloading kalamdb-server {}", target.version());
    let path = install_managed_server_version(target.version().as_str(), show_progress).await?;
    println!("Installed kalamdb-server {} to {}", target.version(), path.display());
    Ok(())
}

enum SameVersionUpdate {
    UpToDate,
    NeedsInstall {
        archive_bytes: Vec<u8>,
        checksums: String,
        remote_build_date: Option<String>,
    },
}

async fn resolve_same_version_update(
    client: &reqwest::Client,
    version: &str,
    archive_url: &str,
    checksums_url: &str,
    archive_name: &str,
    show_progress: bool,
) -> Result<SameVersionUpdate> {
    let remote_build_date =
        update_check::fetch_release_cli_build_date(client, version, RELEASE_BASE_URL_ENV).await?;

    if let Some(remote_build_date) = remote_build_date.as_deref() {
        if !update_check::build_timestamp_is_newer(remote_build_date, CLI_BUILD_DATE) {
            return Ok(SameVersionUpdate::UpToDate);
        }
    } else {
        return Ok(SameVersionUpdate::UpToDate);
    }

    let checksums = download_text(client, checksums_url, "checksum file").await?;
    let archive_bytes = download_bytes(client, archive_url, archive_name, show_progress).await?;
    verify_checksum(archive_name, &archive_bytes, &checksums)?;

    Ok(SameVersionUpdate::NeedsInstall {
        archive_bytes,
        checksums,
        remote_build_date,
    })
}

async fn resolve_version(client: &reqwest::Client, args: &UpdateArgs) -> Result<ReleaseVersion> {
    if let Some(version) = &args.version {
        return ReleaseVersion::parse(version);
    }

    let version = update_check::resolve_release_version(client, update_channel(args)).await?;
    ReleaseVersion::parse(&version)
}

fn update_channel(args: &UpdateArgs) -> UpdateChannel {
    if args.pre_release {
        UpdateChannel::PreRelease
    } else if args.stable {
        UpdateChannel::Stable
    } else {
        UpdateChannel::Latest
    }
}

fn should_skip_downgrade(candidate: &str, args: &UpdateArgs) -> bool {
    update_check::decide_resolved_update(
        candidate,
        CLI_VERSION,
        update_channel(args),
        args.version.is_some(),
    ) == UpdateDecision::SkipWouldDowngrade
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_built_line_from_version_output() {
        let output = "kalam 0.5.2-rc.2\nCommit: abc (main)\nBuilt: 2026-06-12 10:00:00 UTC\n";
        assert_eq!(
            update_check::parse_built_line(output),
            Some("2026-06-12 10:00:00 UTC".to_string())
        );
    }

    fn update_args(pre_release: bool, stable: bool, version: Option<&str>) -> UpdateArgs {
        UpdateArgs {
            version: version.map(str::to_string),
            pre_release,
            stable,
            dry_run: false,
            force: false,
        }
    }

    #[test]
    fn skips_older_pre_release_when_current_is_newer() {
        assert!(should_skip_downgrade("0.0.1", &update_args(true, false, None)));
        assert!(should_skip_downgrade("0.0.1", &update_args(false, false, None)));
    }

    #[test]
    fn allows_stable_switch_from_installed_pre_release() {
        let args = update_args(false, true, None);
        if update_check::version_is_prerelease(CLI_VERSION) {
            assert!(!should_skip_downgrade("0.0.1", &args));
        } else {
            assert!(should_skip_downgrade("0.0.1", &args));
        }
    }

    #[test]
    fn explicit_version_is_never_treated_as_an_implicit_downgrade() {
        assert!(!should_skip_downgrade("0.0.1", &update_args(false, false, Some("0.0.1"))));
    }
}
