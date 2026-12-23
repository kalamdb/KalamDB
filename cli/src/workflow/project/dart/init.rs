//! Dart/Flutter-specific `kalam init` helpers: templates and Flutter bootstrap.

use std::{env, fs, path::Path, process::Command};

use crate::{
    error::{CLIError, Result},
    output::WorkflowOutput,
    terminal_ui::{self, SelectOption},
    workflow::{
        project::{
            dart::templates::{self, DEFAULT_TEMPLATE},
            repository_examples::discover_dart_sdk_root,
            scaffold,
            templates::EmbeddedTemplate,
            ts::{apply_scaffold, SKIP_PACKAGE_INSTALL_ENV},
        },
        prompts::prompt_select,
    },
};

pub const SCHEMA_TARGET_OUTPUT: &str = "lib/generated/kalam.dart";
pub const DEFAULT_DEV_COMMAND: &str = "flutter run";

pub fn is_enabled(languages: &[String]) -> bool {
    languages.iter().any(|language| language == "dart")
}

pub fn resolve_starter(
    languages: &[String],
    template_id: Option<&str>,
    non_interactive: bool,
    color: bool,
) -> Result<Option<&'static EmbeddedTemplate>> {
    if !is_enabled(languages) {
        return Ok(None);
    }

    if let Some(template_id) = template_id.map(str::trim).filter(|value| !value.is_empty()) {
        return templates::resolve(Some(template_id)).map(Some);
    }

    if non_interactive {
        return templates::resolve(Some(DEFAULT_TEMPLATE)).map(Some);
    }

    let available = templates::available();
    if available.is_empty() {
        return Err(CLIError::ConfigurationError(
            "no built-in Dart/Flutter templates are available in this CLI build".into(),
        ));
    }

    let options: Vec<SelectOption<'static>> = available
        .iter()
        .map(|template| SelectOption::described(template.id, template.description))
        .collect();
    let default_index = available
        .iter()
        .position(|template| template.id == DEFAULT_TEMPLATE)
        .unwrap_or(0);
    let selected = prompt_select("Dart/Flutter project template", &options, default_index, color)?;
    let template = available[selected];
    eprintln!(
        "{} {}",
        terminal_ui::prompt_label("Dart template:", color),
        terminal_ui::style_value(template.id, color)
    );
    Ok(Some(template))
}

pub async fn apply_dart_scaffold(
    root: &Path,
    template: &EmbeddedTemplate,
    project_name: &str,
    server_url: &str,
    namespace: &str,
    output: &WorkflowOutput,
) -> Result<()> {
    let existing_app = root.join("pubspec.yaml").exists();
    apply_scaffold(root, template, project_name, server_url, namespace, output).await?;
    if existing_app {
        output.detail("kept pubspec.yaml; run flutter pub add kalam_sync if needed");
        return Ok(());
    }
    // Keep machine-local paths out of the app manifest. Pub ignores overrides
    // in transitive dependencies, so the starter must select both SDKs here.
    if let Some(sdk) = discover_dart_sdk_root() {
        let overrides = root.join("pubspec_overrides.yaml");
        if sdk.join("link/pubspec.yaml").is_file() && !overrides.exists() {
            let sync = serde_json::Value::String(sdk.join("sync").display().to_string());
            let link = serde_json::Value::String(sdk.join("link").display().to_string());
            let contents = format!(
                "dependency_overrides:\n  kalam_sync:\n    path: {sync}\n  kalam_link:\n    path: {link}\n"
            );
            scaffold::io_with_guidance(
                "write Flutter workspace dependency overrides",
                &overrides,
                fs::write(&overrides, contents),
            )?;
            output.detail("paired local kalam_sync and kalam_link in pubspec_overrides.yaml");
        }
    }
    Ok(())
}

pub fn maybe_bootstrap_flutter_project(
    root: &Path,
    package_name: &str,
    output: &WorkflowOutput,
) -> Result<()> {
    if env::var_os(SKIP_PACKAGE_INSTALL_ENV).is_some() {
        output.detail("skipped flutter create step");
        return Ok(());
    }

    if Command::new("flutter").arg("--version").output().is_err() {
        output.detail("skipped flutter create; flutter was not found on PATH");
        return Ok(());
    }

    // Never add a new platform to an existing Flutter application.
    if ![
        "android",
        "ios",
        "web",
        "macos",
        "windows",
        "linux",
        ".metadata",
    ]
    .iter()
    .any(|entry| root.join(entry).exists())
    {
        let create = {
            let _spinner = output.status_spinner("creating Flutter platform files");
            Command::new("flutter")
                .current_dir(root)
                .args([
                    "create",
                    ".",
                    "--project-name",
                    package_name,
                    "--platforms",
                    "android,ios",
                ])
                .output()
                .map_err(|error| {
                    CLIError::ConfigurationError(format!("failed to run flutter create: {error}"))
                })?
        };
        if !create.status.success() {
            output.warn("Flutter setup failed. Run flutter create . --platforms android,ios");
            return Ok(());
        }
    }
    let pub_get = {
        let _spinner = output.status_spinner("installing Flutter packages");
        Command::new("flutter").current_dir(root).args(["pub", "get"]).output()
    };
    match pub_get {
        Ok(output_status) if output_status.status.success() => {
            output.status("installed Flutter packages");
        },
        _ => {
            output.warn("flutter pub get failed; run `flutter pub get` in the project directory");
        },
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dart_starter_defaults_to_simple_live() {
        let template = resolve_starter(&["dart".into()], None, true, false)
            .expect("starter should resolve")
            .expect("starter should be selected");
        assert_eq!(template.id, "simple-live");
        assert_eq!(template.language, "dart");
    }

    #[test]
    fn dart_starter_is_skipped_without_dart_language() {
        let starter =
            resolve_starter(&["typescript".into()], Some("simple-live"), true, false).unwrap();
        assert!(starter.is_none());
    }

    #[test]
    fn dart_simple_live_template_renders_flutter_starter() {
        use crate::workflow::project::templates::{find_template, render_template_pairs};

        let template = find_template("dart", "simple-live").expect("dart simple-live template");
        let schema = template
            .files
            .iter()
            .find(|file| file.project_path == "schema.sql")
            .expect("schema.sql template");
        let rendered_schema =
            render_template_pairs(schema.content, &[("project_name", "demo-app")]).unwrap();
        assert!(rendered_schema.contains("demo-app"));
        assert!(rendered_schema.contains("CREATE TABLE users"));

        let pubspec = template
            .files
            .iter()
            .find(|file| file.project_path == "pubspec.yaml")
            .expect("pubspec.yaml template");
        let rendered_pubspec = render_template_pairs(
            pubspec.content,
            &[(
                "kalam_sync_version",
                crate::versions_manifest::scaffold_dart_package_version("kalam_sync"),
            )],
        )
        .unwrap();
        assert!(rendered_pubspec.contains("kalam_sync"));
        assert!(rendered_pubspec.contains(&format!(
            "kalam_sync: \"{}\"",
            crate::versions_manifest::scaffold_dart_package_version("kalam_sync")
        )));
        assert!(rendered_pubspec.contains("sdk: flutter"));

        let main = template
            .files
            .iter()
            .find(|file| file.project_path == "lib/main.dart")
            .expect("lib/main.dart template");
        let rendered_main = render_template_pairs(
            main.content,
            &[
                ("server_url", "http://localhost:2900"),
                ("namespace", "demo_app"),
                ("project_name", "demo-app"),
            ],
        )
        .unwrap();
        assert!(rendered_main.contains("http://localhost:2900"));
        assert!(rendered_main.contains("demo_app"));
        assert!(rendered_main.contains("KalamTables.users"));
        assert!(rendered_main.contains("kalamSchema.open"));
        assert!(rendered_main.contains("syncTables: [KalamTables.users]"));
        assert!(!rendered_main.contains(".subscribe("));
    }
}
