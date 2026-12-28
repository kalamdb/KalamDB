//! `kalam init` project scaffolding.

mod prompts;
mod write;

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
};

use crate::{
    config::WorkflowLoggingPolicy,
    error::{CLIError, Result},
    output::WorkflowOutput,
    workflow::project::{
        config::{
            ConnectionEnv, DevSection, FunctionsSection, KalamProjectConfig, LoggingSection,
            MigrationsSection, ProjectSection, SchemaMode, SchemaSection, SchemaTarget, KALAM_TOML,
        },
        dart::{
            self, DEFAULT_DEV_COMMAND as DART_DEV_COMMAND,
            SCHEMA_TARGET_OUTPUT as DART_SCHEMA_TARGET_OUTPUT,
        },
        guidance::{
            init_config_validation_failed, init_project_already_exists, init_stage_context,
        },
        identifiers::{normalize_namespace_name, parse_namespace_id},
        repository_examples, templates,
        ts::{
            execute_package_install, install_dependencies, resolve_package_manager,
            resolve_starter, PackageManager, ProjectStarter, SCHEMA_TARGET_OUTPUT,
        },
    },
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerMode {
    Local,
    Remote,
}

#[derive(Debug, Clone)]
pub struct InitOptions {
    pub name: Option<String>,
    pub schema_mode: Option<SchemaMode>,
    pub languages: Option<Vec<String>>,
    pub template: Option<String>,
    pub package_manager: Option<PackageManager>,
    pub server_mode: Option<ServerMode>,
    pub server_url: Option<String>,
    pub yes: bool,
    pub cwd: PathBuf,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct InitTemplateInfo {
    pub id: String,
    pub kind: String,
    pub language: String,
    pub description: String,
}

pub fn list_init_templates() -> Vec<InitTemplateInfo> {
    let mut templates = Vec::new();
    for language in ["typescript", "dart", "python", "mixed"] {
        for template in templates::templates_for_language(language) {
            templates.push(InitTemplateInfo {
                id: template.id.to_string(),
                kind: "embedded".to_string(),
                language: if language == "mixed" {
                    "dart,typescript"
                } else {
                    language
                }
                .to_string(),
                description: template.description.to_string(),
            });
        }
    }
    for example in repository_examples::available() {
        templates.push(InitTemplateInfo {
            id: example.id.to_string(),
            kind: "repository".to_string(),
            language: "typescript".to_string(),
            description: example.description.to_string(),
        });
    }
    templates
}

pub async fn run_init(options: InitOptions, output: &WorkflowOutput) -> Result<()> {
    run_init_with_installer(options, output, execute_package_install).await
}

pub async fn init_project(
    options: InitOptions,
    use_color: bool,
    animations: bool,
    json: bool,
) -> Result<()> {
    let output = WorkflowOutput::new(use_color, WorkflowLoggingPolicy::disabled())
        .with_animations(animations)
        .with_json(json);
    run_init(options, &output).await
}

pub(crate) async fn run_init_with_installer<F>(
    options: InitOptions,
    output: &WorkflowOutput,
    mut installer: F,
) -> Result<()>
where
    F: FnMut(&Path, PackageManager) -> Result<()>,
{
    if options.cwd.join(KALAM_TOML).exists() {
        return Err(CLIError::ConfigurationError(init_project_already_exists(&options.cwd)));
    }

    prompts::ensure_interactive_or_yes(&options)?;

    if !options.yes && !output.json && !output.is_agent() {
        crate::workflow::prompts::print_workflow_banner(
            "init",
            "Create a project for development and deployment.",
            output.use_color,
        );
    }

    let name = prompts::resolve_project_name(&options, output.use_color)?;
    let schema_mode = prompts::resolve_schema_mode(&options, output.use_color)?;
    let languages = prompts::resolve_languages(&options, output.use_color)?;
    let mixed =
        dart::is_enabled(&languages) && crate::workflow::project::ts::is_enabled(&languages);
    let saved_messages = mixed
        && matches!(options.template.as_deref(), None | Some("simple-live" | "saved-messages"))
        && ![
            "schema.sql",
            "lib/main.dart",
            "pubspec.yaml",
            "package.json",
        ]
        .iter()
        .any(|path| options.cwd.join(path).exists());
    let python_only = languages == ["python"];
    let starter = if python_only {
        let id = options.template.as_deref().map(str::trim).unwrap_or("simple-live");
        let template = templates::find_template("python", id).ok_or_else(|| {
            CLIError::ConfigurationError(format!(
                "unknown Python template '{id}'. Use --template simple-live"
            ))
        })?;
        Some(ProjectStarter::Embedded(template))
    } else if saved_messages {
        let template = templates::find_template("mixed", "saved-messages").ok_or_else(|| {
            CLIError::ConfigurationError("missing Saved Messages template".into())
        })?;
        Some(ProjectStarter::Embedded(template))
    } else {
        resolve_starter(&languages, options.template.as_deref(), options.yes, output.use_color)?
    };
    let dart_template = if crate::workflow::project::ts::is_enabled(&languages) {
        dart::resolve_starter(&languages, None, true, output.use_color)?
    } else {
        dart::resolve_starter(
            &languages,
            options.template.as_deref(),
            options.yes,
            output.use_color,
        )?
    };
    let preferred = options.package_manager.or_else(|| {
        (saved_messages && options.yes && PackageManager::Npm.is_available())
            .then_some(PackageManager::Npm)
    });
    let package_manager = resolve_package_manager(&languages, preferred, options.yes, output)?;
    if let Some(ProjectStarter::Repository(example)) = starter {
        if languages.iter().any(|language| language == "python") {
            return Err(CLIError::ConfigurationError(
                "repository examples do not include Python bindings. Use --template simple-live"
                    .into(),
            ));
        }
        let download = {
            let _spinner =
                output.status_spinner(format!("downloading KalamDB example '{}'", example.id));
            repository_examples::download_repository_example(&options.cwd, example, false).await
        };
        download.map_err(|error| map_init_stage_error("downloading repository example", error))?;
        install_dependencies(&options.cwd, package_manager, output, &mut installer)
            .map_err(|error| map_init_stage_error("installing JavaScript dependencies", error))?;
        finish_init(output, example.id, &options.cwd, options.yes, "kalam dev --agent")?;
        return Ok(());
    }

    let primary_template = match starter {
        Some(ProjectStarter::Embedded(template)) => Some(template),
        Some(ProjectStarter::Repository(_)) => unreachable!("repository examples return earlier"),
        None => None,
    };
    let server_mode = prompts::resolve_server_mode(&options, output.use_color)?;
    let server_url = prompts::resolve_server_url(&options, server_mode, output.use_color)?;

    let mut config =
        build_config(&name, schema_mode, &languages, server_mode, &server_url, package_manager)?;
    if saved_messages {
        config.dev.processes.insert("app".into(), DART_DEV_COMMAND.into());
    }
    config.validate().map_err(map_init_config_validation_error)?;
    if let Some(connection) = config.connection.get("dev") {
        if connection.namespace.as_str() != name {
            output.detail(format!(
                "using namespace '{}' for project name '{name}'",
                connection.namespace.as_str()
            ));
        }
    }

    write::write_project_scaffold(
        &options.cwd,
        &config,
        schema_mode,
        server_mode,
        &server_url,
        primary_template,
        dart_template,
        output,
    )
    .await
    .map_err(|error| map_init_stage_error("writing project files", error))?;
    install_dependencies(&options.cwd, package_manager, output, &mut installer)
        .map_err(|error| map_init_stage_error("installing JavaScript dependencies", error))?;
    if dart::is_enabled(&languages) {
        let package_name = config
            .connection
            .get("dev")
            .map(|connection| connection.namespace.as_str().to_string())
            .unwrap_or_else(|| normalize_namespace_name(&name));
        dart::maybe_bootstrap_flutter_project(&options.cwd, &package_name, output)
            .map_err(|error| map_init_stage_error("bootstrapping Flutter project", error))?;
    }
    if saved_messages && !output.json {
        output.status(
            "Saved Messages: start an Android emulator or iOS simulator and run kalam dev.",
        );
        output.detail(
            "Use the development password from .env. Guide: https://kalamdb.org/docs/dart-sdk/sync",
        );
    }
    let next = if python_only {
        if !output.json {
            output.status(
                "Use Python 3.9+ and pip. See README.md for setup and Windows instructions.",
            );
            if server_mode == ServerMode::Remote {
                output.status("Set KALAM_USER and KALAM_PASSWORD in .env before starting the app.");
            }
        }
        if cfg!(windows) {
            r"py -m venv .venv && .venv\Scripts\activate.bat && python -m pip install -r requirements.txt && kalam dev"
        } else {
            "python3 -m venv .venv && . .venv/bin/activate && python -m pip install -r requirements.txt && kalam dev"
        }
    } else {
        "kalam dev --agent"
    };
    finish_init(
        output,
        &name,
        &options.cwd,
        python_only || (options.yes && !saved_messages),
        next,
    )
}

fn finish_init(
    output: &WorkflowOutput,
    name: &str,
    root: &Path,
    show_next: bool,
    next: &str,
) -> Result<()> {
    output.status(format!("initialized KalamDB project '{name}'"));
    if output.json {
        output.emit_json(&serde_json::json!({
            "ok": true,
            "project": name,
            "created": created_init_files(root),
            "next": next,
        }));
        return Ok(());
    }
    if show_next {
        output.status(format!("next: {next}"));
    }
    Ok(())
}

fn created_init_files(root: &Path) -> Vec<String> {
    const CANDIDATES: &[&str] = &[
        "kalam.toml",
        "schema.sql",
        ".env",
        ".env.example",
        "src/index.ts",
        "package.json",
        "lib/main.dart",
        "pubspec.yaml",
        "main.py",
        "requirements.txt",
        "README.md",
        "generated/kalam.py",
    ];
    CANDIDATES
        .iter()
        .copied()
        .filter(|path| root.join(path).is_file())
        .map(ToString::to_string)
        .collect()
}

fn map_init_stage_error(stage: &str, error: CLIError) -> CLIError {
    match error {
        CLIError::ConfigurationError(message) => {
            CLIError::ConfigurationError(init_stage_context(stage, message))
        },
        CLIError::FileError(message) => {
            CLIError::ConfigurationError(init_stage_context(stage, message))
        },
        other => other,
    }
}

fn map_init_config_validation_error(error: CLIError) -> CLIError {
    match error {
        CLIError::ConfigurationError(message) => CLIError::ConfigurationError(init_stage_context(
            "validating project configuration",
            init_config_validation_failed(&message),
        )),
        other => map_init_stage_error("validating project configuration", other),
    }
}

fn build_config(
    name: &str,
    schema_mode: SchemaMode,
    languages: &[String],
    server_mode: ServerMode,
    server_url: &str,
    package_manager: Option<PackageManager>,
) -> Result<KalamProjectConfig> {
    let mut targets = HashMap::new();
    for language in languages {
        let output = match language.as_str() {
            "typescript" => SCHEMA_TARGET_OUTPUT,
            "dart" => DART_SCHEMA_TARGET_OUTPUT,
            "python" => "generated/kalam.py",
            _ => continue,
        };
        targets.insert(
            language.clone(),
            SchemaTarget {
                output: output.into(),
                unqualified_names: false,
            },
        );
    }

    Ok(KalamProjectConfig {
        project: ProjectSection {
            name: name.to_string(),
            default_env: "dev".into(),
            package_manager: package_manager.map(PackageManager::as_str).map(str::to_string),
            kalam_dir: "kalam".into(),
            server_version: Some(crate::CLI_VERSION.to_string()),
        },
        connection: HashMap::from([(
            "dev".into(),
            ConnectionEnv {
                url: server_url.to_string(),
                namespace: parse_namespace_id(&normalize_namespace_name(name))?,
                purpose: Some(crate::workflow::project::config::EnvironmentPurpose::Development),
            },
        )]),
        schema: SchemaSection {
            mode: schema_mode,
            path: Some("schema.sql".into()),
            watch: true,
            languages: languages.to_vec(),
            targets,
        },
        migrations: MigrationsSection {
            dir: "kalam/migrations".into(),
            auto_create: true,
        },
        dev: DevSection {
            auto_start_db: matches!(server_mode, ServerMode::Local),
            processes: if let Some(manager) = package_manager {
                HashMap::from([("app".into(), manager.dev_run_command().into())])
            } else if languages.iter().any(|language| language == "dart") {
                HashMap::from([("app".into(), DART_DEV_COMMAND.into())])
            } else if languages == ["python"] {
                HashMap::from([("app".into(), "python -u main.py".into())])
            } else {
                HashMap::new()
            },
            ..DevSection::default()
        },
        logging: LoggingSection::default(),
        functions: FunctionsSection::default(),
    })
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tempfile::TempDir;

    use super::*;
    use crate::{
        config::WorkflowLoggingPolicy,
        workflow::{project::ts::SKIP_PACKAGE_INSTALL_ENV, test_support::env_lock},
    };

    fn block_on_init<T>(future: impl std::future::Future<Output = T>) -> T {
        tokio::runtime::Runtime::new().expect("tokio runtime").block_on(future)
    }

    #[test]
    fn mixed_init_runs_saved_messages_without_editing_generated_files() {
        env_lock::with_var(SKIP_PACKAGE_INSTALL_ENV, "1", || {
            for template in [None, Some("simple-live"), Some("saved-messages")] {
                let temp = TempDir::new().unwrap();
                let output = WorkflowOutput::new(false, WorkflowLoggingPolicy::disabled());
                let root = temp.path();
                block_on_init(run_init(
                    InitOptions {
                        name: Some("my-app".into()),
                        schema_mode: Some(SchemaMode::Sql),
                        languages: Some(vec!["typescript".into(), "flutter".into()]),
                        template: template.map(String::from),
                        package_manager: None,
                        server_mode: Some(ServerMode::Local),
                        server_url: None,
                        yes: true,
                        cwd: root.to_path_buf(),
                    },
                    &output,
                ))
                .unwrap();
                let read = |p: &str| fs::read_to_string(root.join(p)).unwrap();
                assert!(read("kalam.toml").contains(r#"app = "flutter run""#));
                assert!(read("schema.sql").contains("CREATE PROCEDURE my_app.send_message"));
                assert!(read("lib/main.dart").contains("db.local.myApp.sendMessage("));
                assert!(read("lib/generated/kalam.dart").contains("late final myApp ="));
                assert!(read("lib/kalam_local/my_app/send_message.dart")
                    .contains("local.messages.insert("));
                assert!(read("functions/src/my_app/send_message.ts")
                    .contains("ON CONFLICT (id) DO NOTHING"));
                assert!(read("functions/src/my_app/count_messages.ts")
                    .contains("procedure.myApp.countMessages"));
                assert!(read("functions/src/generated/registry.ts").contains("my_app.send_message"));
                assert!(read("package.json").contains("esbuild"));
                assert!(read("test/widget_test.dart").contains("package:my_app/main.dart"));
                assert!(!root.join("src/index.ts").exists());
            }
        });
    }

    #[test]
    fn init_scaffolds_project_files() {
        env_lock::with_var(SKIP_PACKAGE_INSTALL_ENV, "1", || {
            let temp = TempDir::new().unwrap();
            let output = WorkflowOutput::new(false, WorkflowLoggingPolicy::disabled());
            block_on_init(run_init(
                InitOptions {
                    name: Some("demo-app".into()),
                    schema_mode: Some(SchemaMode::Sql),
                    languages: Some(vec!["typescript".into()]),
                    template: Some("simple-live".into()),
                    package_manager: None,
                    server_mode: Some(ServerMode::Local),
                    server_url: None,
                    yes: true,
                    cwd: temp.path().to_path_buf(),
                },
                &output,
            ))
            .unwrap();

            assert!(temp.path().join(KALAM_TOML).is_file());
            assert!(temp.path().join("schema.sql").is_file());
            assert!(temp.path().join("package.json").is_file());
            assert!(temp.path().join("kalam/migrations/.gitkeep").is_file());
            assert!(temp.path().join("scripts/orm-codegen.mjs").is_file());
            assert!(temp.path().join("src/generated").is_dir());
            assert!(temp.path().join("kalam/server/server.toml").is_file());
            let kalam_toml = fs::read_to_string(temp.path().join(KALAM_TOML)).unwrap();
            assert!(kalam_toml.contains("[dev.processes]"));
            let config = KalamProjectConfig::load_from_path(&temp.path().join(KALAM_TOML)).unwrap();
            assert!(config.dev.processes.get("app").is_some_and(|command| command.contains("dev")));
        });
    }

    #[test]
    fn list_init_templates_includes_embedded_and_repository() {
        let templates = list_init_templates();
        assert!(templates.iter().any(|template| {
            template.id == "simple-live"
                && template.kind == "embedded"
                && template.language == "typescript"
        }));
        assert!(templates.iter().any(|template| {
            template.id == "chat-with-ai"
                && template.kind == "repository"
                && template.description.contains("SHARED")
        }));
        assert!(templates.iter().any(|template| template.id == "react-ai-chat"));
    }

    #[test]
    fn python_init_generates_a_runnable_project_without_node() {
        assert!(list_init_templates()
            .iter()
            .any(|template| { template.id == "simple-live" && template.language == "python" }));
        for (languages, template, mode) in [
            (vec!["python".into()], None, ServerMode::Local),
            (
                vec!["Py".into(), "python".into()],
                Some("simple-live".into()),
                ServerMode::Remote,
            ),
        ] {
            let temp = TempDir::new().unwrap();
            let root = temp.path();
            let output = WorkflowOutput::new(false, WorkflowLoggingPolicy::disabled());
            block_on_init(run_init_with_installer(
                InitOptions {
                    name: Some("my-tasks".into()),
                    schema_mode: None,
                    languages: Some(languages),
                    template,
                    package_manager: None,
                    server_mode: Some(mode),
                    server_url: None,
                    yes: true,
                    cwd: root.to_path_buf(),
                },
                &output,
                |_, _| panic!("Python init must not install JavaScript packages"),
            ))
            .unwrap();

            let config = KalamProjectConfig::load_from_path(&root.join(KALAM_TOML)).unwrap();
            assert_eq!(config.schema.languages, ["python"]);
            assert_eq!(config.schema.targets["python"].output, "generated/kalam.py");
            assert_eq!(config.dev.processes["app"], "python -u main.py");
            assert_eq!(config.dev.auto_start_db, mode == ServerMode::Local);
            assert!(config.project.package_manager.is_none());
            assert!(!root.join("package.json").exists());
            assert!(!root.join("pubspec.yaml").exists());
            let created = created_init_files(root);
            for file in [
                "main.py",
                "generated/kalam.py",
                "requirements.txt",
                "README.md",
            ] {
                assert!(created.iter().any(|path| path == file), "missing {file}");
            }
            let bindings = fs::read_to_string(root.join("generated/kalam.py")).unwrap();
            assert!(bindings.contains("my_tasks.tasks"), "{bindings}");
            assert!(bindings.contains("tasks: Table["));
            let requirements = fs::read_to_string(root.join("requirements.txt")).unwrap();
            assert_eq!(
                requirements.trim(),
                format!("kalamdb=={}", crate::versions_manifest::scaffold_python_sdk_version())
            );
            let ignored = fs::read_to_string(root.join(".gitignore")).unwrap();
            assert!(ignored.contains(".venv/") && ignored.contains("__pycache__/"));
            assert!(fs::read_to_string(root.join(".env.example"))
                .unwrap()
                .contains("KALAM_PASSWORD=\n"));
        }
    }

    #[test]
    fn python_as_an_additional_target_keeps_the_existing_app() {
        env_lock::with_var(SKIP_PACKAGE_INSTALL_ENV, "1", || {
            let temp = TempDir::new().unwrap();
            let root = temp.path();
            let output = WorkflowOutput::new(false, WorkflowLoggingPolicy::disabled());
            block_on_init(run_init(
                InitOptions {
                    name: Some("mixed-app".into()),
                    schema_mode: None,
                    languages: Some(vec!["dart".into(), "py".into()]),
                    template: None,
                    package_manager: None,
                    server_mode: Some(ServerMode::Local),
                    server_url: None,
                    yes: true,
                    cwd: root.to_path_buf(),
                },
                &output,
            ))
            .unwrap();
            let config = KalamProjectConfig::load_from_path(&root.join(KALAM_TOML)).unwrap();
            assert_eq!(config.dev.processes["app"], "flutter run");
            assert!(root.join("lib/generated/kalam.dart").is_file());
            assert!(root.join("generated/kalam.py").is_file());
            assert!(!root.join("main.py").exists());
        });
    }

    #[test]
    fn init_creates_project_env_file_and_ignores_it() {
        env_lock::with_var(SKIP_PACKAGE_INSTALL_ENV, "1", || {
            let temp = TempDir::new().unwrap();
            let output = WorkflowOutput::new(false, WorkflowLoggingPolicy::disabled());
            block_on_init(run_init(
                InitOptions {
                    name: Some("demo-app".into()),
                    schema_mode: Some(SchemaMode::Sql),
                    languages: Some(vec!["typescript".into()]),
                    template: None,
                    package_manager: None,
                    server_mode: Some(ServerMode::Local),
                    server_url: None,
                    yes: true,
                    cwd: temp.path().to_path_buf(),
                },
                &output,
            ))
            .unwrap();

            let env_contents = fs::read_to_string(temp.path().join(".env")).unwrap();
            assert!(env_contents.contains("KALAM_PROFILE=kalam-dev"));
            assert!(env_contents.contains("KALAM_NAMESPACE=demo_app"));
            assert!(env_contents.contains("KALAM_USER=root"));
            let password_line = env_contents
                .lines()
                .find(|line| line.starts_with("KALAM_PASSWORD="))
                .expect("KALAM_PASSWORD line");
            let password = password_line.trim_start_matches("KALAM_PASSWORD=");
            assert!(!password.is_empty());
            assert_ne!(password, "kalamdb123");
            assert!(password.chars().all(|ch| ch.is_ascii_alphanumeric()));
            let server_toml =
                fs::read_to_string(temp.path().join("kalam/server/server.toml")).unwrap();
            assert!(server_toml.contains(&format!("root_password = \"{password}\"")));

            let gitignore = fs::read_to_string(temp.path().join(".gitignore")).unwrap();
            assert!(gitignore.lines().any(|line| line.trim() == ".env"));
            assert!(gitignore.lines().any(|line| line.trim() == ".kalam/"));
            assert!(temp.path().join("kalam/seed.sql").is_file());
        });
    }

    #[test]
    fn init_dart_project_omits_package_manager_from_kalam_toml() {
        env_lock::with_var(SKIP_PACKAGE_INSTALL_ENV, "1", || {
            let temp = TempDir::new().unwrap();
            let output = WorkflowOutput::new(false, WorkflowLoggingPolicy::disabled());

            block_on_init(run_init(
                InitOptions {
                    name: Some("demo-dart".into()),
                    schema_mode: Some(SchemaMode::Sql),
                    languages: Some(vec!["dart".into()]),
                    template: None,
                    package_manager: None,
                    server_mode: Some(ServerMode::Local),
                    server_url: None,
                    yes: true,
                    cwd: temp.path().to_path_buf(),
                },
                &output,
            ))
            .unwrap();

            let kalam_toml = fs::read_to_string(temp.path().join(KALAM_TOML)).unwrap();
            assert!(!kalam_toml.contains("package_manager"));
            assert!(kalam_toml.contains("[dev.processes]"));
            assert!(kalam_toml.contains("app = \"flutter run\""));

            let config = KalamProjectConfig::load_from_path(&temp.path().join(KALAM_TOML)).unwrap();
            assert!(config.project.package_manager.is_none());
            assert_eq!(config.dev.processes.get("app").map(String::as_str), Some("flutter run"));

            assert!(temp.path().join("pubspec.yaml").is_file());
            assert!(temp.path().join("lib/main.dart").is_file());
            assert!(temp.path().join("schema.sql").is_file());
            let generated =
                fs::read_to_string(temp.path().join("lib/generated/kalam.dart")).unwrap();
            assert!(generated.contains("KalamTableSpec<Users>"));
            assert!(
                generated.contains("tableId: 'demo_dart.users'"),
                "project namespace should qualify the Dart table id\n{generated}"
            );
            assert!(!generated.to_lowercase().contains("placeholder"));
        });
    }

    #[test]
    fn init_dart_only_project_skips_npm_install() {
        let temp = TempDir::new().unwrap();
        let output = WorkflowOutput::new(false, WorkflowLoggingPolicy::disabled());
        let mut called = false;

        block_on_init(run_init_with_installer(
            InitOptions {
                name: Some("demo-dart".into()),
                schema_mode: Some(SchemaMode::Sql),
                languages: Some(vec!["dart".into()]),
                template: None,
                package_manager: None,
                server_mode: Some(ServerMode::Local),
                server_url: None,
                yes: true,
                cwd: temp.path().to_path_buf(),
            },
            &output,
            |_root, _command| {
                called = true;
                Ok(())
            },
        ))
        .unwrap();

        assert!(!called, "dart-only init should not request npm install");
    }

    #[test]
    fn init_normalizes_namespace_for_hyphenated_project_name() {
        env_lock::with_var(SKIP_PACKAGE_INSTALL_ENV, "1", || {
            let temp = TempDir::new().unwrap();
            let output = WorkflowOutput::new(false, WorkflowLoggingPolicy::disabled());
            block_on_init(run_init(
                InitOptions {
                    name: Some("dev-test1".into()),
                    schema_mode: Some(SchemaMode::Sql),
                    languages: Some(vec!["typescript".into()]),
                    template: None,
                    package_manager: None,
                    server_mode: Some(ServerMode::Local),
                    server_url: None,
                    yes: true,
                    cwd: temp.path().to_path_buf(),
                },
                &output,
            ))
            .unwrap();

            let config = KalamProjectConfig::load_from_path(&temp.path().join(KALAM_TOML)).unwrap();
            assert_eq!(config.project.name, "dev-test1");
            assert_eq!(
                config.connection.get("dev").expect("dev env").namespace,
                kalamdb_commons::SchemaId::new("dev_test1")
            );

            let env_contents = fs::read_to_string(temp.path().join(".env")).unwrap();
            assert!(env_contents.contains("KALAM_NAMESPACE=dev_test1"));
        });
    }

    #[test]
    fn remote_server_mode_disables_auto_start_db() {
        env_lock::with_var(SKIP_PACKAGE_INSTALL_ENV, "1", || {
            let temp = TempDir::new().unwrap();
            let output = WorkflowOutput::new(false, WorkflowLoggingPolicy::disabled());
            block_on_init(run_init(
                InitOptions {
                    name: Some("remote-app".into()),
                    schema_mode: Some(SchemaMode::Sql),
                    languages: Some(vec!["typescript".into()]),
                    template: None,
                    package_manager: None,
                    server_mode: Some(ServerMode::Remote),
                    server_url: Some("http://localhost:2900".into()),
                    yes: true,
                    cwd: temp.path().to_path_buf(),
                },
                &output,
            ))
            .unwrap();

            let config = KalamProjectConfig::load_from_path(&temp.path().join(KALAM_TOML)).unwrap();
            assert!(!config.dev.auto_start_db);
            assert!(!temp.path().join("kalam/server/server.toml").exists());
        });
    }
}
