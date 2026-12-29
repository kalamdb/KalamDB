//! Main `kalam dev` session orchestration loop.

use std::{fs, time::SystemTime};

use tokio::time::{self, Duration};

use crate::{
    agent_error::{AgentError, AgentErrorCode},
    error::{CLIError, Result},
    output::{WorkflowDisplayMode, WorkflowOutput},
    terminal_ui::ProgressTaskStatus,
    workflow::{
        agent::destructive_schema_objects,
        dev::{
            display::{emit_task_failure, emit_task_success},
            draft_prompt::{
                draft_migration_exists, draft_migration_path, prompt_for_draft_application,
                DraftPromptDecision,
            },
            logs::ServiceLogRegistry,
            precheck::{ensure_local_dev_authentication_ready, run_dev_prechecks},
            processes::ProcessSupervisor,
            server::{wait_for_server_ready, write_managed_server_config},
            session::wait_for_dev_shutdown_signal,
            watch::{
                functions_watch_stamp, run_schema_pipeline, schema_file_changed, schema_file_mtime,
                schema_watch_path, update_schema_baseline, wait_for_stable_schema_file,
                SCHEMA_WATCH_INTERVAL_SECS,
            },
        },
        display_project_path,
        instance::{self, StartedBy},
        lifecycle::prepare_managed_server,
        migration::{
            apply::{apply_pending_migrations, ApplyMigrationOptions},
            create::update_draft_migration,
        },
        project::{
            config::SchemaMode,
            guidance::{dev_local_kalamdb_server_start_failed, dev_reusing_existing_local_server},
            resolve::load_project_dotenv,
        },
        schema::{generate_schema_artifacts, GenerateOptions},
        sql::{build_workflow_client, drop_namespace_if_exists},
        WorkflowContext,
    },
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaPipelineState {
    Idle,
    Synced,
    DraftPending,
    Paused,
}

pub struct DevSessionOptions {
    pub force: bool,
    pub display_mode: WorkflowDisplayMode,
    pub agent: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DevLoopAction {
    Continue,
    Stop,
}

#[derive(Debug)]
struct DevSchemaLoop {
    force: bool,
    schema_mtime: Option<SystemTime>,
    functions_stamp: Option<SystemTime>,
    last_state: SchemaPipelineState,
}

impl DevSchemaLoop {
    fn new(force: bool) -> Self {
        Self {
            force,
            schema_mtime: None,
            functions_stamp: None,
            last_state: SchemaPipelineState::Idle,
        }
    }

    async fn bootstrap(
        &mut self,
        ctx: &WorkflowContext,
        output: &WorkflowOutput,
    ) -> Result<DevLoopAction> {
        if !ctx.config.dev.apply_schema && !ctx.config.dev.generate_types {
            return Ok(DevLoopAction::Continue);
        }

        self.last_state = run_initial_schema_pipeline(ctx, output, self.force, None).await?;
        self.refresh_schema_mtime(ctx);
        self.finish_schema_update(ctx, output).await
    }

    async fn handle_watch_tick(
        &mut self,
        ctx: &WorkflowContext,
        output: &WorkflowOutput,
    ) -> Result<DevLoopAction> {
        let Some(path) = schema_watch_path(&ctx.project_root, &ctx.config) else {
            return self.handle_functions_watch_tick(ctx, output).await;
        };
        if !schema_file_changed(&path, self.schema_mtime) {
            return self.handle_functions_watch_tick(ctx, output).await;
        }

        let stable_mtime = wait_for_stable_schema_file(&path).await;
        if stable_mtime == self.schema_mtime {
            return Ok(DevLoopAction::Continue);
        }

        let watched_path = display_project_path(&ctx.project_root, &path);
        let message = format!("Schema changed in {watched_path}; applying...");
        output.status(&message);
        self.last_state =
            run_initial_schema_pipeline(ctx, output, self.force, Some(message)).await?;
        self.schema_mtime = schema_file_mtime(&path).or(stable_mtime);
        self.finish_schema_update(ctx, output).await
    }

    async fn finish_schema_update(
        &mut self,
        ctx: &WorkflowContext,
        output: &WorkflowOutput,
    ) -> Result<DevLoopAction> {
        // A new module can only activate once its declarations exist in the catalog.
        let action = self.prompt_pending_draft(ctx, output).await?;
        if matches!(action, DevLoopAction::Continue)
            && matches!(self.last_state, SchemaPipelineState::Synced | SchemaPipelineState::Idle)
        {
            self.build_and_activate_functions(ctx, output).await;
        }
        Ok(action)
    }

    async fn handle_functions_watch_tick(
        &mut self,
        ctx: &WorkflowContext,
        output: &WorkflowOutput,
    ) -> Result<DevLoopAction> {
        let current = functions_watch_stamp(&ctx.project_root);
        if current == self.functions_stamp {
            return Ok(DevLoopAction::Continue);
        }
        output.status("functions source changed; rebuilding and activating without server restart");
        self.build_and_activate_functions(ctx, output).await;
        Ok(DevLoopAction::Continue)
    }

    async fn build_and_activate_functions(
        &mut self,
        ctx: &WorkflowContext,
        output: &WorkflowOutput,
    ) {
        match crate::workflow::functions::build_functions(ctx).await {
            Ok(()) => {
                if let Err(error) = crate::workflow::functions::activate_function_module(ctx).await
                {
                    emit_task_failure(
                        output,
                        "functions",
                        format!("Function activation failed: {error}"),
                        || {
                            output.error(format!("function activation failed: {error}"));
                            output.warn(
                                "CALL will fail with 'procedure not implemented' until activation \
                                 succeeds",
                            );
                        },
                    );
                }
            },
            Err(error) => {
                emit_task_failure(
                    output,
                    "functions",
                    format!("Function build failed: {error}"),
                    || {
                        output.error(format!("function build failed: {error}"));
                        output.warn(
                            "CALL will fail with 'procedure not implemented' until the next \
                             successful build",
                        );
                    },
                );
            },
        }
        self.functions_stamp = functions_watch_stamp(&ctx.project_root);
    }

    async fn prompt_pending_draft(
        &mut self,
        ctx: &WorkflowContext,
        output: &WorkflowOutput,
    ) -> Result<DevLoopAction> {
        if !ctx.config.dev.apply_schema || (self.force && !output.is_agent()) {
            return Ok(DevLoopAction::Continue);
        }

        loop {
            let draft_path = draft_migration_path(ctx);
            if !draft_migration_exists(&draft_path) {
                return Ok(DevLoopAction::Continue);
            }

            if output.is_agent() {
                // Re-check after each apply: a concurrent schema.sql edit can
                // refresh a new draft (including a destructive one) during apply.
                match self.apply_agent_draft(ctx, output, &draft_path).await? {
                    DevLoopAction::Stop => return Ok(DevLoopAction::Stop),
                    DevLoopAction::Continue => continue,
                }
            }

            match prompt_for_draft_application(output, &ctx.project_root, &draft_path)? {
                DraftPromptDecision::Apply => self.apply_confirmed_draft(ctx, output).await?,
                DraftPromptDecision::Reset => self.reset_and_apply_schema(ctx, output).await?,
                DraftPromptDecision::Cancel => {
                    output.status("schema draft apply cancelled; stopping kalam dev");
                    return Ok(DevLoopAction::Stop);
                },
            }
        }
    }

    async fn apply_agent_draft(
        &mut self,
        ctx: &WorkflowContext,
        output: &WorkflowOutput,
        draft_path: &std::path::Path,
    ) -> Result<DevLoopAction> {
        if matches!(ctx.config.schema.mode, SchemaMode::Sql) {
            let _ = update_draft_migration(&ctx.project_root, &ctx.config, output)?;
        }
        reject_destructive_agent_sql(
            &fs::read_to_string(draft_path).unwrap_or_default(),
            self.force,
        )?;
        self.apply_confirmed_draft(ctx, output).await?;
        Ok(DevLoopAction::Continue)
    }

    async fn apply_confirmed_draft(
        &mut self,
        ctx: &WorkflowContext,
        output: &WorkflowOutput,
    ) -> Result<()> {
        let schema_path = schema_watch_path(&ctx.project_root, &ctx.config);
        let before_mtime = schema_path.as_ref().and_then(|p| schema_file_mtime(p));
        let before_schema = schema_path.as_ref().and_then(|p| fs::read_to_string(p).ok());
        let pipeline_state = run_confirmed_schema_draft_pipeline(ctx, output, self.force).await?;
        self.last_state = pipeline_state;
        self.schema_mtime = schema_path.as_ref().and_then(|p| schema_file_mtime(p));

        let after_schema = schema_path.as_ref().and_then(|p| fs::read_to_string(p).ok());
        let schema_changed_during_apply = match (before_schema.as_ref(), after_schema.as_ref()) {
            (Some(before), Some(after)) => before != after,
            _ => before_mtime != self.schema_mtime,
        };

        if pipeline_state == SchemaPipelineState::Synced && schema_changed_during_apply {
            if let Some(schema) = before_schema {
                restore_schema_baseline(ctx, &schema)?;
            }
            output.status("schema.sql changed while migrations were applying; refreshing draft");
            self.last_state = run_initial_schema_pipeline(
                ctx,
                output,
                self.force,
                Some("Refreshing schema draft after concurrent edit...".to_string()),
            )
            .await?;
            self.refresh_schema_mtime(ctx);
        }

        output.restore_dev_session_view()?;
        Ok(())
    }

    fn refresh_schema_mtime(&mut self, ctx: &WorkflowContext) {
        if let Some(path) = schema_watch_path(&ctx.project_root, &ctx.config) {
            self.schema_mtime = schema_file_mtime(&path);
        }
        self.functions_stamp = functions_watch_stamp(&ctx.project_root);
    }

    fn schema_label(&self, ctx: &WorkflowContext) -> &'static str {
        match self.last_state {
            SchemaPipelineState::Synced => "synced",
            SchemaPipelineState::DraftPending => "pending",
            SchemaPipelineState::Paused => "failed",
            SchemaPipelineState::Idle => schema_pipeline_label(ctx),
        }
    }

    async fn reset_and_apply_schema(
        &mut self,
        ctx: &WorkflowContext,
        output: &WorkflowOutput,
    ) -> Result<()> {
        output.status("resetting schema state and applying schema.sql from scratch");
        reset_remote_namespace(ctx, output).await?;
        reset_local_schema_state(ctx, output)?;

        self.last_state = run_initial_schema_pipeline(
            ctx,
            output,
            self.force,
            Some("Rebuilding schema draft from schema.sql...".to_string()),
        )
        .await?;
        self.apply_confirmed_draft(ctx, output).await?;
        self.refresh_schema_mtime(ctx);
        Ok(())
    }
}

pub async fn run_dev_session(ctx: &WorkflowContext, options: DevSessionOptions) -> Result<()> {
    let output = ctx.output().with_display_mode(options.display_mode);
    let mut supervisor = ProcessSupervisor::new();
    let mut local_server_managed = false;
    let layout = ctx.resolved_target().ok().and_then(|target| target.layout);

    let result =
        run_dev_session_inner(ctx, options, &output, &mut supervisor, &mut local_server_managed)
            .await;

    if let Some(layout) = layout.as_ref() {
        let _ = crate::workflow::instance::clear_dev_pid(layout);
    }
    if should_stop_managed_server(layout.as_ref(), local_server_managed) {
        if let Some(pid) = supervisor.managed_pid("server") {
            output.status(format!("stopping local KalamDB server (pid {pid})"));
        } else {
            output.status("stopping local KalamDB server");
        }
        supervisor.shutdown_process("server").await;
        if let Some(layout) = layout.as_ref() {
            if let Ok(Some(mut record)) = crate::workflow::instance::load_instance(layout) {
                crate::workflow::instance::clear_live_pids(&mut record);
                let _ = crate::workflow::instance::save_instance(layout, &record);
            }
        }
    }
    supervisor.shutdown().await;
    result
}

async fn run_dev_session_inner(
    ctx: &WorkflowContext,
    options: DevSessionOptions,
    output: &WorkflowOutput,
    supervisor: &mut ProcessSupervisor,
    local_server_managed: &mut bool,
) -> Result<()> {
    let mut registry = ServiceLogRegistry::new();
    registry.register("server");

    for name in ctx.config.dev.processes.keys() {
        registry.register(name);
    }

    let server_source = registry.get("server").expect("server source registered").clone();

    output.status("starting kalam dev session");
    output.progress_task(
        "project",
        ProgressTaskStatus::Succeeded,
        project_ready_message(&ctx.config.project.name, &ctx.project_root),
    );
    let precheck = run_dev_prechecks(ctx, output, &server_source).await?;
    let target = ctx.resolved_target()?;
    let mut session_ctx = ctx.clone();
    let mut environment = precheck.environment.clone();

    if ctx.config.dev.auto_start_db {
        if precheck.local_server_reused {
            output.warn(dev_reusing_existing_local_server(&environment.url));
            output.progress_task(
                "server",
                ProgressTaskStatus::Succeeded,
                local_server_ready_message(&environment.url, output.workflow_log_path()),
            );
            if let Some(layout) = target.layout.as_ref() {
                instance::register_dev_pid(layout, std::process::id())?;
            }
        } else {
            let version = ctx.config.resolved_server_version();
            let mut prepared =
                prepare_managed_server(&target, ctx.port, StartedBy::Dev, false, Some(version))?;
            if prepared.already_running {
                environment.url = prepared.record.url.clone();
                session_ctx.url_override = Some(environment.url.clone());
                instance::register_dev_pid(&prepared.layout, std::process::id())?;
                output.warn(dev_reusing_existing_local_server(&environment.url));
                output.progress_task(
                    "server",
                    ProgressTaskStatus::Succeeded,
                    local_server_ready_message(&environment.url, output.workflow_log_path()),
                );
            } else {
                let (_path, _generated_password) = write_managed_server_config(
                    &prepared.layout,
                    prepared.record.http_port,
                    prepared.record.postgres_port,
                )?;
                let program = crate::workflow::dev::server::resolve_kalamdb_server_bin_for_version(
                    &ctx.config.resolved_server_version(),
                )
                .or_else(|_| crate::workflow::dev::server::resolve_kalamdb_server_bin())?;
                output.status("starting local KalamDB server");
                output.progress_task(
                    "server",
                    ProgressTaskStatus::Running,
                    "Starting local KalamDB server...",
                );
                let config_arg = prepared.layout.config_path.display().to_string();
                if let Err(error) = supervisor
                    .spawn_program_one(
                        "server",
                        &program,
                        &[config_arg],
                        &prepared.layout.working_dir,
                        &registry,
                        output,
                    )
                    .await
                {
                    let message =
                        dev_local_kalamdb_server_start_failed(&program, &error.to_string());
                    output.status(&message);
                    return Err(map_server_start_error(output, message));
                }
                *local_server_managed = true;
                environment.url = prepared.record.url.clone();
                session_ctx.url_override = Some(environment.url.clone());
                wait_for_server_ready(&environment.url, &program, output, supervisor)
                    .await
                    .map_err(|error| {
                        output.status(error.to_string());
                        map_server_start_error(output, error.to_string())
                    })?;
                prepared.record.pid = supervisor.managed_pid("server");
                prepared.record.exe = Some(program.clone());
                prepared.record.keep_on_dev_exit = false;
                instance::save_instance(&prepared.layout, &prepared.record)?;
                crate::workflow::lifecycle::track_server(&prepared.layout, output);
                instance::register_dev_pid(&prepared.layout, std::process::id())?;
                ensure_local_dev_authentication_ready(
                    &session_ctx,
                    &environment,
                    output,
                    &server_source,
                )
                .await?;
                output.progress_task(
                    "server",
                    ProgressTaskStatus::Succeeded,
                    local_server_ready_message(&environment.url, output.workflow_log_path()),
                );
            }
        }
    }

    let mut schema_loop = DevSchemaLoop::new(options.force);
    if schema_loop.bootstrap(&session_ctx, output).await? == DevLoopAction::Stop {
        return Ok(());
    }
    if let Some(layout) = target.layout.as_ref() {
        crate::workflow::db::seed::maybe_seed_once(
            &session_ctx,
            &environment,
            Some(layout),
            crate::workflow::db::seed::SeedMode::Once,
            output,
        )
        .await?;
    }

    if !ctx.config.dev.processes.is_empty() {
        let mut process_env = load_project_dotenv(&ctx.project_root)?;
        process_env.insert("KALAM_URL".into(), environment.url.clone());
        process_env.insert("KALAM_NAMESPACE".into(), environment.namespace.as_str().to_string());
        supervisor
            .spawn_all(
                &ctx.config.dev.processes,
                &registry,
                output,
                &ctx.project_root,
                &process_env,
            )
            .await?;
        for (name, command) in &ctx.config.dev.processes {
            output.agent_event("KALAM_APP_STARTED", &[("name", name), ("command", command)]);
        }
    }

    emit_ready(&session_ctx, output, &environment.url, schema_loop.schema_label(&session_ctx));

    let watch_enabled = precheck.watch_enabled;
    if watch_enabled {
        output.status("watching schema source for changes");
    }
    if ctx.config.dev.processes.is_empty() {
        output.status("no custom dev processes configured");
    }
    let mut watch_interval = time::interval(Duration::from_secs(SCHEMA_WATCH_INTERVAL_SECS));
    watch_interval.set_missed_tick_behavior(time::MissedTickBehavior::Skip);

    let shutdown = wait_for_dev_shutdown_signal();
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            result = &mut shutdown => {
                result?;
                output.status("shutting down");
                break;
            }
            _ = watch_interval.tick(), if watch_enabled => {
                if schema_loop.handle_watch_tick(&session_ctx, output).await? == DevLoopAction::Stop {
                    output.status("shutting down (schema prompt cancelled)");
                    break;
                }
            }
            _ = time::sleep(Duration::from_millis(200)) => {
                let finished = supervisor.reap_finished().await;
                for (name, code) in &finished {
                    report_dev_process_exit(output, name, *code);
                }
                match next_dev_loop_action_after_process_reap(
                    supervisor.count(),
                    watch_enabled,
                    *local_server_managed,
                ) {
                    DevLoopAction::Continue => {
                        if finished.iter().any(|(_, code)| *code != 0) && watch_enabled {
                            output.status(
                                "kalam dev is still watching schema.sql. The app process is not \
                                 running.",
                            );
                        } else if !finished.is_empty() && watch_enabled {
                            output.status(
                                "schema watch still active; kalam dev will keep running",
                            );
                        }
                    },
                    DevLoopAction::Stop => {
                        if *local_server_managed || !ctx.config.dev.processes.is_empty() {
                            output.status("all dev processes exited");
                        } else {
                            output.status("dev session completed");
                        }
                        break;
                    },
                }
            }
        }
    }

    Ok(())
}

// ── Schema pipeline ───────────────────────────────────────────────────────────

fn finish_schema_pipeline_success(
    output: &WorkflowOutput,
    progress_label: &str,
    status_label: &str,
) {
    emit_task_success(output, "schema", progress_label, status_label);
}

fn finish_initial_schema_pipeline(
    ctx: &WorkflowContext,
    output: &WorkflowOutput,
    progress_label: &str,
    status_label: &str,
) -> SchemaPipelineState {
    if !ctx.config.dev.apply_schema {
        finish_schema_pipeline_success(output, "Types generated", status_label);
        return SchemaPipelineState::Idle;
    }
    if draft_migration_exists(&draft_migration_path(ctx)) {
        finish_schema_pipeline_success(output, "Schema draft ready", "schema draft pending");
        return SchemaPipelineState::DraftPending;
    }
    finish_schema_pipeline_success(output, progress_label, status_label);
    emit_schema_applied(ctx, output);
    SchemaPipelineState::Synced
}

async fn run_initial_schema_pipeline(
    ctx: &WorkflowContext,
    output: &WorkflowOutput,
    force: bool,
    running_message: Option<String>,
) -> Result<SchemaPipelineState> {
    let running_message = running_message.unwrap_or_else(|| "Applying schema...".to_string());
    // Clear stale details (e.g. a lingering "Apply? [y/N]:" from a previous
    // prompt cycle) before the new pipeline run adds its own lines.
    output.progress_task("schema", ProgressTaskStatus::Running, &running_message);
    output.clear_progress_details("schema");

    match run_schema_pipeline(ctx, output, force).await {
        Ok(()) => Ok(finish_initial_schema_pipeline(
            ctx,
            output,
            "Schema applied",
            "schema pipeline completed",
        )),
        Err(error) => recover_schema_pipeline_error(ctx, output, force, error).await,
    }
}

async fn run_confirmed_schema_draft_pipeline(
    ctx: &WorkflowContext,
    output: &WorkflowOutput,
    force: bool,
) -> Result<SchemaPipelineState> {
    output.progress_task(
        "schema",
        ProgressTaskStatus::Running,
        "Applying confirmed schema draft...",
    );
    output.clear_progress_details("schema");
    match apply_confirmed_schema_draft(ctx, output, force).await {
        Ok(()) => {
            finish_schema_pipeline_success(output, "Schema applied", "schema pipeline completed");
            emit_schema_applied(ctx, output);
            Ok(SchemaPipelineState::Synced)
        },
        Err(error) => recover_confirmed_schema_error(output, error),
    }
}

async fn apply_confirmed_schema_draft(
    ctx: &WorkflowContext,
    output: &WorkflowOutput,
    force: bool,
) -> Result<()> {
    let config = &ctx.config;
    let project_root = &ctx.project_root;

    if config.dev.apply_schema {
        if matches!(config.schema.mode, SchemaMode::Sql) {
            let _ = update_draft_migration(project_root, config, output)?;
        }
        if output.is_agent() {
            let draft_path = config
                .migrations_dir(project_root)
                .join(crate::workflow::migration::DRAFT_MIGRATION_FILE);
            reject_destructive_agent_sql(
                &fs::read_to_string(&draft_path).unwrap_or_default(),
                force,
            )?;
        }
        apply_pending_migrations(ctx, output, &ApplyMigrationOptions::dev_confirmed_draft())
            .await?;
        update_schema_baseline(project_root, config, output)?;
    }

    if config.dev.generate_types {
        generate_schema_artifacts(ctx, &GenerateOptions::default(), output)?;
    }

    if !config.dev.apply_schema {
        update_schema_baseline(project_root, config, output)?;
    }

    Ok(())
}

async fn recover_schema_pipeline_error(
    ctx: &WorkflowContext,
    output: &WorkflowOutput,
    force: bool,
    error: CLIError,
) -> Result<SchemaPipelineState> {
    if is_fatal_schema_pipeline_error(&error) {
        emit_schema_failure(output, &error);
        return Err(map_schema_pipeline_error(error));
    }
    if force {
        output.warn("retrying schema pipeline (--force)");
        return match run_schema_pipeline(ctx, output, true).await {
            Ok(()) => Ok(finish_initial_schema_pipeline(
                ctx,
                output,
                "Schema recovered",
                "schema pipeline recovered",
            )),
            Err(retry_error) => {
                if is_fatal_schema_pipeline_error(&retry_error) {
                    emit_schema_failure(output, &retry_error);
                    return Err(map_schema_pipeline_error(retry_error));
                }
                emit_schema_failure(output, &retry_error);
                Ok(SchemaPipelineState::Paused)
            },
        };
    }
    emit_schema_failure(output, &error);
    Ok(SchemaPipelineState::Paused)
}

fn recover_confirmed_schema_error(
    output: &WorkflowOutput,
    error: CLIError,
) -> Result<SchemaPipelineState> {
    if is_fatal_schema_pipeline_error(&error) {
        emit_schema_failure(output, &error);
        return Err(map_schema_pipeline_error(error));
    }
    emit_schema_failure(output, &error);
    Ok(SchemaPipelineState::Paused)
}

// ── Utilities ─────────────────────────────────────────────────────────────────

fn restore_schema_baseline(ctx: &WorkflowContext, schema: &str) -> Result<()> {
    let baseline = ctx.config.schema_baseline_path(&ctx.project_root);
    if let Some(parent) = baseline.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&baseline, schema).map_err(|e| {
        crate::error::CLIError::FileError(format!(
            "failed to restore schema baseline '{}': {e}",
            baseline.display()
        ))
    })
}

async fn reset_remote_namespace(ctx: &WorkflowContext, output: &WorkflowOutput) -> Result<()> {
    let environment = ctx.resolved_environment()?;
    let client = build_workflow_client(ctx, &environment)?;
    {
        let _spinner = output
            .status_spinner(format!("dropping namespace {} before reset", environment.namespace));
        drop_namespace_if_exists(&client, &environment.namespace).await?;
    }
    output.status(format!("reset namespace {}", environment.namespace));
    Ok(())
}

fn reset_local_schema_state(ctx: &WorkflowContext, output: &WorkflowOutput) -> Result<()> {
    let migrations_dir = ctx.config.migrations_dir(&ctx.project_root);
    if migrations_dir.is_dir() {
        for entry in fs::read_dir(&migrations_dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_file() && path.extension().is_some_and(|ext| ext == "sql") {
                fs::remove_file(&path).map_err(|error| {
                    crate::error::CLIError::FileError(format!(
                        "failed to remove migration '{}': {error}",
                        display_project_path(&ctx.project_root, &path)
                    ))
                })?;
                output.status(format!(
                    "removed migration {}",
                    display_project_path(&ctx.project_root, &path)
                ));
            }
        }
    }

    let baseline = ctx.config.schema_baseline_path(&ctx.project_root);
    if baseline.is_file() {
        fs::remove_file(&baseline).map_err(|error| {
            crate::error::CLIError::FileError(format!(
                "failed to remove schema baseline '{}': {error}",
                display_project_path(&ctx.project_root, &baseline)
            ))
        })?;
        output.status(format!(
            "removed schema baseline {}",
            display_project_path(&ctx.project_root, &baseline)
        ));
    }

    Ok(())
}

fn map_server_start_error(output: &WorkflowOutput, message: String) -> CLIError {
    if output.is_agent() {
        AgentError::server_start_failed(&message).into()
    } else {
        CLIError::ConfigurationError(message)
    }
}

fn map_schema_pipeline_error(error: CLIError) -> CLIError {
    if matches!(error, CLIError::Agent(_)) {
        return error;
    }
    AgentError::schema_failed(&error.to_string()).into()
}

fn reject_destructive_agent_sql(sql: &str, force: bool) -> Result<()> {
    let objects = destructive_schema_objects(sql);
    if !objects.is_empty() && !force {
        return Err(AgentError::destructive_schema_change(&objects.join(", ")).into());
    }
    Ok(())
}

fn emit_schema_applied(ctx: &WorkflowContext, output: &WorkflowOutput) {
    let generated = if ctx.config.schema.languages.is_empty() {
        "none".to_string()
    } else {
        ctx.config.schema.languages.join(",")
    };
    output.agent_event("KALAM_SCHEMA_APPLIED", &[("generated", &generated)]);
}

fn schema_pipeline_label(ctx: &WorkflowContext) -> &'static str {
    if ctx.config.dev.apply_schema {
        "synced"
    } else {
        "skipped"
    }
}

fn emit_ready(ctx: &WorkflowContext, output: &WorkflowOutput, url: &str, schema: &str) {
    let namespace = ctx
        .resolved_environment()
        .map(|env| env.namespace.as_str().to_string())
        .unwrap_or_else(|_| ctx.config.project.name.clone());
    let types = if ctx.config.schema.languages.is_empty() {
        "none".to_string()
    } else {
        ctx.config.schema.languages.join(",")
    };
    let environment = ctx
        .resolved_target()
        .map(|target| target.display_kind().to_string())
        .unwrap_or_else(|_| "local".into());
    let application = if ctx.config.dev.processes.is_empty() {
        "-"
    } else {
        "configured"
    };
    output.agent_event(
        "KALAM_READY",
        &[
            ("url", url),
            ("namespace", &namespace),
            ("schema", schema),
            ("types", &types),
            ("environment", &environment),
        ],
    );
    if !output.is_agent() {
        output.status(format!(
            "Development ready\nEnvironment   {environment}\nDatabase      {url}\nNamespace     \
             {namespace}\nSchema        {schema}\nApplication   {application}\n\nView logs: kalam \
             logs --follow"
        ));
    }
}

fn emit_schema_failure(output: &WorkflowOutput, error: &crate::error::CLIError) {
    if output.is_agent() {
        let agent = match error {
            CLIError::Agent(agent) => agent.clone(),
            _ => AgentError::schema_failed(&error.to_string()),
        };
        output.agent_event(
            "KALAM_ERROR",
            &[("code", agent.code.as_str()), ("detail", &agent.message)],
        );
    }
    emit_task_failure(output, "schema", format!("Schema failed: {error}"), || {
        output.error(format!("schema pipeline failed: {error}"));
        if is_fatal_schema_pipeline_error(error) {
            output.warn("schema pipeline aborted; stopping kalam dev");
        } else {
            output.warn(
                "schema pipeline failed; database and application stay available. Fix the schema \
                 file and kalam will retry, or run `kalam dev --force`",
            );
        }
    });
}

fn is_fatal_schema_pipeline_error(error: &crate::error::CLIError) -> bool {
    matches!(error, crate::error::CLIError::MigrationRecoveryAborted(_))
        || matches!(
            error,
            crate::error::CLIError::Agent(agent)
                if matches!(
                    agent.code,
                    AgentErrorCode::DestructiveSchemaChange
                )
        )
}

fn should_stop_managed_server(
    layout: Option<&crate::workflow::instance::ManagedLayout>,
    local_server_managed: bool,
) -> bool {
    if !local_server_managed {
        return false;
    }
    if let Some(layout) = layout {
        if let Ok(Some(record)) = crate::workflow::instance::load_instance(layout) {
            return !record.keep_on_dev_exit;
        }
    }
    true
}

/// Decide whether the `kalam dev` loop should keep running after reaping children.
///
/// When schema watch is enabled and this session is not supervising the local
/// server, a crashed app process must not tear down the session. The reused
/// server is still available for schema apply.
fn report_dev_process_exit(output: &WorkflowOutput, name: &str, code: i32) {
    if code == 0 {
        output.status(format!("process {name} exited"));
        output.agent_event("KALAM_APP_EXITED", &[("name", name), ("code", "0")]);
        return;
    }
    let code_label = code.to_string();
    output.warn(format!(
        "process {name} exited with code {code}. The database is still running. Fix the error \
         above, then run `kalam dev` again."
    ));
    output.agent_event("KALAM_APP_EXITED", &[("name", name), ("code", &code_label)]);
}

fn next_dev_loop_action_after_process_reap(
    managed_count: usize,
    watch_enabled: bool,
    local_server_managed: bool,
) -> DevLoopAction {
    if managed_count > 0 {
        return DevLoopAction::Continue;
    }
    if watch_enabled && !local_server_managed {
        return DevLoopAction::Continue;
    }
    DevLoopAction::Stop
}

fn project_ready_message(project_name: &str, project_root: &std::path::Path) -> String {
    format!("Project {project_name} at {}", project_root.display())
}

fn local_server_ready_message(server_url: &str, log_path: Option<&std::path::Path>) -> String {
    match log_path {
        Some(path) => {
            format!("Local server ready at {server_url} (full log: {})", path.display())
        },
        None => format!("Local server ready at {server_url} (full log disabled)"),
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_ready_message_includes_name_and_directory() {
        let message = project_ready_message("demo", std::path::Path::new("/tmp/demo"));
        assert_eq!(message, "Project demo at /tmp/demo");
    }

    #[test]
    fn local_server_ready_message_includes_log_path() {
        let message = local_server_ready_message(
            "http://localhost:2900",
            Some(std::path::Path::new("/tmp/demo/.kalam/logs/kalam.log")),
        );
        assert_eq!(
            message,
            "Local server ready at http://localhost:2900 (full log: \
             /tmp/demo/.kalam/logs/kalam.log)"
        );
    }

    #[test]
    fn reused_server_keeps_watching_after_app_process_exits() {
        assert_eq!(
            next_dev_loop_action_after_process_reap(0, true, false),
            DevLoopAction::Continue
        );
    }

    #[test]
    fn managed_server_session_stops_when_all_children_exit() {
        assert_eq!(next_dev_loop_action_after_process_reap(0, true, true), DevLoopAction::Stop);
    }

    #[test]
    fn session_without_watch_stops_when_no_children_remain() {
        assert_eq!(next_dev_loop_action_after_process_reap(0, false, false), DevLoopAction::Stop);
    }

    #[test]
    fn remaining_managed_process_keeps_the_session_running() {
        assert_eq!(next_dev_loop_action_after_process_reap(1, true, true), DevLoopAction::Continue);
    }

    #[test]
    fn ordinary_schema_failure_keeps_the_session_running() {
        let error = CLIError::ConfigurationError("syntax error in schema.sql".into());
        assert!(!is_fatal_schema_pipeline_error(&error));
    }

    #[test]
    fn destructive_schema_change_stops_the_agent_session() {
        let error = CLIError::Agent(AgentError::destructive_schema_change("users"));
        assert!(is_fatal_schema_pipeline_error(&error));
    }

    #[test]
    fn agent_mode_rejects_refreshed_drop_table_drafts_without_force() {
        let sql = "-- UP\nDROP TABLE users;\nCREATE TABLE tasks (id INTEGER PRIMARY KEY);\n";
        let error = reject_destructive_agent_sql(sql, false).expect_err("drop table must fail");
        assert!(is_fatal_schema_pipeline_error(&error));
        assert!(reject_destructive_agent_sql(sql, true).is_ok());
        assert!(reject_destructive_agent_sql(
            "CREATE TABLE tasks (id INTEGER PRIMARY KEY);",
            false
        )
        .is_ok());
    }

    #[test]
    fn unmanaged_or_reused_database_is_left_running() {
        assert!(!should_stop_managed_server(None, false));
        assert!(should_stop_managed_server(None, true));
    }
}
