use kalam_cli::{design::human_presentation, terminal_ui, Result};

use crate::args::{Cli, CliCommand};

fn emit_command_header(cli: &Cli, command: &str) {
    if human_presentation(cli.agent, cli.json || cli.csv) {
        terminal_ui::print_command_header(command, !cli.no_color);
    }
}

mod context;
mod db;
mod deploy;
mod dev;
mod functions;
mod init;
mod lifecycle;
mod link;
mod schema;

pub async fn handle_workflow_command(cli: &Cli) -> Result<bool> {
    let Some(subcommand) = &cli.subcommand else {
        return Ok(false);
    };

    match subcommand {
        CliCommand::Init(args) => {
            init::handle_init(cli, args).await?;
            Ok(true)
        },
        CliCommand::Link(args) => {
            emit_command_header(cli, "link");
            link::handle_link(cli, args)?;
            Ok(true)
        },
        CliCommand::Schema(args) => {
            emit_command_header(cli, "schema");
            schema::handle_schema(cli, args)?;
            Ok(true)
        },
        CliCommand::Db(args) => {
            emit_command_header(cli, "db");
            db::handle_db(cli, args).await?;
            Ok(true)
        },
        CliCommand::Dev(args) => {
            emit_command_header(cli, "dev");
            dev::handle_dev(cli, args).await?;
            Ok(true)
        },
        CliCommand::Instances(args) => {
            emit_command_header(cli, "instances");
            lifecycle::handle_instances(cli, args).await?;
            Ok(true)
        },
        CliCommand::Up(args) => {
            emit_command_header(cli, "up");
            lifecycle::handle_up(cli, args).await?;
            Ok(true)
        },
        CliCommand::Down(args) => {
            emit_command_header(cli, "down");
            lifecycle::handle_down(cli, args).await?;
            Ok(true)
        },
        CliCommand::Status(args) => {
            emit_command_header(cli, "status");
            lifecycle::handle_status(cli, args).await?;
            Ok(true)
        },
        CliCommand::Logs(args) => {
            emit_command_header(cli, "logs");
            lifecycle::handle_logs(cli, args).await?;
            Ok(true)
        },
        CliCommand::Deploy(args) => {
            emit_command_header(cli, "deploy");
            deploy::handle_deploy(cli, args).await?;
            Ok(true)
        },
        CliCommand::Functions(args) => {
            emit_command_header(cli, "functions");
            functions::handle_functions(cli, args).await?;
            Ok(true)
        },
        _ => Ok(false),
    }
}
