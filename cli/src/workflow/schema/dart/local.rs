//! User-owned Dart mutation builders live outside the replaceable generated directory.

use std::{
    collections::HashSet,
    fs::{self, OpenOptions},
    io::{self, Write},
    path::Path,
};

use super::DartContext;
use crate::{
    error::{CLIError, Result},
    workflow::project::templates::render_schema_gen_file,
};

const STUB_TEMPLATE: &str = "lib/kalam_local/function.dart";

pub(super) enum Mode {
    Render,
    Write,
    Check,
}

/// The default lib/generated/kalam.dart and lib/kalam_local/ are siblings.
/// Custom outputs get an adjacent directory named after their file stem.
pub(super) fn prepare(context: &mut DartContext, output: &Path, mode: Mode) -> Result<()> {
    let parent = output.parent().unwrap_or(Path::new(""));
    let generated = parent.ends_with("generated");
    let root = if generated {
        parent.parent().unwrap_or(parent)
    } else {
        parent
    };
    let filename = output.file_name().and_then(|name| name.to_str()).ok_or_else(|| {
        CLIError::ConfigurationError("Dart output must have a UTF-8 filename".into())
    })?;
    let stem = filename.strip_suffix(".dart").unwrap_or(filename);
    // Encode path components as Dart import URIs, including custom output names.
    let uri = |name: &str| -> String {
        name.bytes()
            .map(|c| {
                if c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.') {
                    (c as char).to_string()
                } else {
                    format!("%{c:02X}")
                }
            })
            .collect()
    };
    let filename_uri = uri(filename);
    let stem_uri = uri(stem);
    let mut seen = HashSet::new();
    for method in context.namespaces.iter_mut().flat_map(|ns| &mut ns.procedures) {
        if method.queue_version.is_none() {
            continue;
        }
        let relative = format!("{stem}_local/{}", method.local_path);
        if !seen.insert(relative.clone()) {
            return Err(CLIError::ConfigurationError(format!(
                "multiple Dart local functions resolve to {relative}"
            )));
        }
        let prefix = if generated { "../" } else { "" };
        method.local_path = format!("{prefix}{stem_uri}_local/{}", method.local_path);
        method.schema_path = if generated {
            format!("../../generated/{filename_uri}")
        } else {
            format!("../../{filename_uri}")
        };
        let path = root.join(&relative);
        if matches!(mode, Mode::Render) {
            continue;
        }
        if matches!(mode, Mode::Check) {
            if !path.is_file() {
                return Err(CLIError::ConfigurationError(format!(
                    "schema gen --check failed: missing Dart local function '{}'",
                    path.display()
                )));
            }
            continue;
        }
        let source = render_schema_gen_file("dart", STUB_TEMPLATE, method)?;
        let write = || -> io::Result<()> {
            fs::create_dir_all(path.parent().unwrap())?;
            // Another generator may have created this file concurrently.
            match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(mut file) => file.write_all(source.as_bytes()),
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists && path.is_file() => Ok(()),
                Err(err) => Err(err),
            }
        };
        write().map_err(|err| {
            CLIError::FileError(format!(
                "failed to scaffold Dart local function '{}': {err}",
                path.display()
            ))
        })?;
    }
    Ok(())
}
