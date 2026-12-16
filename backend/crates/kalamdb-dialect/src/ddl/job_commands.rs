//! Job management SQL commands
//!
//! This module provides SQL command parsing and execution for job management
//! operations like KILL JOB.
//!
//! ## Supported Commands
//!
//! ### KILL JOB
//!
//! Cancels a running job by job_id:
//!
//! ```sql
//! KILL JOB 'flush-messages-123';
//! ```
//!
//! Returns error if:
//! - Job doesn't exist
//! - Job is already completed/failed/cancelled
//!
//! ## Examples
//!
//! ```rust,no_run
//! use kalamdb_dialect::ddl::job_commands::{parse_job_command, JobCommand};
//!
//! // Parse KILL JOB command
//! let cmd = parse_job_command("KILL JOB 'flush-001'").unwrap();
//! match cmd {
//!     JobCommand::Kill { job_id } => {
//!         println!("Cancelling job: {}", job_id);
//!     },
//! }
//! ```

use anyhow::{anyhow, Result};

use crate::parser::utils::sql_tokens::SqlTokens;

/// Job management commands
#[derive(Debug, Clone, PartialEq)]
pub enum JobCommand {
    /// Kill (cancel) a running job
    Kill {
        /// Job ID to cancel
        job_id: String, // TODO: use JobId type?
    },
}

/// Parse a job management command
///
/// # Arguments
///
/// * `sql` - SQL command string (e.g., "KILL JOB 'job-123'")
///
/// # Returns
///
/// Parsed JobCommand or error if invalid syntax
///
/// # Examples
///
/// ```rust,no_run
/// use kalamdb_dialect::ddl::job_commands::parse_job_command;
///
/// let cmd = parse_job_command("KILL JOB 'flush-001'").unwrap();
/// ```
pub fn parse_job_command(sql: &str) -> Result<JobCommand> {
    let tokens = SqlTokens::tokenize(sql).map_err(|e| anyhow!(e))?;

    // KILL JOB 'job_id' | KILL JOB "job_id" | KILL JOB job_id
    let Some(id_at) = tokens.strip_prefix("KILL JOB") else {
        return Err(anyhow!("Unknown job command: {}", sql));
    };
    let job_id = tokens
        .value(id_at)
        .filter(|job_id| !job_id.is_empty())
        .ok_or_else(|| anyhow!("KILL JOB requires a job_id"))?;

    Ok(JobCommand::Kill { job_id })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_kill_job_single_quotes() {
        let cmd = parse_job_command("KILL JOB 'flush-001'").unwrap();
        assert_eq!(
            cmd,
            JobCommand::Kill {
                job_id: "flush-001".to_string(),
            }
        );
    }

    #[test]
    fn test_parse_kill_job_double_quotes() {
        let cmd = parse_job_command("KILL JOB \"flush-001\"").unwrap();
        assert_eq!(
            cmd,
            JobCommand::Kill {
                job_id: "flush-001".to_string(),
            }
        );
    }

    #[test]
    fn test_parse_kill_job_unquoted() {
        let cmd = parse_job_command("KILL JOB flush-001").unwrap();
        assert_eq!(
            cmd,
            JobCommand::Kill {
                job_id: "flush-001".to_string(),
            }
        );
    }

    #[test]
    fn test_parse_kill_job_case_insensitive() {
        let cmd = parse_job_command("kill job 'flush-001'").unwrap();
        assert_eq!(
            cmd,
            JobCommand::Kill {
                job_id: "flush-001".to_string(),
            }
        );
    }

    #[test]
    fn test_parse_kill_job_with_whitespace() {
        let cmd = parse_job_command("  KILL   JOB   'flush-001'  ").unwrap();
        assert_eq!(
            cmd,
            JobCommand::Kill {
                job_id: "flush-001".to_string(),
            }
        );
    }

    #[test]
    fn test_parse_kill_job_with_semicolon() {
        let cmd = parse_job_command("KILL JOB 'flush-001';").unwrap();
        assert_eq!(
            cmd,
            JobCommand::Kill {
                job_id: "flush-001".to_string(),
            }
        );
    }

    #[test]
    fn test_parse_kill_job_empty_id() {
        let result = parse_job_command("KILL JOB");
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("requires a job_id"));
    }

    #[test]
    fn test_parse_kill_job_unterminated_quote() {
        let result = parse_job_command("KILL JOB 'flush-001");
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("Unterminated string"));
    }

    #[test]
    fn test_parse_unknown_command() {
        let result = parse_job_command("CANCEL JOB 'flush-001'");
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("Unknown job command"));
    }
}
