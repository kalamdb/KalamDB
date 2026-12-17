pub mod runtime;

// Re-export version constants for convenient access
pub use runtime::{
    build_date, git_branch, git_commit_hash, install_build_stamp, BuildStamp, SERVER_VERSION,
};
