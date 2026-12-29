// Crate-local build script for crates.io packaging.
// Compiles the glibc isoc23 shim on linux-gnu.
//
// Git commit and build time are not rustc-env inputs here. This crate sits
// under the server graph, so a new commit hash would rebuild every dependent
// crate. The server and API crates record that identity instead.

use std::path::{Path, PathBuf};

fn main() {
    println!("cargo:rerun-if-changed=build.rs");

    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap_or_default());
    let repo_root = find_repo_root(&manifest_dir).unwrap_or_else(|| manifest_dir.clone());
    build_isoc23_glibc_shim_if_needed(&manifest_dir, &repo_root);
}

fn build_isoc23_glibc_shim_if_needed(manifest_dir: &Path, repo_root: &Path) {
    let target_os = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let target_env = std::env::var("CARGO_CFG_TARGET_ENV").unwrap_or_default();

    if target_os != "linux" || target_env != "gnu" {
        return;
    }

    let packaged_shim = manifest_dir.join("build").join("isoc23_shim.c");
    let in_tree_shim = repo_root.join("backend").join("build").join("isoc23_shim.c");
    let shim_path = if packaged_shim.exists() {
        packaged_shim
    } else {
        in_tree_shim
    };

    if !shim_path.exists() {
        println!(
            "cargo:warning=Skipping isoc23 glibc shim; source file not found at {}",
            shim_path.display()
        );
        return;
    }

    println!("cargo:rerun-if-changed={}", shim_path.display());
    cc::Build::new().file(&shim_path).compile("kalamdb_isoc23_shim");
}

fn find_repo_root(start: &Path) -> Option<PathBuf> {
    for ancestor in start.ancestors() {
        if ancestor.join("version.toml").exists() || ancestor.join(".git").exists() {
            return Some(ancestor.to_path_buf());
        }
    }
    None
}
