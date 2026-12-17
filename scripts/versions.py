#!/usr/bin/env python3

from __future__ import annotations

import argparse
import difflib
import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import tomllib


ROOT = Path(__file__).resolve().parents[1]
VERSIONS_PATH = ROOT / "versions.json"
PROTOCOL = "v1"
DEV_CHANNEL_CORE = "main"
DEV_CHANNEL_STABILITY = "dev"

DOCS_VERSIONED_SECTIONS: dict[str, dict[str, Any]] = {
    "server": {
        "folder_name": "server",
        "root_href": "/docs/server",
        "current_core_component": "server",
        "archived": (
            {"slug": "0-4-2-rc-3", "label": "0.4.2-rc.3"},
            {"slug": "0-4-1-beta", "label": "0.4.1-beta"},
        ),
    },
    "pg-extension": {
        "folder_name": "pg-kalam",
        "legacy_folder_name": "postgres-extension",
        "root_href": "/docs/pg-kalam",
        "legacy_root_hrefs": ("/docs/postgres-extension",),
        "current_core_component": "pg_extension",
        "archived": (
            {"slug": "0-4-2-rc-3", "label": "0.4.2-rc.3"},
        ),
    },
    "typescript-sdk": {
        "folder_name": "ts-sdk",
        "root_href": "/docs/ts-sdk",
        "legacy_root_hrefs": ("/docs/sdk/typescript",),
        "legacy_sdk_child_name": "typescript",
        "current_packages": (
            {"source_group": "typescript", "package_name": "@kalamdb/client"},
            {"source_group": "typescript", "package_name": "@kalamdb/consumer"},
            {"source_group": "typescript", "package_name": "@kalamdb/orm"},
            {"source_group": "typescript", "package_name": "@kalamdb/react"},
        ),
        "archived": (
            {"slug": "0-4-2-rc-1", "label": "0.4.2-rc.1"},
            {"slug": "0-4-1-beta", "label": "0.4.1-beta"},
            {"slug": "0-4-x", "label": "0.4.x"},
        ),
    },
    "dart-sdk": {
        "folder_name": "dart-sdk",
        "root_href": "/docs/dart-sdk",
        "legacy_root_hrefs": ("/docs/sdk/dart",),
        "legacy_sdk_child_name": "dart",
        "current_packages": (
            {"source_group": "dart", "package_name": "kalam_link"},
        ),
        "archived": (
            {"slug": "0-4-1-beta-2", "label": "0.4.1-beta.2"},
        ),
    },
    "rust-sdk": {
        "folder_name": "rust-sdk",
        "root_href": "/docs/rust-sdk",
        "legacy_root_hrefs": ("/docs/sdk/rust",),
        "legacy_sdk_child_name": "rust",
        "current_packages": (
            {"source_group": "rust", "package_name": "kalam-client"},
        ),
        "archived": (),
    },
}

DOCS_COMPATIBILITY_MATRIX: tuple[dict[str, Any], ...] = (
    {
        "sections": {
            "server": "0-4-2-rc-3",
            "pg-extension": "0-4-2-rc-3",
            "typescript-sdk": "0-4-2-rc-1",
            "dart-sdk": "0-4-1-beta-2",
        },
        "rust_sdk": "0-5-2-rc-2",
        "notes": "Recommended release-candidate pairing for 0.4.2 testing.",
    },
    {
        "sections": {
            "server": "0-4-1-beta",
            "pg-extension": None,
            "typescript-sdk": "0-4-1-beta",
            "dart-sdk": "0-4-1-beta-2",
        },
        "rust_sdk": "0-4-2-rc-3",
        "notes": "Use for older beta applications that are not ready to move to 0.4.2 release candidates.",
    },
)

WORKSPACE_CARGO = ROOT / "Cargo.toml"
BACKEND_CARGO = ROOT / "backend" / "Cargo.toml"
CLI_CARGO = ROOT / "cli" / "Cargo.toml"
CLI_NPM_PACKAGE = ROOT / "link" / "sdks" / "typescript" / "cli" / "package.json"
PG_CARGO = ROOT / "pg" / "Cargo.toml"
RUST_SDK_DIR = ROOT / "link" / "sdks" / "rust"
RUST_SDK_CARGO = ROOT / "link" / "sdks" / "rust" / "Cargo.toml"
PYTHON_PYPROJECT = ROOT / "link" / "sdks" / "python" / "pyproject.toml"
PYTHON_CARGO = ROOT / "link" / "sdks" / "python" / "Cargo.toml"
DART_LINK_PUBSPEC = ROOT / "link" / "sdks" / "dart" / "link" / "pubspec.yaml"
DART_SYNC_PUBSPEC = ROOT / "link" / "sdks" / "dart" / "sync" / "pubspec.yaml"
DART_GENERATOR_PUBSPEC = ROOT / "link" / "sdks" / "dart" / "generator" / "pubspec.yaml"
TS_CLIENT_PACKAGE = ROOT / "link" / "sdks" / "typescript" / "client" / "package.json"
TS_CONSUMER_PACKAGE = ROOT / "link" / "sdks" / "typescript" / "consumer" / "package.json"
TS_ORM_PACKAGE = ROOT / "link" / "sdks" / "typescript" / "orm" / "package.json"
TS_REACT_PACKAGE = ROOT / "link" / "sdks" / "typescript" / "react" / "package.json"

WORKSPACE_VERSION_PATTERNS = (
    re.compile(r"(?m)^\s*version\.workspace\s*=\s*true\s*$"),
    re.compile(r"(?m)^\s*version\s*=\s*\{\s*workspace\s*=\s*true\s*\}\s*$"),
)


class VersionError(RuntimeError):
    pass


def load_toml(path: Path) -> dict[str, Any]:
    return tomllib.loads(path.read_text(encoding="utf-8"))


def load_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.write_text(f"{json.dumps(payload, indent=2)}\n", encoding="utf-8")


def read_pubspec_name_and_version(path: Path) -> tuple[str, str]:
    name = None
    version = None
    for line in path.read_text(encoding="utf-8").splitlines():
        if name is None:
            match = re.match(r"^name:\s*(.+?)\s*$", line)
            if match:
                name = match.group(1)
                continue
        if version is None:
            match = re.match(r"^version:\s*(.+?)\s*$", line)
            if match:
                version = match.group(1)
                continue

    if not name or not version:
        raise VersionError(f"Failed to read name/version from {path.relative_to(ROOT)}")

    return name, version


def is_workspace_version_manifest(path: Path) -> bool:
    text = path.read_text(encoding="utf-8")
    return any(pattern.search(text) for pattern in WORKSPACE_VERSION_PATTERNS)


def require_workspace_version(path: Path) -> None:
    if not is_workspace_version_manifest(path):
        raise VersionError(
            f"{path.relative_to(ROOT)} must inherit its version from the workspace root"
        )


def version_stability(version: str) -> str:
    if version == DEV_CHANNEL_CORE:
        return DEV_CHANNEL_STABILITY
    if "-" not in version:
        return "stable"

    prerelease = version.split("-", 1)[1]
    label = prerelease.split(".", 1)[0].lower()
    label = re.sub(r"\d+$", "", label)
    if label.startswith("alpha"):
        return "alpha"
    if label.startswith("beta"):
        return "beta"
    if label.startswith("rc"):
        return "rc"
    return label or "pre-release"


def compatible_core_track(core_version: str) -> str:
    major, minor, _patch = numeric_version(core_version)
    return f"{major}.{minor}.x"


def numeric_version(version: str) -> tuple[int, int, int]:
    core = version.split("-", 1)[0].split("+", 1)[0]
    parts = core.split(".")
    if len(parts) != 3 or any(not part.isdigit() for part in parts):
        raise VersionError(f"Unsupported version format: {version}")
    return int(parts[0]), int(parts[1]), int(parts[2])


def release_bump(previous: str, current: str) -> str:
    """Classify a server release relative to the previous server version."""
    if previous == current:
        return "same"
    old = numeric_version(previous)
    new = numeric_version(current)
    if new[0] != old[0]:
        return "major"
    if new[1] != old[1]:
        return "minor"
    return "patch"


def sdk_versions_follow_server(server_version: str, sdk_versions: list[str]) -> bool:
    """SDK packages move only forward onto a new server major version."""
    server_major = numeric_version(server_version)[0]
    return any(numeric_version(version)[0] < server_major for version in sdk_versions)


def get_workspace_version() -> str:
    cargo = load_toml(WORKSPACE_CARGO)
    try:
        return cargo["workspace"]["package"]["version"]
    except KeyError as error:
        raise VersionError("Missing [workspace.package].version in Cargo.toml") from error


def get_cargo_package(path: Path) -> dict[str, Any]:
    cargo = load_toml(path)
    try:
        package = dict(cargo["package"])
    except KeyError as error:
        raise VersionError(f"Missing [package] section in {path.relative_to(ROOT)}") from error

    version = package.get("version")
    if isinstance(version, dict) and version.get("workspace") is True:
        package["version"] = get_workspace_version()

    return package


def get_package_json(path: Path) -> dict[str, Any]:
    return load_json(path)


def get_python_package() -> dict[str, str]:
    pyproject = load_toml(PYTHON_PYPROJECT)
    try:
        project = pyproject["project"]
        return {
            "name": project["name"],
            "version": project["version"],
        }
    except KeyError as error:
        raise VersionError(
            f"Missing [project].name/version in {PYTHON_PYPROJECT.relative_to(ROOT)}"
        ) from error


def filter_internal_dependencies(package_data: dict[str, Any]) -> dict[str, str]:
    dependencies: dict[str, str] = {}
    for section in ("dependencies", "peerDependencies"):
        for name, version in package_data.get(section, {}).items():
            if name.startswith("@kalamdb/"):
                dependencies[name] = version
    return dependencies


def resolve_shared_typescript_version(packages: dict[str, dict[str, Any]]) -> str:
    versions = {name: package["version"] for name, package in packages.items()}
    unique_versions = set(versions.values())
    if len(unique_versions) != 1:
        formatted = ", ".join(
            f"{name}={version}" for name, version in sorted(versions.items())
        )
        raise VersionError(
            "All TypeScript SDK packages must use the same version. "
            f"Found: {formatted}"
        )
    return next(iter(unique_versions))


PACKAGE_MANAGED_KEYS = {
    "version",
    "published",
    "compatible_core",
    "protocol",
    "depends_on",
}


def existing_package_entry(
    existing: dict[str, Any] | None, group: str, name: str
) -> dict[str, Any]:
    record = ((existing or {}).get("packages") or {}).get(group) or {}
    if not isinstance(record, dict):
        return {}
    entry = record.get(name) or {}
    return entry if isinstance(entry, dict) else {}


def package_published(
    existing: dict[str, Any] | None, group: str, name: str, current: str
) -> str:
    """Keep the last published version when syncing in-repo package files."""
    entry = existing_package_entry(existing, group, name)
    for key in ("published", "version"):
        value = entry.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return current


def extra_package_fields(
    existing: dict[str, Any] | None, group: str, name: str
) -> dict[str, Any]:
    entry = existing_package_entry(existing, group, name)
    return {key: value for key, value in entry.items() if key not in PACKAGE_MANAGED_KEYS}


def build_package_entry(
    existing: dict[str, Any] | None,
    group: str,
    name: str,
    version: str,
    compatible_core: str,
    depends_on: dict[str, str] | None = None,
) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "version": version,
        "published": package_published(existing, group, name, version),
        "compatible_core": compatible_core,
        "protocol": PROTOCOL,
    }
    entry.update(extra_package_fields(existing, group, name))
    if depends_on:
        entry["depends_on"] = depends_on
    return entry


def build_docs_manifest() -> dict[str, Any]:
    sections: dict[str, Any] = {}

    for section_id, section in DOCS_VERSIONED_SECTIONS.items():
        rendered_section: dict[str, Any] = {
            "folder_name": section["folder_name"],
            "root_href": section["root_href"],
            "archived": [dict(entry) for entry in section["archived"]],
        }

        if "legacy_folder_name" in section:
            rendered_section["legacy_folder_name"] = section["legacy_folder_name"]

        if "legacy_root_hrefs" in section:
            rendered_section["legacy_root_hrefs"] = list(section["legacy_root_hrefs"])

        if "legacy_sdk_child_name" in section:
            rendered_section["legacy_sdk_child_name"] = section["legacy_sdk_child_name"]

        if "current_core_component" in section:
            rendered_section["current_core_component"] = section["current_core_component"]

        if "current_packages" in section:
            rendered_section["current_packages"] = [
                dict(entry) for entry in section["current_packages"]
            ]

        sections[section_id] = rendered_section

    return {
        "versioning": {
            "sections": sections,
            "compatibility_matrix": [
                {
                    "sections": dict(row["sections"]),
                    "rust_sdk": row["rust_sdk"],
                    "notes": row["notes"],
                }
                for row in DOCS_COMPATIBILITY_MATRIX
            ],
        }
    }


def append_archived_release(existing: dict[str, Any] | None, current_core_version: str) -> list[dict[str, Any]]:
    archived = list(existing.get("archived", [])) if existing else []
    previous_latest = (existing or {}).get("channels", {}).get("latest", {})
    previous_core = previous_latest.get("core")
    if not previous_core or previous_core == current_core_version:
        return archived

    if any(entry.get("core") == previous_core for entry in archived):
        return archived

    archived.append(
        {
            "core": previous_core,
            "protocol": previous_latest.get("protocol", PROTOCOL),
            "released_at": datetime.now(timezone.utc).date().isoformat(),
            "stability": previous_latest.get("stability", version_stability(previous_core)),
        }
    )
    return archived


def build_versions_manifest(existing: dict[str, Any] | None) -> dict[str, Any]:
    require_workspace_version(BACKEND_CARGO)
    require_workspace_version(CLI_CARGO)
    require_workspace_version(PG_CARGO)

    core_version = get_workspace_version()
    core_stability = version_stability(core_version)

    rust_sdk_package = get_cargo_package(RUST_SDK_CARGO)
    python_package = get_python_package()
    python_native_package = get_cargo_package(PYTHON_CARGO)
    if python_native_package.get("version") != python_package["version"]:
        raise VersionError(
            "link/sdks/python/Cargo.toml and link/sdks/python/pyproject.toml must use the same version"
        )

    dart_packages = dict(
        read_pubspec_name_and_version(path)
        for path in (
            DART_LINK_PUBSPEC,
            DART_SYNC_PUBSPEC,
            DART_GENERATOR_PUBSPEC,
        )
    )
    cli_npm_package = get_package_json(CLI_NPM_PACKAGE)
    if (
        version_stability(core_version) == "stable"
        and cli_npm_package.get("version") != core_version
    ):
        raise VersionError(
            "link/sdks/typescript/cli/package.json must use the same version as the workspace root"
        )

    ts_client = get_package_json(TS_CLIENT_PACKAGE)
    ts_consumer = get_package_json(TS_CONSUMER_PACKAGE)
    ts_orm = get_package_json(TS_ORM_PACKAGE)
    ts_react = get_package_json(TS_REACT_PACKAGE)
    typescript_packages = {
        ts_client["name"]: ts_client,
        ts_consumer["name"]: ts_consumer,
        ts_orm["name"]: ts_orm,
        ts_react["name"]: ts_react,
    }
    shared_typescript_version = resolve_shared_typescript_version(typescript_packages)

    return {
        "schema_version": 1,
        "channels": {
            "latest": {
                "core": core_version,
                "protocol": PROTOCOL,
                "stability": core_stability,
            },
            "dev": {
                "core": DEV_CHANNEL_CORE,
                "protocol": PROTOCOL,
                "stability": DEV_CHANNEL_STABILITY,
            },
        },
        "docs": build_docs_manifest(),
        "archived": append_archived_release(existing, core_version),
        "packages": {
            "core_components": {
                "server": build_package_entry(
                    existing, "core_components", "server", core_version, core_version
                ),
                "cli": build_package_entry(
                    existing, "core_components", "cli", core_version, core_version
                ),
                "pg_extension": build_package_entry(
                    existing, "core_components", "pg_extension", core_version, core_version
                ),
            },
            "typescript": {
                ts_client["name"]: build_package_entry(
                    existing,
                    "typescript",
                    ts_client["name"],
                    shared_typescript_version,
                    compatible_core_track(shared_typescript_version),
                ),
                ts_orm["name"]: build_package_entry(
                    existing,
                    "typescript",
                    ts_orm["name"],
                    shared_typescript_version,
                    compatible_core_track(shared_typescript_version),
                    filter_internal_dependencies(ts_orm),
                ),
                ts_consumer["name"]: build_package_entry(
                    existing,
                    "typescript",
                    ts_consumer["name"],
                    shared_typescript_version,
                    compatible_core_track(shared_typescript_version),
                    filter_internal_dependencies(ts_consumer),
                ),
                ts_react["name"]: build_package_entry(
                    existing,
                    "typescript",
                    ts_react["name"],
                    shared_typescript_version,
                    compatible_core_track(shared_typescript_version),
                    filter_internal_dependencies(ts_react),
                ),
            },
            "python": {
                python_package["name"]: build_package_entry(
                    existing,
                    "python",
                    python_package["name"],
                    python_package["version"],
                    compatible_core_track(python_package["version"]),
                )
            },
            "npm": {
                cli_npm_package["name"]: build_package_entry(
                    existing,
                    "npm",
                    cli_npm_package["name"],
                    cli_npm_package["version"],
                    core_version,
                )
            },
            "rust": {
                rust_sdk_package["name"]: build_package_entry(
                    existing,
                    "rust",
                    rust_sdk_package["name"],
                    rust_sdk_package["version"],
                    rust_sdk_package["version"],
                )
            },
            "dart": {
                name: build_package_entry(
                    existing, "dart", name, version, compatible_core_track(version)
                )
                for name, version in dart_packages.items()
            },
        },
    }


def load_existing_versions() -> dict[str, Any] | None:
    if not VERSIONS_PATH.exists():
        return None
    return load_json(VERSIONS_PATH)


def manifest_as_text(manifest: dict[str, Any]) -> str:
    return f"{json.dumps(manifest, indent=2)}\n"


def ensure_manifest_matches() -> int:
    existing = load_existing_versions()
    if existing is None:
        print("versions.json is missing. Run: python3 scripts/versions.py sync --write", file=sys.stderr)
        return 1

    expected = build_versions_manifest(existing)
    if existing == expected:
        print("versions.json is in sync")
        return 0

    diff = "".join(
        difflib.unified_diff(
            manifest_as_text(existing).splitlines(keepends=True),
            manifest_as_text(expected).splitlines(keepends=True),
            fromfile="versions.json",
            tofile="expected",
        )
    )
    print(diff, file=sys.stderr)
    print("Run: python3 scripts/versions.py sync --write", file=sys.stderr)
    return 1


def sync_manifest(write: bool) -> int:
    expected = build_versions_manifest(load_existing_versions())
    if write:
        write_json(VERSIONS_PATH, expected)
        print(f"Wrote {VERSIONS_PATH.relative_to(ROOT)}")
    else:
        sys.stdout.write(manifest_as_text(expected))
    return 0


def package_version_fields(manifest: dict[str, Any], group: str, name: str | None = None) -> tuple[str, str]:
    packages = manifest["packages"][group]
    entry = packages[name] if name else next(iter(packages.values()))
    version = entry["version"]
    published = entry.get("published") or version
    return version, published


def github_outputs(repository: str | None) -> dict[str, str]:
    manifest = build_versions_manifest(load_existing_versions())
    core_version = manifest["channels"]["latest"]["core"]
    release_tag = f"v{core_version}"
    typescript_version, typescript_published = package_version_fields(
        manifest, "typescript", "@kalamdb/client"
    )
    dart_version, dart_published = package_version_fields(manifest, "dart")
    python_version, python_published = package_version_fields(manifest, "python")
    npm_cli_version, npm_cli_published = package_version_fields(manifest, "npm", "@kalamdb/cli")
    rust_sdk_version, rust_sdk_published = package_version_fields(manifest, "rust")
    outputs = {
        "core_version": core_version,
        "root_version": core_version,
        "version": core_version,
        "release_tag": release_tag,
        "tag": release_tag,
        "pre_release": str(version_stability(core_version) != "stable").lower(),
        "core_stability": manifest["channels"]["latest"]["stability"],
        "typescript_version": typescript_version,
        "typescript_published": typescript_published,
        "dart_version": dart_version,
        "dart_published": dart_published,
        "python_version": python_version,
        "python_published": python_published,
        "npm_cli_version": npm_cli_version,
        "npm_cli_published": npm_cli_published,
        "rust_sdk_version": rust_sdk_version,
        "rust_sdk_published": rust_sdk_published,
        "release_server_asset_name": f"kalamdb-server-{core_version}-linux-x86_64.tar.gz",
    }
    if repository:
        outputs["release_server_asset_url"] = (
            f"https://github.com/{repository}/releases/download/{release_tag}/{outputs['release_server_asset_name']}"
        )
    return outputs


def mark_published(group: str, names: list[str], version: str | None, write: bool) -> int:
    existing = load_existing_versions()
    if existing is None:
        print("versions.json is missing. Run: python3 scripts/versions.py sync --write", file=sys.stderr)
        return 1

    packages = existing.get("packages") or {}
    group_packages = packages.get(group)
    if not isinstance(group_packages, dict):
        print(f"unknown package group: {group}", file=sys.stderr)
        return 1

    selected = names or list(group_packages.keys())
    for name in selected:
        entry = group_packages.get(name)
        if not isinstance(entry, dict):
            print(f"unknown package: {group}/{name}", file=sys.stderr)
            return 1
        published = version or entry.get("version")
        if not isinstance(published, str) or not published.strip():
            print(f"missing version for {group}/{name}", file=sys.stderr)
            return 1
        entry["published"] = published.strip()

    if write:
        write_json(VERSIONS_PATH, existing)
        print(f"Wrote {VERSIONS_PATH.relative_to(ROOT)}")
    else:
        sys.stdout.write(manifest_as_text(existing))
    return 0


def sdk_package_versions() -> list[str]:
    rust_version = get_cargo_package(RUST_SDK_CARGO)["version"]
    python_version = get_python_package()["version"]
    dart_link_version = read_pubspec_name_and_version(DART_LINK_PUBSPEC)[1]
    typescript_version = get_package_json(TS_CLIENT_PACKAGE)["version"]
    return [rust_version, python_version, dart_link_version, typescript_version]


def release_sync_plan() -> int:
    """Tell sync-versions.sh whether this server release moves SDK packages."""
    server = get_workspace_version()
    existing = load_existing_versions() or {}
    previous = ((existing.get("channels") or {}).get("latest") or {}).get("core") or server
    if not isinstance(previous, str):
        previous = server
    update_sdks = sdk_versions_follow_server(server, sdk_package_versions())
    sys.stdout.write(
        "\n".join(
            [
                f"server={server}",
                f"previous={previous}",
                f"bump={release_bump(previous, server)}",
                f"update_sdks={'true' if update_sdks else 'false'}",
            ]
        )
        + "\n"
    )
    return 0


def emit_github_outputs(output_path: Path | None, repository: str | None) -> int:
    outputs = github_outputs(repository)
    lines = [f"{key}={value}" for key, value in outputs.items()]
    rendered = "\n".join(lines) + "\n"

    if output_path is None:
        sys.stdout.write(rendered)
        return 0

    with output_path.open("a", encoding="utf-8") as handle:
        handle.write(rendered)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Manage the root versions.json manifest")
    subparsers = parser.add_subparsers(dest="command", required=True)

    verify_parser = subparsers.add_parser("verify", help="Fail if versions.json is out of sync")
    verify_parser.set_defaults(func=lambda args: ensure_manifest_matches())

    plan_parser = subparsers.add_parser(
        "release-sync-plan",
        help="Report whether a server release should move SDK package versions",
    )
    plan_parser.set_defaults(func=lambda args: release_sync_plan())

    sync_parser = subparsers.add_parser("sync", help="Regenerate versions.json")
    sync_parser.add_argument("--write", action="store_true", help="Write the generated manifest to versions.json")
    sync_parser.set_defaults(func=lambda args: sync_manifest(args.write))

    outputs_parser = subparsers.add_parser("github-outputs", help="Emit GitHub Actions outputs")
    outputs_parser.add_argument(
        "--github-output",
        type=Path,
        default=Path(os.environ["GITHUB_OUTPUT"]) if "GITHUB_OUTPUT" in os.environ else None,
        help="Path to the GitHub Actions output file",
    )
    outputs_parser.add_argument(
        "--repository",
        default=os.environ.get("GITHUB_REPOSITORY"),
        help="GitHub owner/repo used to derive release URLs",
    )
    outputs_parser.set_defaults(
        func=lambda args: emit_github_outputs(args.github_output, args.repository)
    )

    mark_parser = subparsers.add_parser(
        "mark-published",
        help="Set package published versions after a successful registry publish",
    )
    mark_parser.add_argument("--group", required=True, help="Package group in versions.json")
    mark_parser.add_argument(
        "--package",
        action="append",
        default=[],
        help="Package name to mark; omit to mark every package in the group",
    )
    mark_parser.add_argument(
        "--version",
        help="Published version to record; defaults to each package's in-repo version",
    )
    mark_parser.add_argument("--write", action="store_true", help="Write the updated manifest")
    mark_parser.set_defaults(
        func=lambda args: mark_published(args.group, args.package, args.version, args.write)
    )

    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    try:
        return args.func(args)
    except VersionError as error:
        print(f"version sync error: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
