#!/usr/bin/env bash
# The workspace-e2e nextest command must target the address cluster.sh binds.
# Nodes listen on 127.0.0.1:2901-2903. The e2e crate does not load cli/.env and
# otherwise defaults to http://127.0.0.1:2900.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cluster_sh="$script_dir/cluster.sh"

python3 - "$cluster_sh" <<'PY'
import sys
from pathlib import Path

text = Path(sys.argv[1]).read_text()
start = text.find("run_workspace_nextest_e2e() {")
if start < 0:
    raise SystemExit("missing run_workspace_nextest_e2e")

lines = text[start:].splitlines()
function = [lines[0]]
for line in lines[1:]:
    function.append(line)
    if line == "}":
        break
else:
    raise SystemExit("unterminated run_workspace_nextest_e2e")

logical = []
buffer = ""
for line in function:
    stripped = line.strip()
    if not stripped or stripped.startswith("#"):
        continue
    if buffer:
        buffer += " "
    buffer += stripped[:-1].rstrip() if stripped.endswith("\\") else stripped
    if stripped.endswith("\\"):
        continue
    logical.append(buffer)
    buffer = ""
if buffer:
    logical.append(buffer)

nextest = [line for line in logical if "cargo nextest run -p kalam-cli-e2e" in line]
if len(nextest) != 1:
    raise SystemExit(f"expected one nextest invocation, found {len(nextest)}")

command = nextest[0]
required = [
    'KALAMDB_SERVER_TYPE="cluster"',
    'KALAMDB_SERVER_URL="http://127.0.0.1:$NODE1_HTTP"',
    'KALAMDB_CLUSTER_URLS="$CLUSTER_URLS"',
    'KALAMDB_ROOT_PASSWORD="$ROOT_PASSWORD"',
    'KALAMDB_ADMIN_PASSWORD="$ADMIN_PASSWORD"',
]
missing = [item for item in required if item not in command]
if missing:
    raise SystemExit("workspace-e2e nextest is missing: " + ", ".join(missing))

if "NODE1_HTTP=2901" not in text:
    raise SystemExit("NODE1_HTTP is not 2901")
if 'host = "127.0.0.1"' not in text:
    raise SystemExit("cluster test server must stay bound to 127.0.0.1")

print("workspace-e2e nextest targets the bound cluster address")
PY
