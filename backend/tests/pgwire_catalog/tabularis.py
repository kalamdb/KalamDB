"""Run Tabularis's own SQL against a temporary, loopback-only KalamDB.

From backend/ after cargo build -p kalamdb-server:
    python3 tests/pgwire_catalog/tabularis.py --mcp
Requires the installed Tabularis PostgreSQL plugin (tested with 1.0.0-rc.17).
Use --plugin PATH for a standalone driver, omit --mcp to skip the macOS app.
No saved connections or running server are used.
"""
import argparse
import json
import os
from pathlib import Path
import secrets
import select
import shutil
import socket
import subprocess
import tempfile
import time
import uuid
from contextlib import contextmanager

PROFILE = Path("Library/Application Support/tabularis")
DRIVER = Path("plugins/drivers/postgresql")
SERVER = Path(__file__).resolve().parents[3] / "target/debug/kalamdb-server"
APP = "/Applications/tabularis.app/Contents/MacOS/tabularis"


@contextmanager
def process(command, home, *, stdout=subprocess.PIPE, **extra):
    env = dict(PATH=os.environ["PATH"], HOME=str(home), TMPDIR=str(home),
               USER=os.environ.get("USER", "test"), **extra)
    child = subprocess.Popen(command, cwd=home, env=env, stdin=subprocess.PIPE,
                             stdout=stdout, stderr=subprocess.DEVNULL, text=True)
    try:
        yield child
    finally:
        child.stdin.close()
        child.terminate()
        try:
            child.wait(timeout=8)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()
        if child.stdout:
            child.stdout.close()


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextmanager
def server(binary, home):
    pg, http = port(), port()
    while http == pg:
        http = port()
    password = secrets.token_hex(24)
    (home / "server.toml").write_text(f"""[server]
host="127.0.0.1"
port={http}
[postgres_wire]
enabled=true
host="127.0.0.1"
port={pg}
tls_enabled=false
[storage]
data_path="data"
[limits]
[logging]
[performance]
""")
    with process([binary, "server.toml"], home, stdout=subprocess.DEVNULL, KALAMDB_ROOT_PASSWORD=password,
                 KALAMDB_JWT_SECRET=secrets.token_hex(48)) as db:
        for _ in range(200):
            if db.poll() is not None:
                raise RuntimeError("Temporary KalamDB failed to start")
            try:
                with socket.create_connection(("127.0.0.1", pg), timeout=0.3):
                    break
            except OSError:
                time.sleep(0.2)
        else:
            raise TimeoutError("Waiting for PGWire")
        yield dict(driver="postgresql", host="127.0.0.1", port=pg, database="kalam",
                   username="root", password=password, ssl_mode="disable", ssh_enabled=False,
                   ssm_enabled=False, k8s_enabled=False, save_in_keychain=False)


class Rpc:
    def __init__(self, child, params):
        self.child = child
        self.params = params
        self.calls = 0
        self.methods = set()

    def call(self, method, params, *, expected_error=None, notify=False):
        self.calls += 1
        self.methods.add(method)
        req = dict(jsonrpc="2.0", method=method, params=params)
        if not notify:
            req["id"] = self.calls
        self.child.stdin.write(json.dumps(req) + "\n")
        self.child.stdin.flush()
        if notify:
            return
        while select.select([self.child.stdout], [], [], 30)[0]:
            line = self.child.stdout.readline()
            if not line:
                raise RuntimeError(f"{method} closed the connection")
            try:
                response = json.loads(line)
            except ValueError:
                continue
            if response.get("id") != self.calls:
                continue
            error = response.get("error", {}).get("message")
            if error != expected_error:
                message = (error or "expected an error").replace(self.params["password"], "***")
                raise AssertionError(f"{method} failed with {message}")
            return response.get("result")
        raise TimeoutError(method)

    def driver(self, method, *, expected_error=None, **opts):
        params = dict(params=self.params, schema="masky", table="probe",
                      page=1, limit=50, view_name="probe_view", routine_name="ping")
        if method == "read_rows":
            params["query"] = "SELECT id, label FROM masky.probe ORDER BY id"
        params.update(opts)
        return self.call(method, params, expected_error=expected_error)


def names(objects):
    return [obj["name"] for obj in objects]


def check_driver(rpc):
    run = rpc.driver
    run("test_connection")
    assert "kalam" in run("get_databases")
    run("execute_query", schema=None, query="CREATE SCHEMA masky")
    for sql in [
        "CREATE SHARED TABLE masky.probe (id BIGINT PRIMARY KEY, label TEXT)",
        "CREATE TABLE masky.personal (id BIGINT PRIMARY KEY, body TEXT) WITH (TYPE = 'USER')",
        "CREATE SHARED TABLE masky.compound (a BIGINT, b BIGINT, PRIMARY KEY (a,b))",
        "CREATE SHARED TABLE masky.typed (id BIGINT PRIMARY KEY, title TEXT NOT NULL, "
        "enabled BOOLEAN, created TIMESTAMP, json_data JSON, price DOUBLE)",
        "CREATE OR REPLACE FUNCTION masky.ping(label TEXT) RETURNS TEXT",
        "INSERT INTO masky.probe (id, label) VALUES (1, 'local-only')",
    ]:
        run("execute_query", query=sql)

    for _ in range(2):
        result = run("execute_query", session_id="editor", query=(
            "SELECT label, current_setting('search_path'), quote_ident('a\"b') FROM probe"))
        label, path, quoted = result["result"]["rows"][0]
        assert (label, quoted) == ("local-only", '"a""b"') and path.startswith("masky, ")
        assert path.count("masky") == 1
        result = run("execute_read_only_query", query=(
            "SELECT label, current_setting('transaction_read_only') FROM probe"))
        assert result["rows"] == [["local-only", "on"]]
    run("execute_read_only_query", query="UPDATE masky.probe SET label='forbidden' WHERE id=1",
        expected_error="ERROR: cannot execute this statement in a read-only transaction")
    assert run("execute_read_only_query", query="SELECT label FROM probe")["rows"] == [["local-only"]]
    quoted = run("execute_query", session_id="editor", query=(
        "SELECT quote_ident(NULL::text) AS blank, pg_catalog.quote_ident('select') AS keyword, "
        "quote_ident('schema.tbl') AS one_name"))
    assert quoted["result"]["rows"] == [[None, '"select"', '"schema.tbl"']]
    counts = run("execute_query", session_id="editor", query=(
        "SELECT (SELECT count(*) FROM pg_prepared_statements WHERE NOT from_sql) AS prepared_count, "
        "(SELECT count(*) FROM pg_locks) AS lock_count"))["result"]["rows"][0]
    assert counts[0] >= 1 and counts[1] == 0
    batch = run("execute_query_batch", session_id="editor", queries=["SELECT 1", "SELECT 2"])
    assert [item["result"]["rows"] for item in batch["results"]] == [[[1]], [[2]]]
    print("PASS editor, protected queries, batch execution", flush=True)

    assert "masky" in run("get_schemas")
    tables = {"probe", "personal", "compound", "typed"}
    assert set(names(run("get_tables"))) == tables
    assert set(names(run("get_schema_snapshot"))) == tables
    columns = run("get_all_columns_batch", tables=sorted(tables))
    for table in sorted(tables):
        cols = run("get_columns", table=table)
        assert names(cols) == names(columns[table])
        keys = ["a", "b"] if table == "compound" else ["id"]
        assert [c["name"] for c in cols if c["is_pk"]] == keys
        assert [i["column_name"] for i in run("get_indexes", table=table)
                if i["is_primary"]] == keys
        ddl = run("get_table_ddl", table=table)
        assert "PRIMARY KEY" in ddl and all(f'"{c}"' in ddl for c in names(cols))
    assert names(columns["typed"]) == ["id", "title", "enabled", "created", "json_data", "price"]
    assert not run("get_foreign_keys") and not run("get_all_foreign_keys_batch")
    assert "ping" in names(run("get_routines"))
    assert "label" in names(run("get_routine_parameters"))
    assert "masky.ping" in run("get_routine_definition")
    for analyze in (False, True):
        plan = run("explain_query", query="SELECT id FROM masky.probe ORDER BY id", analyze=analyze)
        root = json.loads(plan["payload"])[0]["Plan"]
        assert root["Node Type"] and (not analyze or root["Actual Rows"] == 1)
    print("PASS table metadata, snapshots, routines and JSON plans", flush=True)

    assert run("insert_record", data={"id": 2, "label": "new"}) == 1
    assert run("update_record", col_name="label", new_val="edited", pk_map={"id": 2}) == 1
    assert [2, "edited"] in run("read_rows")["rows"]
    assert run("delete_record", pk_map={"id": 2}) == 1
    assert run("read_rows")["rows"] == [[1, "local-only"]]
    rows = [{"id": 3, "label": "third"}, {"id": 4, "label": "fourth"}]
    assert run("insert_records", rows=rows)["affected_rows"] == 2
    for key, action in [(5, "rollback_session"), (6, "commit_session")]:
        run("execute_query", session_id="editor", manual_commit=True,
            query=f"INSERT INTO masky.probe (id,label) VALUES ({key}, 'txn')")
        assert run("get_session_state", session_id="editor")["in_transaction"]
        assert not run(action, session_id="editor")["in_transaction"]
    assert run("release_session", session_id="editor")["released"]
    assert sorted(row[0] for row in run("read_rows")["rows"]) == [1, 3, 4, 6]
    print("PASS row operations, bulk insert, rollback and commit", flush=True)

    assert run("get_materialized_views") == [] and run("get_triggers") == []
    assert run("get_materialized_view_columns") == []
    run("get_materialized_view_definition", expected_error="Materialized view not found")
    run("get_trigger_definition", table_name="probe", trigger_name="missing",
        expected_error="Trigger 'missing' not found")
    run("create_view", definition="SELECT id, label FROM masky.probe")
    assert names(run("get_views")) == ["probe_view"]
    assert names(run("get_view_columns")) == ["id", "label"]
    assert "SELECT id, label FROM masky.probe" in run("get_view_definition")
    run("alter_view", definition="SELECT label FROM masky.probe")
    assert "SELECT label FROM masky.probe" in run("get_view_definition")
    assert names(run("get_view_columns")) == ["label"]
    run("drop_view")
    run("drop_view")
    assert run("get_views") == []
    run("drop_view", view_name="probe")
    assert len(run("read_rows")["rows"]) == 4
    print(f"PASS views and empty catalogs. {len(rpc.methods)} driver methods, {rpc.calls} calls")


def check_mcp(home, plugin, params):
    profile = home / PROFILE
    (profile / DRIVER).mkdir(parents=True, exist_ok=True)
    shutil.copy2(plugin, profile / DRIVER / "postgresql-plugin")
    shutil.copy2(plugin.with_name(".tabularium"), profile / DRIVER / ".tabularium")
    name = "temporary-" + str(uuid.uuid4())
    connection = dict(id=str(uuid.uuid4()), name=name, params=params)
    (profile / "connections.json").write_text(json.dumps(dict(groups=[], connections=[connection])))
    with process([APP, "--mcp"], home) as client:
        rpc = Rpc(client, params)
        rpc.call("initialize", dict(protocolVersion="2025-06-18", capabilities={},
                                    clientInfo=dict(name="kalamdb-test", version="1")))
        rpc.call("notifications/initialized", {}, notify=True)
        listed = rpc.call("tools/call", dict(name="list_connections", arguments={}))
        assert name in str(listed)
        sql = ("SELECT current_setting('transaction_read_only') AS protection, "
               "quote_ident('select') AS quoted, label FROM masky.probe WHERE id=1")
        result = rpc.call("tools/call", dict(name="run_query",
                          arguments=dict(connection_id=name, query=sql, limit=5)))
        assert not result.get("isError"), "MCP run_query failed"
        rows = json.loads(result["content"][0]["text"])["rows"]
        assert rows == [["on", '"select"', "local-only"]]
        print("PASS Tabularis MCP protected run_query")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, default=SERVER)
    parser.add_argument("--plugin", type=Path,
                        default=Path.home() / PROFILE / DRIVER / "postgresql-plugin")
    parser.add_argument("--mcp", action="store_true")
    args = parser.parse_args()
    if not __debug__:
        parser.error("Run with Python assertions enabled")
    with tempfile.TemporaryDirectory() as path, server(args.server.resolve(), Path(path)) as params:
        plugin = args.plugin.resolve()
        with process([plugin], Path(path)) as child:
            check_driver(Rpc(child, params))
        if args.mcp:
            check_mcp(Path(path), plugin, params)
