//! Golden tests for local contract generation (F4).

use std::fs;

use kalamdb_sql::{canonical_contract_hash, compile_contract_sql};
use tempfile::TempDir;

use crate::workflow::{
    project::config::{KalamProjectConfig, SchemaMode, SchemaSection, SchemaTarget},
    schema::{
        dart::generate_dart_source,
        gen::{check_languages, generate_languages},
        naming::{assign_names, NamingOptions},
        python::generate_python_source,
        rust::generate_rust_source,
        typescript::{
            generate_client_source, generate_contracts_source, generate_runtime_dts,
            generate_schema_source,
        },
        LanguageTarget,
    },
    test_support::minimal_sql_project_config,
};

const GOLDEN_SQL: &str = r#"
CREATE SCHEMA chat;
CREATE TYPE chat.address AS (city TEXT, country TEXT);
CREATE TYPE chat.status AS ENUM ('active', 'blocked');
CREATE TABLE chat.users (
  id BIGINT PRIMARY KEY,
  email TEXT NOT NULL,
  address chat.address,
  nickname TEXT,
  status chat.status NOT NULL
) ROW TYPE chat.user;
CREATE FUNCTION chat.create_message(user_id TEXT, body TEXT NOT NULL)
RETURNS chat.user;
"#;

fn golden_snapshot() -> kalamdb_sql::contracts::ContractSnapshot {
    compile_contract_sql(GOLDEN_SQL, "public").expect("compile golden sql")
}

#[test]
fn all_targets_embed_the_same_contract_hash() {
    let snapshot = golden_snapshot();
    let hash = canonical_contract_hash(&snapshot);
    let names = assign_names(
        &snapshot,
        NamingOptions {
            unqualified_names: false,
        },
    )
    .unwrap();
    let ts = generate_client_source(&snapshot, &hash, &names).unwrap();
    let schema = generate_schema_source(&snapshot, &hash, &names).unwrap();
    let contracts = generate_contracts_source(&hash, "../../../src/generated/schema").unwrap();
    let dart = generate_dart_source(&snapshot, &hash, &names).unwrap();
    let rust = generate_rust_source(&snapshot, &hash, &names).unwrap();
    let python = generate_python_source(&snapshot, &hash, &names).unwrap();
    let marker = format!("contract_hash: {hash}");
    assert!(ts.contains(&marker));
    assert!(schema.contains(&marker));
    assert!(contracts.contains(&marker));
    assert!(dart.contains(&marker));
    assert!(rust.contains(&marker));
    assert!(python.contains(&marker));
    assert_eq!(hash.len(), 64);
}

#[test]
fn runtime_dts_nested_typed_call() {
    let snapshot = golden_snapshot();
    let names = assign_names(
        &snapshot,
        NamingOptions {
            unqualified_names: false,
        },
    )
    .unwrap();
    let dts = generate_runtime_dts(&snapshot, &names, "./schema").unwrap();
    assert!(dts.contains("createMessage(input: ChatCreateMessageRequest)"), "{dts}");
    assert!(dts.contains("Promise<ChatCreateMessageResult>"), "{dts}");
    assert!(dts.contains("chat:"), "{dts}");
    assert!(dts.contains("functions: FunctionsHost"), "{dts}");
    assert!(
        dts.contains(
            "import type { ChatCreateMessageRequest, ChatCreateMessageResult } from \"./schema\""
        ),
        "{dts}"
    );
}

#[test]
fn golden_nullability_nested_struct_alias_and_codecs() {
    let snapshot = golden_snapshot();
    let hash = canonical_contract_hash(&snapshot);
    let names = assign_names(
        &snapshot,
        NamingOptions {
            unqualified_names: false,
        },
    )
    .unwrap();
    let ts = generate_client_source(&snapshot, &hash, &names).unwrap();
    let schema = generate_schema_source(&snapshot, &hash, &names).unwrap();
    let dart = generate_dart_source(&snapshot, &hash, &names).unwrap();
    let rust = generate_rust_source(&snapshot, &hash, &names).unwrap();

    assert!(schema.contains("export type ChatAddress"));
    assert!(schema.contains("address: ChatAddress | null"));
    assert!(schema.contains("nickname: string | null"));
    assert!(schema.contains("email: string;"));
    assert!(schema.contains("export type ChatUser"));
    assert!(schema.contains("export type ChatUsers = ChatUser"));
    assert!(ts.contains("createMessage:"));
    assert!(ts.contains("chat: {"));
    assert!(ts.contains("export * from './schema.js'"));

    assert!(dart.contains("final class ChatAddress {"));
    assert!(dart.contains("ChatAddress? address"));
    assert!(dart.contains("String? nickname"));
    assert!(dart.contains("typedef ChatUsers = ChatUser;"));
    assert!(dart.contains("ChatAddress.fromJson"));
    assert!(dart.contains("final class KalamFunctions"));
    assert!(dart.contains("late final chat = ChatFunctions(_client);"));
    assert!(dart
        .contains("Future<ChatCreateMessageResult> createMessage(ChatCreateMessageRequest input)"));
    assert!(dart.contains("invokeRoutine("));
    assert!(dart.contains("name: 'create_message'"));
    assert!(!dart.contains("SELECT chat.create_message"));
    assert!(dart.contains("ChatUser.fromJson(_asJsonMap(result))"));

    assert!(rust.contains("pub struct ChatAddress"));
    assert!(rust.contains("pub address: Option<ChatAddress>"));
    assert!(rust.contains("pub nickname: Option<String>"));
    assert!(rust.contains("pub type ChatUsers = ChatUser;"));
}

#[test]
fn unqualified_names_emit_short_idents() {
    let snapshot = golden_snapshot();
    let hash = canonical_contract_hash(&snapshot);
    let names = assign_names(
        &snapshot,
        NamingOptions {
            unqualified_names: true,
        },
    )
    .unwrap();
    let ts = generate_client_source(&snapshot, &hash, &names).unwrap();
    let schema = generate_schema_source(&snapshot, &hash, &names).unwrap();
    assert!(schema.contains("export type Address"));
    assert!(schema.contains("export type User"));
    assert!(ts.contains("createMessage:"));
    assert!(ts.contains("chat: {"));
    assert!(!schema.contains("export type ChatUser"));
}

#[test]
fn scaffold_writes_once_and_does_not_recreate_moved_handlers() {
    let temp = TempDir::new().unwrap();
    let root = temp.path();
    fs::write(root.join("schema.sql"), GOLDEN_SQL).unwrap();
    let mut config = minimal_sql_project_config();
    config.schema = SchemaSection {
        mode: SchemaMode::Sql,
        path: Some("schema.sql".into()),
        watch: false,
        languages: vec!["typescript".into()],
        targets: [(
            "typescript".into(),
            SchemaTarget {
                output: "src/generated/kalam.ts".into(),
                unqualified_names: false,
            },
        )]
        .into(),
    };

    generate_languages(root, &config, &[LanguageTarget::TypeScript], None).unwrap();

    let impl_path = root.join("functions/src/chat/create_message.ts");
    let original = fs::read_to_string(&impl_path).unwrap();
    assert!(original.contains("procedure.chat.createMessage.unimplemented()"));
    assert!(original.contains("export const createMessage"));
    assert!(original.contains("../generated/contracts"));
    fs::write(
        &impl_path,
        original.replace(
            "procedure.chat.createMessage.unimplemented();",
            "procedure.chat.createMessage(async (ctx, input) => input);",
        ),
    )
    .unwrap();
    let generated = root.join("functions/src/generated");
    fs::create_dir_all(&generated).unwrap();
    fs::write(
        generated.join("runtime.ts"),
        "export function wrapProcedure(handler) { return handler; }\n",
    )
    .unwrap();
    fs::write(generated.join("procedure.ts"), "export const procedure = {};\n").unwrap();
    let stale_dot_kalam = root.join("functions/.kalam/generated");
    fs::create_dir_all(&stale_dot_kalam).unwrap();
    fs::write(stale_dot_kalam.join("contracts.ts"), "// stale\n").unwrap();

    generate_languages(root, &config, &[LanguageTarget::TypeScript], None).unwrap();
    let after = fs::read_to_string(&impl_path).unwrap();
    assert!(after.contains("async (ctx, input) => input"));
    assert!(!after.contains(".unimplemented()"));

    let registry = fs::read_to_string(root.join("functions/src/generated/registry.ts")).unwrap();
    assert!(registry.contains("from \"../chat/create_message\""));
    assert!(registry.contains("\"chat.create_message\""));
    assert!(registry.contains("createMessage as chatCreateMessage"));

    let runtime = fs::read_to_string(root.join("functions/src/generated/runtime.d.ts")).unwrap();
    assert!(runtime.contains("export interface ProcedureContext"));
    assert!(runtime.contains("readonly orm: ProcedureOrm"));
    assert!(!runtime.contains("defineProcedure"));
    assert!(runtime.contains("createMessage(input: ChatCreateMessageRequest)"));
    assert!(runtime.contains("chat:"));
    assert!(runtime.contains("from \"../../../src/generated/schema\""));
    assert!(root.join("functions/src/generated/runtime.js").is_file());
    let runtime_js = fs::read_to_string(root.join("functions/src/generated/runtime.js")).unwrap();
    assert!(runtime_js.contains("bindFunctionOrm"));
    assert!(runtime_js.contains("wrapProcedure"));
    assert!(!root.join("functions/src/generated/runtime.ts").exists());
    assert!(!root.join("functions/src/generated/procedure.ts").exists());
    assert!(!stale_dot_kalam.exists());
    let procedure_dts =
        fs::read_to_string(root.join("functions/src/generated/procedure.d.ts")).unwrap();
    assert!(procedure_dts
        .contains("ProcedureBuilder<ChatCreateMessageRequest, ChatCreateMessageResult>"));
    assert!(procedure_dts.contains("ctx: ProcedureContext"));
    assert!(procedure_dts.contains("input: TInput"));
    assert!(procedure_dts.contains("from \"../../../src/generated/schema\""));
    let contracts = fs::read_to_string(root.join("functions/src/generated/contracts.ts")).unwrap();
    assert!(contracts.contains("from \"./runtime\""));
    assert!(contracts.contains("export { procedure } from \"./procedure.js\""));
    assert!(contracts.contains("from \"../../../src/generated/schema\""));
    assert!(root.join("src/generated/schema.ts").is_file());
    let schema = fs::read_to_string(root.join("src/generated/schema.ts")).unwrap();
    assert!(schema.contains("export type ChatCreateMessageRequest"));
    assert!(schema.contains("export type ChatCreateMessageResult"));

    fs::write(
        root.join("functions/src/chat/handlers.ts"),
        "import { procedure } from \"../generated/contracts\";\nexport const createMessage = \
         procedure.chat.createMessage(async (ctx, input) => input);\n",
    )
    .unwrap();
    fs::remove_file(&impl_path).unwrap();
    generate_languages(root, &config, &[LanguageTarget::TypeScript], None).unwrap();
    assert!(!impl_path.exists(), "moved handler must not be re-scaffolded");
    let registry = fs::read_to_string(root.join("functions/src/generated/registry.ts")).unwrap();
    assert!(registry.contains("from \"../chat/handlers\""));
    assert!(registry.contains("\"chat.create_message\""));

    fs::write(root.join("functions/src/chat/orphan.ts"), "export const broken = 1;\n").unwrap();
    generate_languages(root, &config, &[LanguageTarget::TypeScript], None).unwrap();
    assert_eq!(
        fs::read_to_string(root.join("functions/src/chat/orphan.ts")).unwrap(),
        "export const broken = 1;\n"
    );
}

#[test]
fn inline_routines_skip_src_scaffold_and_get_typecheck_shim() {
    let temp = TempDir::new().unwrap();
    let root = temp.path();
    fs::write(
        root.join("schema.sql"),
        r#"
CREATE SCHEMA api;
CREATE FUNCTION api.health() RETURNS TEXT LANGUAGE JAVASCRIPT AS $$ return "ok"; $$;
"#,
    )
    .unwrap();
    let mut config = minimal_sql_project_config();
    config.schema = SchemaSection {
        mode: SchemaMode::Sql,
        path: Some("schema.sql".into()),
        watch: false,
        languages: vec!["typescript".into()],
        targets: [(
            "typescript".into(),
            SchemaTarget {
                output: "src/generated/kalam.ts".into(),
                unqualified_names: false,
            },
        )]
        .into(),
    };
    generate_languages(root, &config, &[LanguageTarget::TypeScript], None).unwrap();
    assert!(!root.join("functions/src/api/health.ts").exists());
    let shim =
        fs::read_to_string(root.join("functions/src/generated/inline/api_health.ts")).unwrap();
    assert!(shim.contains("ProcedureContext"));
    assert!(shim.contains("return \"ok\""));
    assert!(shim.contains("input: ApiHealthRequest"));
    assert!(shim.contains("Promise<ApiHealthResult>"));
    let registry = fs::read_to_string(root.join("functions/src/generated/registry.ts")).unwrap();
    assert!(!registry.contains("api.health"));
    let tsconfig_path = root.join("functions/tsconfig.json");
    let tsconfig: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&tsconfig_path).unwrap()).unwrap();
    assert_eq!(tsconfig["compilerOptions"]["strict"], true);
    assert_eq!(tsconfig["compilerOptions"]["noEmit"], true);
    assert_eq!(tsconfig["compilerOptions"]["moduleResolution"], "Bundler");
    assert_eq!(tsconfig["include"][0], "src/**/*.ts");

    let custom = "{\"extends\": \"../tsconfig.json\"}\n";
    fs::write(&tsconfig_path, custom).unwrap();
    generate_languages(root, &config, &[LanguageTarget::TypeScript], None).unwrap();
    assert_eq!(fs::read_to_string(tsconfig_path).unwrap(), custom);
    fs::write(root.join("schema.sql"), "CREATE SCHEMA api;").unwrap();
    generate_languages(root, &config, &[LanguageTarget::TypeScript], None).unwrap();
    assert!(!root.join("functions/src/generated/inline/api_health.ts").exists());
}

#[test]
fn dart_local_stubs_are_create_only_and_checked_by_presence() {
    let temp = TempDir::new().unwrap();
    let root = temp.path();
    let config = KalamProjectConfig {
        schema: SchemaSection {
            mode: SchemaMode::Sql,
            path: Some("schema.sql".into()),
            watch: false,
            languages: vec!["dart".into()],
            targets: [(
                "dart".into(),
                SchemaTarget {
                    output: "lib/generated/kalam.dart".into(),
                    unqualified_names: false,
                },
            )]
            .into(),
        },
        ..minimal_sql_project_config()
    };
    let schema =
        "CREATE SCHEMA chat; CREATE FUNCTION chat.send_message(body TEXT NOT NULL) RETURNS TEXT;";
    fs::write(root.join("schema.sql"), schema).unwrap();
    let generate = || generate_languages(root, &config, &[LanguageTarget::Dart], None);
    let check = || check_languages(root, &config, &[LanguageTarget::Dart], None);
    generate().unwrap();
    let local = root.join("lib/kalam_local/chat");
    let stub = local.join("send_message.dart");
    let source = fs::read_to_string(&stub).unwrap();
    assert!(source.contains("import '../../generated/kalam.dart';"));
    assert!(source.contains("ChatSendMessageRequest input"));
    assert!(source.contains("throw UnimplementedError("));
    let client = fs::read_to_string(root.join("lib/generated/kalam.dart")).unwrap();
    assert!(client.contains("import '../kalam_local/chat/send_message.dart'"));
    assert!(client.contains("KalamLocalFunctions get local"));
    assert!(client.contains("_db.queue.chat.sendMessage(input,"));
    assert!(!root.join("lib/kalam_local/pg_catalog").exists());
    let custom = "// developer-owned implementation\n";
    fs::write(&stub, custom).unwrap();
    check().unwrap();
    fs::write(root.join("schema.sql"), format!("{schema} CREATE PROCEDURE chat.ping();")).unwrap();
    assert!(check().is_err());
    assert!(!local.join("ping.dart").exists());
    generate().unwrap();
    assert_eq!(fs::read_to_string(&stub).unwrap(), custom);
    assert!(!fs::read_to_string(local.join("ping.dart")).unwrap().contains("Request input"));
    fs::remove_file(&stub).unwrap();
    assert!(check().unwrap_err().to_string().contains("missing Dart local function"));
    assert!(!stub.exists());
    generate().unwrap();
    assert_eq!(fs::read_to_string(&stub).unwrap(), source);
    fs::write(root.join("schema.sql"), "CREATE SCHEMA chat;").unwrap();
    generate().unwrap();
    assert_eq!(fs::read_to_string(&stub).unwrap(), source);
}

#[test]
fn generate_does_not_require_a_server_url() {
    let temp = TempDir::new().unwrap();
    let root = temp.path();
    fs::write(
        root.join("schema.sql"),
        "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);",
    )
    .unwrap();
    let config = KalamProjectConfig {
        schema: SchemaSection {
            mode: SchemaMode::Sql,
            path: Some("schema.sql".into()),
            watch: false,
            languages: vec![
                "typescript".into(),
                "dart".into(),
                "rust".into(),
                "python".into(),
            ],
            targets: [
                (
                    "typescript".into(),
                    SchemaTarget {
                        output: "src/generated/kalam.ts".into(),
                        unqualified_names: false,
                    },
                ),
                (
                    "dart".into(),
                    SchemaTarget {
                        output: "lib/generated/kalam.dart".into(),
                        unqualified_names: false,
                    },
                ),
                (
                    "rust".into(),
                    SchemaTarget {
                        output: "src/generated/kalam.rs".into(),
                        unqualified_names: false,
                    },
                ),
                (
                    "python".into(),
                    SchemaTarget {
                        output: "generated/kalam.py".into(),
                        unqualified_names: false,
                    },
                ),
            ]
            .into(),
        },
        ..minimal_sql_project_config()
    };
    generate_languages(
        root,
        &config,
        &[
            LanguageTarget::TypeScript,
            LanguageTarget::Dart,
            LanguageTarget::Rust,
            LanguageTarget::Python,
        ],
        None,
    )
    .unwrap();
    let ts = fs::read_to_string(root.join("src/generated/kalam.ts")).unwrap();
    let dart = fs::read_to_string(root.join("lib/generated/kalam.dart")).unwrap();
    let rust = fs::read_to_string(root.join("src/generated/kalam.rs")).unwrap();
    let python = fs::read_to_string(root.join("generated/kalam.py")).unwrap();
    let hash_line = ts
        .lines()
        .find(|line| line.contains("contract_hash:"))
        .expect("ts hash")
        .to_string();
    assert!(dart.contains(&hash_line[3..]) || dart.contains(hash_line.trim_start_matches("// ")));
    assert!(rust.contains(hash_line.trim_start_matches("// ")));
    assert!(python.contains(hash_line.trim_start_matches("// ")));
    let schema = fs::read_to_string(root.join("src/generated/schema.ts")).unwrap();
    assert!(schema.contains("export const users"));
    assert!(dart.contains("KalamTableSpec<Users>"));
    assert!(python.contains("users: Table[Users, UsersInsert, UsersUpdate] = KTable.table("));
    assert!(python.contains("from kalamdb.schema import ("));
    assert!(
        !root.join("functions").exists(),
        "table-only schemas should not create a functions/ tree"
    );
}

const TYPECHECK_SQL: &str = r#"
CREATE SCHEMA chat;
CREATE TYPE chat.user AS (id BIGINT, email TEXT, nickname TEXT);
CREATE FUNCTION chat.create_message(user_id TEXT, body TEXT NOT NULL) RETURNS chat.user;
CREATE PROCEDURE chat.ping();
"#;

fn typescript_project_config() -> KalamProjectConfig {
    let mut config = minimal_sql_project_config();
    config.schema = SchemaSection {
        mode: SchemaMode::Sql,
        path: Some("schema.sql".into()),
        watch: false,
        languages: vec!["typescript".into()],
        targets: [(
            "typescript".into(),
            SchemaTarget {
                output: "src/generated/kalam.ts".into(),
                unqualified_names: false,
            },
        )]
        .into(),
    };
    config
}

fn tsc_bin() -> Option<std::path::PathBuf> {
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    [
        root.join("../examples/chat-with-ai/node_modules/.bin/tsc"),
        root.join("../node_modules/.bin/tsc"),
    ]
    .into_iter()
    .find(|path| path.is_file())
}

fn write_functions_tsconfig(root: &std::path::Path) {
    // These tests isolate procedure signatures; full SDK row shapes are checked by the SDK fixture.
    fs::create_dir_all(root.join("node_modules/@kalamdb/client")).unwrap();
    fs::write(
        root.join("node_modules/@kalamdb/client/index.d.ts"),
        "export interface PgCatalogFile {}\n",
    )
    .unwrap();
    let functions = root.join("functions");
    fs::create_dir_all(functions.join("node_modules/@kalamdb/orm")).unwrap();
    fs::write(
        functions.join("node_modules/@kalamdb/orm/index.d.ts"),
        "export interface ProcedureOrm {}\n",
    )
    .unwrap();
    fs::write(
        functions.join("tsconfig.json"),
        r#"{
  "compilerOptions": {
    "target": "ES2022",
    "lib": ["ES2022"],
    "module": "ESNext",
    "moduleResolution": "bundler",
    "strict": true,
    "noEmit": true,
    "skipLibCheck": true,
    "isolatedModules": true
  },
  "include": ["src"]
}
"#,
    )
    .unwrap();
}

fn run_tsc(root: &std::path::Path) -> Option<(bool, String)> {
    let tsc = tsc_bin()?;
    write_functions_tsconfig(root);
    let output = std::process::Command::new(tsc)
        .arg("--noEmit")
        .arg("-p")
        .arg("tsconfig.json")
        .current_dir(root.join("functions"))
        .output()
        .ok()?;
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    Some((output.status.success(), format!("{stdout}{stderr}")))
}

#[test]
fn named_builders_share_a_file_and_omit_unimplemented() {
    let temp = TempDir::new().unwrap();
    let root = temp.path();
    fs::write(
        root.join("schema.sql"),
        r#"
CREATE SCHEMA chat;
CREATE FUNCTION chat.send_message(body TEXT NOT NULL) RETURNS TEXT;
CREATE FUNCTION chat.join_room(room TEXT NOT NULL) RETURNS TEXT;
CREATE FUNCTION chat.plus_one(x INT) RETURNS INT;
CREATE FUNCTION chat.greet() RETURNS TEXT LANGUAGE JAVASCRIPT AS $$ return "inline"; $$;
"#,
    )
    .unwrap();
    generate_languages(root, &typescript_project_config(), &[LanguageTarget::TypeScript], None)
        .unwrap();
    assert!(root.join("functions/src/chat/send_message.ts").is_file());
    assert!(root.join("functions/src/chat/join_room.ts").is_file());
    assert!(root.join("functions/src/chat/plus_one.ts").is_file());
    assert!(!root.join("functions/src/chat/handlers.ts").exists());
    fs::write(
        root.join("functions/src/chat/handlers.ts"),
        r#"
import { procedure } from "../generated/contracts";
export const send = procedure.chat.sendMessage(async (ctx, input) => input.body);
export const join = procedure.chat.joinRoom(async (_ctx, input) => input.room);
export function helper() { return 1; }
"#,
    )
    .unwrap();
    fs::remove_file(root.join("functions/src/chat/send_message.ts")).unwrap();
    fs::remove_file(root.join("functions/src/chat/join_room.ts")).unwrap();
    generate_languages(root, &typescript_project_config(), &[LanguageTarget::TypeScript], None)
        .unwrap();
    assert!(!root.join("functions/src/chat/send_message.ts").exists());
    assert!(!root.join("functions/src/chat/join_room.ts").exists());
    let plus_one = fs::read_to_string(root.join("functions/src/chat/plus_one.ts")).unwrap();
    assert!(plus_one.contains(".unimplemented()"));
    assert!(!root.join("functions/src/chat/greet.ts").exists());
    let registry = fs::read_to_string(root.join("functions/src/generated/registry.ts")).unwrap();
    assert!(registry.contains("from \"../chat/handlers\""));
    assert!(registry.contains("send as chatSendMessage"));
    assert!(registry.contains("join as chatJoinRoom"));
    assert!(registry.contains("\"chat.send_message\""));
    assert!(registry.contains("\"chat.join_room\""));
    assert!(!registry.contains("plus_one"));
    assert!(!registry.contains("greet"));
}

#[test]
fn inline_procedure_types_are_checked_by_tsc() {
    if tsc_bin().is_none() {
        return;
    }
    let temp = TempDir::new().unwrap();
    let root = temp.path();
    let schema = "CREATE FUNCTION chat.greet(name TEXT NOT NULL) RETURNS TEXT LANGUAGE JAVASCRIPT \
                  AS $$ return input.name; $$;";
    fs::write(root.join("schema.sql"), schema).unwrap();
    generate_languages(root, &typescript_project_config(), &[LanguageTarget::TypeScript], None)
        .unwrap();
    let (ok, output) = run_tsc(root).expect("tsc");
    assert!(ok, "valid inline arguments must typecheck: {output}");

    fs::write(root.join("schema.sql"), schema.replace("input.name", "42")).unwrap();
    generate_languages(root, &typescript_project_config(), &[LanguageTarget::TypeScript], None)
        .unwrap();
    let (ok, output) = run_tsc(root).expect("tsc");
    assert!(!ok, "a numeric result must not satisfy RETURNS TEXT");
    assert!(output.contains("not assignable"), "{output}");
}

#[test]
fn procedure_builder_types_are_checked_by_tsc() {
    let Some(_) = tsc_bin() else {
        return;
    };
    let temp = TempDir::new().unwrap();
    let root = temp.path();
    fs::write(root.join("schema.sql"), TYPECHECK_SQL).unwrap();
    generate_languages(root, &typescript_project_config(), &[LanguageTarget::TypeScript], None)
        .unwrap();
    let generated = root.join("functions/src/generated");
    assert!(generated.join("procedure.js").is_file());
    assert!(generated.join("procedure.d.ts").is_file());
    assert!(!generated.join("procedure.ts").exists());
    assert!(generated.join("runtime.js").is_file());
    assert!(generated.join("runtime.d.ts").is_file());
    assert_eq!(
        generated.join("procedure.js").with_extension("d.ts").file_name().unwrap(),
        "procedure.d.ts"
    );

    fs::write(
        root.join("functions/src/chat/handlers.ts"),
        r#"
import { procedure } from "../generated/contracts";

export const createMessage = procedure.chat.createMessage(async (ctx, input) => {
  ctx.log.info(input.body);
  return { id: 1n, email: input.body, nickname: null };
});

export const ping = procedure.chat.ping(async () => {});
"#,
    )
    .unwrap();
    fs::remove_file(root.join("functions/src/chat/create_message.ts")).ok();
    fs::remove_file(root.join("functions/src/chat/ping.ts")).ok();

    let (ok, output) = run_tsc(root).expect("tsc");
    assert!(ok, "valid inferred handlers should typecheck: {output}");

    fs::write(
        root.join("functions/src/chat/handlers.ts"),
        r#"
import { procedure } from "../generated/contracts";
export const createMessage = procedure.chat.createMessage(async (_ctx, input) => {
  return input.missing;
});
"#,
    )
    .unwrap();
    let (ok, output) = run_tsc(root).expect("tsc");
    assert!(!ok, "invalid input access should fail tsc");
    assert!(
        output.contains("missing") || output.contains("Property"),
        "expected missing-property diagnostic: {output}"
    );

    fs::write(
        root.join("functions/src/chat/handlers.ts"),
        r#"
import { procedure } from "../generated/contracts";
export const createMessage = procedure.chat.createMessage(async () => 1);
"#,
    )
    .unwrap();
    let (ok, output) = run_tsc(root).expect("tsc");
    assert!(!ok, "wrong output type should fail tsc: {output}");

    fs::write(
        root.join("functions/src/chat/handlers.ts"),
        r#"
import { procedure } from "../generated/contracts";
export const createMessage = procedure.chat.createMessage(async () => ({ id: 1n }));
"#,
    )
    .unwrap();
    let (ok, output) = run_tsc(root).expect("tsc");
    assert!(!ok, "missing required return fields should fail tsc: {output}");
}

#[test]
fn generated_arrays_and_primary_keys_follow_the_contract() {
    let snapshot = compile_contract_sql(
        "CREATE TABLE inventory (id TEXT NOT NULL, sku TEXT PRIMARY KEY, tags TEXT[], dates \
         TIMESTAMP[]);",
        "public",
    )
    .unwrap();
    let names = assign_names(
        &snapshot,
        NamingOptions {
            unqualified_names: false,
        },
    )
    .unwrap();
    let dart = generate_dart_source(&snapshot, "test", &names).unwrap();
    let ts = generate_schema_source(&snapshot, "test", &names).unwrap();
    assert!(dart.contains("keyColumn: 'sku'"), "{dart}");
    assert!(dart.contains("String get kalamRowKey => sku;"), "{dart}");
    assert!(dart.contains("_asList(json['tags'], (item) => _asString(item))"), "{dart}");
    assert!(dart.contains("dates?.map((item) => item.toIso8601String()).toList()"), "{dart}");
    assert!(ts.contains("text(\"tags\").array()"), "{ts}");
    assert!(ts.contains("text(\"sku\").primaryKey()"), "{ts}");
    assert!(!ts.contains("text(\"id\").primaryKey()"), "{ts}");
}

#[test]
fn dart_does_not_invent_sync_keys_for_keyless_tables() {
    let snapshot = compile_contract_sql("CREATE TABLE logs (message TEXT);", "public").unwrap();
    let names = assign_names(
        &snapshot,
        NamingOptions {
            unqualified_names: false,
        },
    )
    .unwrap();
    let dart = generate_dart_source(&snapshot, "test", &names).unwrap();
    assert!(!dart.contains("KalamTableSpec<"), "{dart}");
    assert!(!dart.contains("get kalamRowKey"), "{dart}");
}

#[test]
fn table_constraint_keys_are_preserved_and_unsupported_keys_fail_early() {
    let snapshot = compile_contract_sql(
        "CREATE TABLE inventory (id TEXT, sku TEXT, CONSTRAINT inventory_pk PRIMARY KEY (sku));",
        "public",
    )
    .unwrap();
    let table = snapshot.tables.values().next().unwrap();
    assert!(!table.fields[0].primary_key);
    assert!(table.fields[1].primary_key && table.fields[1].not_null);

    let pairs =
        compile_contract_sql("CREATE TABLE pairs (a TEXT, b TEXT, PRIMARY KEY (a, b));", "public")
            .unwrap();
    let table = pairs.tables.values().next().unwrap();
    assert!(table.fields[0].primary_key && table.fields[0].not_null);
    assert_eq!(table.fields[0].primary_key_ordinal, Some(1));
    assert!(table.fields[1].primary_key && table.fields[1].not_null);
    assert_eq!(table.fields[1].primary_key_ordinal, Some(2));

    for sql in [
        "CREATE TABLE bad (a TEXT, PRIMARY KEY (missing));",
        "CREATE TABLE bad (a TEXT PRIMARY KEY, b TEXT, PRIMARY KEY (b));",
        "CREATE TABLE bad (a TEXT PRIMARY KEY, b TEXT PRIMARY KEY);",
    ] {
        assert!(compile_contract_sql(sql, "public").is_err(), "{sql}");
    }
}
