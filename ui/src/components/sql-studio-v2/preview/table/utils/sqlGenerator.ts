import type { RowDeletion, RowEdit } from "@/hooks/useTableChanges";
import { KALAMDB_TYPES } from "@/components/sql-studio-v2/table-editor/types";

/** Base type names accepted in generated DDL, including common aliases. */
const ALLOWED_DATA_TYPE_BASES = new Set<string>([
  ...KALAMDB_TYPES.map((type) => type.toUpperCase()),
  "STRING",
  "VARCHAR",
  "CHAR",
  "CHARACTER",
  "INTEGER",
  "BOOL",
  "INT2",
  "INT4",
  "INT8",
  "INT64",
  "FLOAT4",
  "FLOAT8",
  "FLOAT64",
  "DOUBLEPRECISION",
  "NUMERIC",
  "JSONB",
  "BYTEA",
  "BINARY",
  "BLOB",
  "VARBINARY",
  "REAL",
  "TINYINT",
  "INT1",
  "TIMESTAMPTZ",
]);

const DATA_TYPE_PATTERN =
  /^([A-Za-z][A-Za-z0-9_]*(?:\s+[A-Za-z][A-Za-z0-9_]*)*)\s*(?:\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\))?$/;

/**
 * Validate a column data type before interpolating it into generated SQL.
 * Allows known KalamDB type names and optional precision/length, e.g. VARCHAR(255), DECIMAL(10,2).
 */
export function assertSafeDataType(dataType: string): string {
  const trimmed = dataType.trim();
  const match = DATA_TYPE_PATTERN.exec(trimmed);
  if (!match) {
    throw new Error(`Unsupported column data type: ${dataType}`);
  }
  const base = match[1].replace(/\s+/g, "").toUpperCase();
  if (!ALLOWED_DATA_TYPE_BASES.has(base)) {
    throw new Error(`Unsupported column data type: ${dataType}`);
  }
  const displayBase =
    base === "DOUBLEPRECISION" ? "DOUBLE PRECISION" : base;
  if (match[2] !== undefined && match[3] !== undefined) {
    return `${displayBase}(${match[2]},${match[3]})`;
  }
  if (match[2] !== undefined) {
    return `${displayBase}(${match[2]})`;
  }
  return displayBase;
}

function escapeSqlString(value: string): string {
  return value.replace(/'/g, "''");
}

function quoteIdent(name: string): string {
  if (/^[a-zA-Z_][a-zA-Z0-9_]*$/.test(name)) return name;
  return `"${name.replace(/"/g, '""')}"`;
}

function qualifiedName(namespace: string, tableName: string): string {
  return `${quoteIdent(namespace)}.${quoteIdent(tableName)}`;
}

function toSqlLiteral(value: unknown): string {
  if (value === null || value === undefined) return "NULL";
  if (typeof value === "boolean") return value ? "TRUE" : "FALSE";
  if (typeof value === "bigint") return value.toString();
  if (typeof value === "number") return String(value);
  if (typeof value === "string") return `'${escapeSqlString(value)}'`;
  if (typeof value === "object") return `'${escapeSqlString(JSON.stringify(value))}'`;
  return `'${escapeSqlString(String(value))}'`;
}

function buildWhereClause(primaryKeyValues: Record<string, unknown>): string {
  const conditions = Object.entries(primaryKeyValues).map(([column, value]) => {
    if (value === null || value === undefined) {
      return `${quoteIdent(column)} IS NULL`;
    }
    return `${quoteIdent(column)} = ${toSqlLiteral(value)}`;
  });
  return conditions.join(" AND ");
}

function generateUpdate(qualifiedTable: string, rowEdit: RowEdit): string {
  const setClauses = Object.values(rowEdit.cellEdits)
    .map((edit) => `${quoteIdent(edit.columnName)} = ${toSqlLiteral(edit.newValue)}`)
    .join(", ");

  const where = buildWhereClause(rowEdit.primaryKeyValues);
  return `UPDATE ${qualifiedTable} SET ${setClauses} WHERE ${where};`;
}

function generateDelete(qualifiedTable: string, deletion: RowDeletion): string {
  const where = buildWhereClause(deletion.primaryKeyValues);
  return `DELETE FROM ${qualifiedTable} WHERE ${where};`;
}

export interface GeneratedSql {
  statements: string[];
  fullSql: string;
  updateCount: number;
  deleteCount: number;
  mutationCount: number;
  isTransactional: boolean;
}

export function generateSqlStatements(
  namespace: string,
  tableName: string,
  edits: Map<number, RowEdit>,
  deletions: Map<number, RowDeletion>,
): GeneratedSql {
  const qualifiedTable = qualifiedName(namespace, tableName);
  const mutationStatements: string[] = [];

  const sortedEdits = Array.from(edits.values()).sort((left, right) => left.rowIndex - right.rowIndex);
  let mutationCount = 0;
  for (const rowEdit of sortedEdits) {
    if (deletions.has(rowEdit.rowIndex)) continue;
    mutationCount += Object.keys(rowEdit.cellEdits).length;
    mutationStatements.push(generateUpdate(qualifiedTable, rowEdit));
  }

  const sortedDeletions = Array.from(deletions.values()).sort((left, right) => left.rowIndex - right.rowIndex);
  for (const deletion of sortedDeletions) {
    mutationCount += 1;
    mutationStatements.push(generateDelete(qualifiedTable, deletion));
  }

  const isTransactional = mutationCount > 1;
  const statements = isTransactional
    ? ["BEGIN;", ...mutationStatements, "COMMIT;"]
    : mutationStatements;

  return {
    statements,
    fullSql: statements.join("\n"),
    updateCount: sortedEdits.filter((edit) => !deletions.has(edit.rowIndex)).length,
    deleteCount: sortedDeletions.length,
    mutationCount,
    isTransactional,
  };
}

export function generateInsertSql(
  namespace: string,
  tableName: string,
  values: Record<string, unknown>,
): string {
  const cols = Object.keys(values);
  const colList = cols.map(quoteIdent).join(", ");
  const valList = cols.map((c) => toSqlLiteral(values[c])).join(", ");
  return `INSERT INTO ${qualifiedName(namespace, tableName)} (${colList}) VALUES (${valList});`;
}

export function generateAlterTableSql(
  namespace: string,
  tableName: string,
  operation: "add_column" | "drop_column" | "rename_column" | "modify_column",
  params: {
    columnName?: string;
    newColumnName?: string;
    dataType?: string;
    nullable?: boolean;
  },
): string {
  const qualifiedTable = qualifiedName(namespace, tableName);

  switch (operation) {
    case "add_column":
      return `ALTER TABLE ${qualifiedTable} ADD COLUMN ${quoteIdent(params.columnName ?? "new_column")} ${assertSafeDataType(params.dataType ?? "STRING")}${params.nullable === false ? " NOT NULL" : ""};`;
    case "drop_column":
      return `ALTER TABLE ${qualifiedTable} DROP COLUMN ${quoteIdent(params.columnName ?? "")};`;
    case "rename_column":
      return `ALTER TABLE ${qualifiedTable} RENAME COLUMN ${quoteIdent(params.columnName ?? "")} TO ${quoteIdent(params.newColumnName ?? "")};`;
    case "modify_column":
      return `ALTER TABLE ${qualifiedTable} MODIFY COLUMN ${quoteIdent(params.columnName ?? "")} ${assertSafeDataType(params.dataType ?? "STRING")};`;
    default:
      return `-- Unknown operation: ${operation}`;
  }
}

export function generateDropTableSql(namespace: string, tableName: string): string {
  return `DROP TABLE ${qualifiedName(namespace, tableName)};`;
}

export function generateCreateTableDdl(
  namespace: string,
  tableName: string,
  columns: { name: string; dataType: string; nullable?: boolean }[],
): string {
  const cols = columns
    .map(
      (column) =>
        `  ${quoteIdent(column.name)} ${assertSafeDataType(column.dataType)}${column.nullable === false ? " NOT NULL" : ""}`,
    )
    .join(",\n");
  return `CREATE TABLE ${qualifiedName(namespace, tableName)} (\n${cols}\n);`;
}