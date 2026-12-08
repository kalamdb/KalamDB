import { describe, expect, it } from "vitest";
import type { RowDeletion, RowEdit } from "@/hooks/useTableChanges";
import {
  assertSafeDataType,
  generateAlterTableSql,
  generateCreateTableDdl,
  generateSqlStatements,
} from "./sqlGenerator";

describe("generateSqlStatements", () => {
  it("wraps multiple tracked mutations in an explicit transaction", () => {
    const edits = new Map<number, RowEdit>([
      [
        0,
        {
          rowIndex: 0,
          primaryKeyValues: { id: 1 },
          cellEdits: {
            name: {
              columnName: "name",
              oldValue: "Ada",
              newValue: "Grace",
            },
            email: {
              columnName: "email",
              oldValue: "ada@example.com",
              newValue: "grace@example.com",
            },
          },
        },
      ],
    ]);

    const generated = generateSqlStatements("public", "users", edits, new Map());

    expect(generated.isTransactional).toBe(true);
    expect(generated.mutationCount).toBe(2);
    expect(generated.statements).toEqual([
      "BEGIN;",
      "UPDATE public.users SET name = 'Grace', email = 'grace@example.com' WHERE id = 1;",
      "COMMIT;",
    ]);
    expect(generated.fullSql).toContain("BEGIN;");
    expect(generated.fullSql).toContain("COMMIT;");
  });

  it("keeps a single mutation as a direct statement", () => {
    const deletions = new Map<number, RowDeletion>([
      [
        2,
        {
          rowIndex: 2,
          primaryKeyValues: { id: 9 },
        },
      ],
    ]);

    const generated = generateSqlStatements("public", "users", new Map(), deletions);

    expect(generated.isTransactional).toBe(false);
    expect(generated.mutationCount).toBe(1);
    expect(generated.statements).toEqual([
      "DELETE FROM public.users WHERE id = 9;",
    ]);
  });
});

describe("assertSafeDataType", () => {
  it("accepts known types and precision forms", () => {
    expect(assertSafeDataType("STRING")).toBe("STRING");
    expect(assertSafeDataType("varchar(255)")).toBe("VARCHAR(255)");
    expect(assertSafeDataType("DECIMAL(10, 2)")).toBe("DECIMAL(10,2)");
    expect(assertSafeDataType("EMBEDDING(384)")).toBe("EMBEDDING(384)");
  });

  it("rejects SQL injection payloads in dataType", () => {
    expect(() => assertSafeDataType("TEXT; DROP TABLE users--")).toThrow(/Unsupported/);
    expect(() => assertSafeDataType("VARCHAR(255); DELETE FROM t")).toThrow(/Unsupported/);
    expect(() => assertSafeDataType("not_a_type")).toThrow(/Unsupported/);
  });

  it("validates dataType in ALTER and CREATE helpers", () => {
    expect(generateAlterTableSql("public", "t", "add_column", { columnName: "c", dataType: "INT" })).toBe(
      "ALTER TABLE public.t ADD COLUMN c INT;",
    );
    expect(
      generateCreateTableDdl("public", "t", [{ name: "id", dataType: "UUID", nullable: false }]),
    ).toBe("CREATE TABLE public.t (\n  id UUID NOT NULL\n);");
    expect(() =>
      generateAlterTableSql("public", "t", "modify_column", {
        columnName: "c",
        dataType: "INT); DROP TABLE t;--",
      }),
    ).toThrow(/Unsupported/);
  });
});