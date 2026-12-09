import { describe, expect, it } from "vitest";
import { sqlWithInlineParams } from "@/lib/db";

describe("sqlWithInlineParams", () => {
  it("inlines numbered parameters as SQL literals", () => {
    expect(sqlWithInlineParams("select * from t where n = $1 limit $2", [10, 50])).toBe(
      "select * from t where n = 10 limit 50",
    );
    expect(sqlWithInlineParams("select * from t where name = $1", ["O'Reilly"])).toBe(
      "select * from t where name = 'O''Reilly'",
    );
  });

  it("does not re-substitute placeholders that appear inside inlined values", () => {
    expect(
      sqlWithInlineParams("select * from t where level = $1 and message like $2", [
        "ERROR",
        "%cost $1%",
      ]),
    ).toBe("select * from t where level = 'ERROR' and message like '%cost $1%'");
  });

  it("keeps two-digit placeholders intact", () => {
    const params = Array.from({ length: 10 }, (_, i) => i + 1);
    expect(sqlWithInlineParams("values ($1, $10)", params)).toBe("values (1, 10)");
  });
});
