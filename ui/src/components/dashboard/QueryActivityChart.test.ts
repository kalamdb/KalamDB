import { describe, expect, it } from "vitest";
import type { DashboardMetricSample } from "@/services/systemTableService";
import { queryRate } from "./QueryActivityChart";

describe("queryRate", () => {
  it("uses the aggregate rate, which also counts DDL", () => {
    const sample = {
      sampled_at: 1,
      queries_per_second: 4,
      select_queries_per_second: 1,
    } as unknown as DashboardMetricSample;
    expect(queryRate(sample)).toBe(4);
  });

  it("falls back to zero when the rate is missing", () => {
    expect(queryRate({ sampled_at: 1 } as DashboardMetricSample)).toBe(0);
  });
});
