// @vitest-environment jsdom

import { Gauge } from "lucide-react";
import { afterEach, describe, expect, it } from "vitest";
import { cleanup, render, screen } from "@testing-library/react";
import { HeroMetricStrip, type HeroMetric } from "./HeroMetricStrip";

function renderMetric(metric: Partial<HeroMetric>) {
  return render(<HeroMetricStrip metrics={[{ label: "Metric", value: "1", icon: Gauge, ...metric }]} />);
}

describe("HeroMetricStrip", () => {
  afterEach(cleanup);

  it("hides a change that rounds to zero", () => {
    for (const delta of [0, 0.04, -0.04]) {
      const { container, unmount } = renderMetric({ delta, deltaGoodWhen: "down" });
      expect(container.textContent).not.toContain("%");
      unmount();
    }
  });

  it("marks a change by the direction that is good", () => {
    renderMetric({ delta: 12, deltaGoodWhen: "down" });
    expect(screen.getByText(/12%/).getAttribute("data-variant")).toBe("destructive");
    cleanup();
    renderMetric({ delta: -12, deltaGoodWhen: "down" });
    expect(screen.getByText(/12%/).getAttribute("data-variant")).toBe("secondary");
  });

  it("formats a ticker that starts at its value", () => {
    const { container } = renderMetric({ ticker: { value: 0, decimals: 2, suffix: " QPS" } });
    expect(container.querySelector("p")?.textContent).toBe("0.00 QPS");
  });
});
