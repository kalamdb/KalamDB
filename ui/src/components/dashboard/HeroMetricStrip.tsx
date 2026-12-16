import { ArrowDown, ArrowUp, type LucideIcon } from "lucide-react";
import { Badge } from "@/components/ui/badge";
import { NumberTicker } from "@/components/ui/number-ticker";
import { Progress } from "@/components/ui/progress";
import { Skeleton } from "@/components/ui/skeleton";
import { cn } from "@/lib/utils";
import { NUMERIC } from "./theme";

export interface HeroMetric {
  label: string;
  value: string;
  icon: LucideIcon;
  ticker?: { value: number; decimals: number; suffix: string };
  detail?: string;
  denominator?: string;
  delta?: number | null;
  deltaGoodWhen?: "up" | "down";
  progress?: { percent: number; label: string };
}

interface HeroMetricStripProps {
  metrics: HeroMetric[];
  isLoading?: boolean;
}

function DeltaBadge({ delta, goodWhen }: { delta: number; goodWhen: "up" | "down" }) {
  const label = Math.abs(delta).toFixed(Math.abs(delta) >= 10 ? 0 : 1);
  if (Number(label) === 0) {
    return null;
  }

  const isUp = delta > 0;
  const isGood = goodWhen === "up" ? isUp : !isUp;
  const Icon = isUp ? ArrowUp : ArrowDown;

  return (
    <Badge
      variant={isGood ? "secondary" : "destructive"}
      className={cn("tabular-nums", isGood && "bg-[var(--kdb-accent-soft)] text-[var(--kdb-accent-strong)]")}
    >
      <Icon data-icon="inline-start" />
      {isUp ? "+" : "−"}
      {label}%
    </Badge>
  );
}

export function HeroMetricStrip({ metrics, isLoading }: HeroMetricStripProps) {
  return (
    <div className="relative grid gap-px border-t bg-border/60 sm:grid-cols-2 xl:grid-cols-4">
      {metrics.map((metric) => (
        <div key={metric.label} data-slot="hero-metric" className="bg-[var(--kdb-strip)] px-5 py-3.5 lg:px-6">
          <div className="flex items-center gap-1.5">
            <metric.icon className="size-3.5 shrink-0 text-[var(--kdb-accent-strong)]" />
            <span className="shrink-0 text-xs font-medium text-muted-foreground">{metric.label}</span>
            {!isLoading && metric.detail && (
              <span className="ml-auto truncate pl-2 text-[0.625rem] text-muted-foreground">
                {metric.detail}
              </span>
            )}
          </div>

          {isLoading ? (
            <Skeleton className="mt-2 h-5 w-24" />
          ) : (
            <div className="mt-2 flex h-5 items-center gap-2">
              <p className={cn("shrink-0 text-lg font-semibold leading-none", NUMERIC)}>
                {metric.ticker ? (
                  <>
                    <NumberTicker
                      value={metric.ticker.value}
                      decimalPlaces={metric.ticker.decimals}
                      className="tracking-tight text-foreground dark:text-foreground"
                    />
                    {metric.ticker.suffix}
                  </>
                ) : (
                  metric.value
                )}
                {metric.denominator && (
                  <span className="ml-1 text-xs font-medium text-muted-foreground">
                    {metric.denominator}
                  </span>
                )}
              </p>
              {metric.delta !== null && metric.delta !== undefined && (
                <DeltaBadge delta={metric.delta} goodWhen={metric.deltaGoodWhen ?? "up"} />
              )}
              {metric.progress && (
                <>
                  <Progress
                    value={metric.progress.percent}
                    className="h-1.5 [&_[data-slot=progress-indicator]]:bg-[var(--kdb-accent)]"
                  />
                  <span className={cn("shrink-0 text-xs font-semibold text-muted-foreground", NUMERIC)}>
                    {metric.progress.label}
                  </span>
                </>
              )}
            </div>
          )}
        </div>
      ))}
    </div>
  );
}
