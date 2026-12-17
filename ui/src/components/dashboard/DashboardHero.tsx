import type { ReactNode } from "react";
import { NavLink } from "react-router-dom";
import { BadgeCheck, Database, Radio, SquareTerminal, Table2, Users } from "lucide-react";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent } from "@/components/ui/card";
import { HeroGraphic, HeroLinks } from "./HeroGraphic";
import { HeroMetricStrip, type HeroMetric } from "./HeroMetricStrip";

interface DashboardHeroProps {
  username: string;
  serverVersion?: string;
  actions?: ReactNode;
  metrics: HeroMetric[];
  isMetricsLoading?: boolean;
}

const CAPABILITIES = [
  { label: "PostgreSQL Compatible", icon: Database },
  { label: "Realtime (Pub/Sub)", icon: Radio },
  { label: "Per-tenant USER tables", icon: Users },
];

export function DashboardHero({
  username,
  serverVersion,
  actions,
  metrics,
  isMetricsLoading,
}: DashboardHeroProps) {
  const version = serverVersion
    ? serverVersion.startsWith("v")
      ? serverVersion
      : `v${serverVersion}`
    : null;

  return (
    <Card className="kdb-panel gap-0 py-0">
      <CardContent className="relative grid px-0 xl:grid-cols-[minmax(0,1fr)_auto]">
        <div className="kdb-hero-wash pointer-events-none absolute inset-0" aria-hidden />
        <div className="kdb-hero-grid pointer-events-none absolute inset-0" aria-hidden />

        <div className="relative flex flex-col justify-center gap-5 px-5 py-6 lg:px-8">
          <div>
            <h1 className="text-2xl font-semibold leading-tight tracking-tight text-foreground lg:text-3xl">
              KalamDB for <span className="text-[var(--kdb-accent-strong)]">AI Agents</span>
            </h1>
            <p className="mt-2 text-sm text-muted-foreground">
              Welcome back, {username}. Manage, monitor, and operate your KalamDB instance in real time.
            </p>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            {version && (
              <Badge
                variant="secondary"
                className="h-6 border-[var(--kdb-accent-line)] px-2.5 text-[11px] bg-[var(--kdb-accent-soft)] text-[var(--kdb-accent-strong)]"
              >
                <BadgeCheck data-icon="inline-start" />
                {version}
              </Badge>
            )}
            {CAPABILITIES.map((capability) => (
              <Badge key={capability.label} variant="outline" className="h-6 px-2.5 text-[11px]">
                <capability.icon data-icon="inline-start" />
                {capability.label}
              </Badge>
            ))}
          </div>

          <HeroLinks className="xl:hidden" />

          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex items-center gap-2">
              <Button asChild variant="brand" size="lg" className="px-3 shadow-sm">
                <NavLink to="/sql">
                  <SquareTerminal data-icon="inline-start" />
                  SQL Studio
                </NavLink>
              </Button>
              <Button asChild variant="outline" size="lg" className="bg-[var(--kdb-surface)] px-3 shadow-xs">
                <NavLink to="/sql">
                  <Table2 data-icon="inline-start" />
                  Browse Tables
                </NavLink>
              </Button>
            </div>
            {actions}
          </div>
        </div>

        <div className="relative hidden items-center overflow-hidden border-l px-5 xl:flex">
          <HeroGraphic />
        </div>
      </CardContent>

      <HeroMetricStrip metrics={metrics} isLoading={isMetricsLoading} />
    </Card>
  );
}
