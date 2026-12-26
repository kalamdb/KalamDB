import { useEffect, useMemo, useState } from "react";
import { Timer } from "lucide-react";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { cn } from "@/lib/utils";
import type { SlowQuery } from "@/services/systemTableService";
import { ICON_CHIP, PANEL } from "./theme";

interface SlowQueriesPanelProps {
  queries: SlowQuery[];
  isLoading?: boolean;
  pageSize?: number;
}

type SlowQueryPriority = "low" | "medium" | "high";

function normalizeDuration(value: unknown): number {
  const duration = typeof value === "number" ? value : Number(value ?? 0);
  return Number.isFinite(duration) ? duration : 0;
}

function getSlowQueryPriority(durationMs: unknown): SlowQueryPriority {
  const duration = normalizeDuration(durationMs);
  if (duration >= 5000) {
    return "high";
  }
  if (duration >= 1000) {
    return "medium";
  }
  return "low";
}

function priorityLabel(priority: SlowQueryPriority): string {
  return priority.charAt(0).toUpperCase() + priority.slice(1);
}

function priorityClassName(priority: SlowQueryPriority): string {
  if (priority === "high") {
    return "bg-destructive/10 text-destructive";
  }
  if (priority === "medium") {
    return "bg-warning/20 text-foreground";
  }
  return "bg-[var(--kdb-glow)] text-[var(--kdb-accent-strong)]";
}

function formatDuration(value: unknown): string {
  const duration = normalizeDuration(value);
  if (duration <= 0) {
    return "-";
  }

  return `${duration.toFixed(duration >= 100 ? 0 : 1)} ms`;
}

function formatTimestamp(value: unknown): string {
  if (typeof value !== "string" || value.trim().length === 0) {
    return "-";
  }

  const parsed = new Date(value);
  if (Number.isNaN(parsed.getTime())) {
    return value;
  }

  return parsed.toLocaleString([], {
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

export function SlowQueriesPanel({ queries, isLoading, pageSize = 10 }: SlowQueriesPanelProps) {
  const sortedQueries = useMemo(
    () => [...queries].sort((left, right) => normalizeDuration(right.timestamp_ms) - normalizeDuration(left.timestamp_ms)),
    [queries],
  );
  const totalPages = Math.max(1, Math.ceil(sortedQueries.length / pageSize));
  const [page, setPage] = useState(1);

  useEffect(() => {
    setPage(1);
  }, [sortedQueries.length]);

  useEffect(() => {
    if (page > totalPages) {
      setPage(totalPages);
    }
  }, [page, totalPages]);

  const pageStart = (page - 1) * pageSize;
  const visibleQueries = sortedQueries.slice(pageStart, pageStart + pageSize);

  return (
    <Card className={cn(PANEL, "gap-4 py-5 lg:col-span-2")}>
      <CardHeader className="px-5">
        <CardTitle className="flex items-center gap-2 text-sm font-semibold">
          <span className={ICON_CHIP}>
            <Timer className="size-4" />
          </span>
          Slow Queries
        </CardTitle>
      </CardHeader>
      <CardContent className="px-5">
        {isLoading ? (
          <div className="flex h-36 items-center justify-center text-sm text-muted-foreground">
            Loading slow queries...
          </div>
        ) : queries.length === 0 ? (
          <div className="flex h-36 items-center justify-center text-sm text-muted-foreground">
            No slow queries recorded.
          </div>
        ) : (
          <div className="overflow-x-auto">
            <Table className="min-w-[760px]">
              <TableHeader>
                <TableRow>
                  <TableHead className="w-[180px]">Timestamp</TableHead>
                  <TableHead>SQL statement</TableHead>
                  <TableHead className="w-[120px]">Time took</TableHead>
                  <TableHead className="w-[120px]">Priority</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {visibleQueries.map((query) => {
                  const priority = getSlowQueryPriority(query.duration_ms);
                  return (
                    <TableRow key={`${query.timestamp_ms}-${query.query}`}>
                      <TableCell>{formatTimestamp(query.timestamp)}</TableCell>
                      <TableCell className="max-w-[680px] whitespace-normal break-words font-mono text-[11px] leading-relaxed">
                        {query.query}
                      </TableCell>
                      <TableCell>{formatDuration(query.duration_ms)}</TableCell>
                      <TableCell>
                        <Badge className={priorityClassName(priority)}>{priorityLabel(priority)}</Badge>
                      </TableCell>
                    </TableRow>
                  );
                })}
              </TableBody>
            </Table>
            <div className="mt-3 flex items-center justify-between gap-2 border-t pt-3 text-xs text-muted-foreground">
              <span>
                Showing {visibleQueries.length} of {sortedQueries.length} latest queries
              </span>
              <div className="flex items-center gap-2">
                <Button
                  variant="outline"
                  size="sm"
                  disabled={page <= 1}
                  onClick={() => setPage((current) => Math.max(1, current - 1))}
                >
                  Previous
                </Button>
                <span>
                  Page {page} / {totalPages}
                </span>
                <Button
                  variant="outline"
                  size="sm"
                  disabled={page >= totalPages}
                  onClick={() => setPage((current) => Math.min(totalPages, current + 1))}
                >
                  Next
                </Button>
              </div>
            </div>
          </div>
        )}
      </CardContent>
    </Card>
  );
}