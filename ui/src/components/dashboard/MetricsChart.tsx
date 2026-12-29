import { useMemo, type ReactNode } from "react";
import {
  AreaChart,
  Area,
  CartesianGrid,
  Legend,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { BarChart3, Braces, Cpu, FileStack, MessageSquare, Wifi, type LucideIcon } from "lucide-react";
import { Card, CardHeader, CardTitle, CardContent } from "@/components/ui/card";
import { cn } from "@/lib/utils";
import type { DashboardMetricSample } from "@/services/systemTableService";
import {
  ACCENT,
  AXIS_TICK,
  CHART_GRID,
  ICON_CHIP,
  PANEL,
  SERIES_FILES,
  SERIES_MEMORY,
  chartTooltipStyle,
} from "./theme";
import { timeLabelFormatters } from "./timeLabels";

interface TimeSeriesData {
  time: string;
  timestamp: number;
  [key: string]: string | number;
}

interface MetricsChartProps {
  data: DashboardMetricSample[];
  isLoading?: boolean;
  trailingPanel?: ReactNode;
}

function formatRateValue(value: number | string): string {
  const numeric = Number(value);
  if (!Number.isFinite(numeric)) return "0";
  return numeric.toLocaleString(undefined, { maximumFractionDigits: 2 });
}

function formatMetricTooltip(value: number | string, name: string | number | undefined): string {
  const formatted = formatRateValue(value);
  const label = String(name);
  if (label === "Bytes/s" || label === "MB/s") return `${formatted} ${label}`;
  return label.includes("/s") ? `${formatted}/s` : formatted;
}

const SUBSCRIPTION_BYTES_PER_SECOND = "subscription_bytes_delivered_per_second";
const BYTES_PER_MEBIBYTE = 1024 * 1024;

export function subscriptionDeliveryScale(values: number[]): { divisor: number; name: "Bytes/s" | "MB/s" } {
  const max = values.reduce((highest, value) => (Number.isFinite(value) && value > highest ? value : highest), 0);
  if (max >= BYTES_PER_MEBIBYTE) return { divisor: BYTES_PER_MEBIBYTE, name: "MB/s" };
  return { divisor: 1, name: "Bytes/s" };
}

function ChartCard({ title, icon: Icon, children }: { title: string; icon: LucideIcon; children: ReactNode }) {
  return (
    <Card className={cn(PANEL, "gap-0 py-5")}>
      <CardHeader className="px-5">
        <CardTitle className="flex items-center gap-2 text-sm font-semibold">
          <span className={ICON_CHIP}>
            <Icon className="size-4" />
          </span>
          {title}
        </CardTitle>
      </CardHeader>
      <CardContent className="h-72 px-5 pt-4">{children}</CardContent>
    </Card>
  );
}

export function buildMetricChartData(data: DashboardMetricSample[]): TimeSeriesData[] {
  if (!data || data.length === 0) return [];

  const sorted = [...data]
    .filter((row) => Number.isFinite(row.sampled_at) && row.sampled_at > 0)
    .sort((a, b) => a.sampled_at - b.sampled_at);
  const labels = timeLabelFormatters(sorted.map((row) => Math.floor(row.sampled_at / 1000) * 1000));

  return sorted.map((row) => {
    const ts = Math.floor(row.sampled_at / 1000) * 1000;
    const point: TimeSeriesData = { time: labels.axis(ts), timestamp: ts };

    for (const [key, value] of Object.entries(row)) {
      if (key !== "sampled_at" && typeof value === "number") {
        point[key] = value;
      }
    }

    return point;
  });
}

export function MetricsChart({ data, isLoading, trailingPanel }: MetricsChartProps) {
  const chartData = useMemo(() => buildMetricChartData(data), [data]);
  const timeLabels = useMemo(
    () => timeLabelFormatters(chartData.map((point) => point.timestamp)),
    [chartData],
  );
  const subscriptionDelivery = useMemo(() => {
    const values = chartData.map((point) => Number(point[SUBSCRIPTION_BYTES_PER_SECOND]));
    return subscriptionDeliveryScale(values);
  }, [chartData]);
  const connectionData = useMemo(
    () =>
      chartData.map((point) => {
        const raw = Number(point[SUBSCRIPTION_BYTES_PER_SECOND]);
        return {
          ...point,
          subscription_delivery_display: Number.isFinite(raw) ? raw / subscriptionDelivery.divisor : raw,
        };
      }),
    [chartData, subscriptionDelivery],
  );
  const gridClassName = "grid grid-cols-1 gap-4 lg:grid-cols-2";

  if (isLoading) {
    return (
      <div className={gridClassName}>
        <Card className={cn(PANEL, "h-96 flex items-center justify-center text-muted-foreground")}>
          Loading query activity...
        </Card>
        <Card className={cn(PANEL, "h-96 flex items-center justify-center text-muted-foreground")}>
          Loading connection metrics...
        </Card>
        <Card className={cn(PANEL, "h-96 flex items-center justify-center text-muted-foreground")}>
          Loading pub/sub metrics...
        </Card>
        <Card className={cn(PANEL, "h-96 flex items-center justify-center text-muted-foreground")}>
          Loading resource metrics...
        </Card>
        <Card className={cn(PANEL, "h-96 flex items-center justify-center text-muted-foreground")}>
          Loading storage metrics...
        </Card>
        <Card className={cn(PANEL, "h-96 flex items-center justify-center text-muted-foreground")}>
          Loading function metrics...
        </Card>
        {trailingPanel}
      </div>
    );
  }

  if (chartData.length === 0) {
    return (
      <div className={gridClassName}>
        <Card className={cn(PANEL, "h-64 flex items-center justify-center text-muted-foreground")}>
          No historical metric data available yet.
        </Card>
        {trailingPanel}
      </div>
    );
  }

  return (
    <div className={gridClassName}>
      <ChartCard title="SQL Query Activity" icon={BarChart3}>
        <ResponsiveContainer width="100%" height="100%">
          <LineChart data={chartData} margin={{ top: 10, right: 30, left: 0, bottom: 0 }}>
            <CartesianGrid strokeDasharray="3 3" vertical={false} stroke={CHART_GRID} />
            <XAxis dataKey="timestamp" type="number" domain={["dataMin", "dataMax"]} tickFormatter={timeLabels.axis} tick={AXIS_TICK} stroke={CHART_GRID} tickMargin={10} minTickGap={30} />
            <YAxis tick={AXIS_TICK} stroke={CHART_GRID} tickFormatter={formatRateValue} />
            <Tooltip formatter={(value) => formatRateValue(value as number)} labelFormatter={(value) => timeLabels.tooltip(Number(value))} contentStyle={chartTooltipStyle} />
            <Legend iconType="circle" iconSize={8} wrapperStyle={{ paddingTop: 12, fontSize: 12 }} />
            <Line type="step" dataKey="select_queries_per_second" name="Selects/s" stroke={SERIES_MEMORY} strokeWidth={2} dot={false} connectNulls />
            <Line type="step" dataKey="insert_queries_per_second" name="Inserts/s" stroke={SERIES_FILES} strokeWidth={2} dot={false} connectNulls />
            <Line type="step" dataKey="update_queries_per_second" name="Updates/s" stroke="#f59e0b" strokeWidth={2} dot={false} connectNulls />
            <Line type="step" dataKey="delete_queries_per_second" name="Deletes/s" stroke="#dc2626" strokeWidth={2} dot={false} connectNulls />
          </LineChart>
        </ResponsiveContainer>
      </ChartCard>

      <ChartCard title="Connections & Subscriptions" icon={Wifi}>
        <ResponsiveContainer width="100%" height="100%">
          <LineChart data={connectionData} margin={{ top: 10, right: 30, left: 0, bottom: 0 }}>
            <CartesianGrid strokeDasharray="3 3" vertical={false} stroke={CHART_GRID} />
            <XAxis dataKey="timestamp" type="number" domain={["dataMin", "dataMax"]} tickFormatter={timeLabels.axis} tick={AXIS_TICK} stroke={CHART_GRID} tickMargin={10} minTickGap={30} />
            <YAxis yAxisId="count" tick={AXIS_TICK} stroke={CHART_GRID} allowDecimals={false} />
            <YAxis yAxisId="rate" orientation="right" tick={AXIS_TICK} stroke={CHART_GRID} tickFormatter={formatRateValue} />
            <Tooltip formatter={(value, name) => formatMetricTooltip(value as number, name)} labelFormatter={(value) => timeLabels.tooltip(Number(value))} contentStyle={chartTooltipStyle} />
            <Legend iconType="circle" iconSize={8} wrapperStyle={{ paddingTop: 12, fontSize: 12 }} />
            <Line yAxisId="count" type="monotone" dataKey="active_connections" name="Connections" stroke={SERIES_FILES} strokeWidth={2} dot={false} connectNulls activeDot={{ r: 4 }} />
            <Line yAxisId="count" type="monotone" dataKey="active_subscriptions" name="Subscriptions" stroke={ACCENT} strokeWidth={2} dot={false} connectNulls activeDot={{ r: 4 }} />
            <Line yAxisId="rate" type="step" dataKey="subscription_changes_delivered_per_second" name="Changes/s" stroke="#0891b2" strokeWidth={2} dot={false} connectNulls />
            <Line yAxisId="rate" type="step" dataKey="subscription_delivery_display" name={subscriptionDelivery.name} stroke={SERIES_MEMORY} strokeWidth={2} dot={false} connectNulls />
          </LineChart>
        </ResponsiveContainer>
      </ChartCard>

      <ChartCard title="Pub/Sub Consumers" icon={MessageSquare}>
        <ResponsiveContainer width="100%" height="100%">
          <LineChart data={chartData} margin={{ top: 10, right: 30, left: 0, bottom: 0 }}>
            <CartesianGrid strokeDasharray="3 3" vertical={false} stroke={CHART_GRID} />
            <XAxis dataKey="timestamp" type="number" domain={["dataMin", "dataMax"]} tickFormatter={timeLabels.axis} tick={AXIS_TICK} stroke={CHART_GRID} tickMargin={10} minTickGap={30} />
            <YAxis yAxisId="rate" tick={AXIS_TICK} stroke={CHART_GRID} tickFormatter={formatRateValue} />
            <Tooltip formatter={(value, name) => formatMetricTooltip(value as number, name)} labelFormatter={(value) => timeLabels.tooltip(Number(value))} contentStyle={chartTooltipStyle} />
            <Legend iconType="circle" iconSize={8} wrapperStyle={{ paddingTop: 12, fontSize: 12 }} />
            <Line yAxisId="rate" type="step" dataKey="pubsub_messages_consumed_per_second" name="Msg/s" stroke={ACCENT} strokeWidth={2} dot={false} connectNulls />
            <Line yAxisId="rate" type="step" dataKey="pubsub_messages_consumed_peak_per_second" name="Peak Msg/s" stroke="#f59e0b" strokeDasharray="5 5" strokeWidth={2} dot={false} connectNulls />
            <Line yAxisId="rate" type="step" dataKey="pubsub_kb_consumed_per_second" name="KB/s" stroke={SERIES_MEMORY} strokeWidth={2} dot={false} connectNulls />
          </LineChart>
        </ResponsiveContainer>
      </ChartCard>

      <ChartCard title="Resource Usage" icon={Cpu}>
        <ResponsiveContainer width="100%" height="100%">
          <AreaChart data={chartData} margin={{ top: 10, right: 30, left: 0, bottom: 0 }}>
            <CartesianGrid strokeDasharray="3 3" vertical={false} stroke={CHART_GRID} />
            <XAxis dataKey="timestamp" type="number" domain={["dataMin", "dataMax"]} tickFormatter={timeLabels.axis} tick={AXIS_TICK} stroke={CHART_GRID} tickMargin={10} minTickGap={30} />
            <YAxis yAxisId="memory" tick={AXIS_TICK} stroke={CHART_GRID} />
            <YAxis yAxisId="cpu" orientation="right" tick={AXIS_TICK} stroke={CHART_GRID} domain={[0, 100]} />
            <YAxis yAxisId="files" orientation="right" hide />
            <Tooltip labelFormatter={(value) => timeLabels.tooltip(Number(value))} contentStyle={chartTooltipStyle} />
            <Legend iconType="circle" iconSize={8} wrapperStyle={{ paddingTop: 12, fontSize: 12 }} />
            <Area yAxisId="memory" type="monotone" dataKey="memory_usage_mb" name="Usage (MB)" stroke={SERIES_MEMORY} fill={SERIES_MEMORY} fillOpacity={0.16} connectNulls />
            <Area yAxisId="memory" type="monotone" dataKey="memory_rss_mb" name="RSS (MB)" stroke="#0284c7" fill="#0284c7" fillOpacity={0.12} connectNulls />
            <Area yAxisId="cpu" type="monotone" dataKey="cpu_usage_percent" name="CPU (%)" stroke="#f97316" fill="#f97316" fillOpacity={0.16} connectNulls />
            <Line yAxisId="files" type="monotone" dataKey="open_files_total" name="Files Total" stroke="#0891b2" strokeWidth={2} dot={false} connectNulls />
            <Line yAxisId="files" type="monotone" dataKey="open_files_directories" name="File Directories" stroke={ACCENT} strokeWidth={2} dot={false} connectNulls />
          </AreaChart>
        </ResponsiveContainer>
      </ChartCard>

      <ChartCard title="Functions" icon={Braces}>
        <ResponsiveContainer width="100%" height="100%">
          <LineChart data={chartData} margin={{ top: 10, right: 30, left: 0, bottom: 0 }}>
            <CartesianGrid strokeDasharray="3 3" vertical={false} stroke={CHART_GRID} />
            <XAxis dataKey="timestamp" type="number" domain={["dataMin", "dataMax"]} tickFormatter={timeLabels.axis} tick={AXIS_TICK} stroke={CHART_GRID} tickMargin={10} minTickGap={30} />
            <YAxis yAxisId="count" tick={AXIS_TICK} stroke={CHART_GRID} allowDecimals={false} />
            <YAxis yAxisId="rate" orientation="right" tick={AXIS_TICK} stroke={CHART_GRID} tickFormatter={formatRateValue} />
            <Tooltip formatter={(value, name) => formatMetricTooltip(value as number, name)} labelFormatter={(value) => timeLabels.tooltip(Number(value))} contentStyle={chartTooltipStyle} />
            <Legend iconType="circle" iconSize={8} wrapperStyle={{ paddingTop: 12, fontSize: 12 }} />
            <Line yAxisId="rate" type="step" dataKey="function_invocations_per_second" name="Invocations/s" stroke={SERIES_MEMORY} strokeWidth={2} dot={false} connectNulls />
            <Line yAxisId="count" type="monotone" dataKey="functions_deployed" name="Deployed" stroke={SERIES_FILES} strokeWidth={2} dot={false} connectNulls />
            <Line yAxisId="count" type="monotone" dataKey="function_active_runs" name="Running" stroke={ACCENT} strokeWidth={2} dot={false} connectNulls />
            <Line yAxisId="count" type="monotone" dataKey="function_instances_active" name="Active" stroke="#db2777" strokeWidth={2} dot={false} connectNulls />
            <Line yAxisId="count" type="monotone" dataKey="function_instances_idle" name="Idle" stroke="#64748b" strokeWidth={2} dot={false} connectNulls />
            <Line yAxisId="count" type="monotone" dataKey="function_instances_total" name="Total" stroke="#f59e0b" strokeWidth={2} dot={false} connectNulls />
          </LineChart>
        </ResponsiveContainer>
      </ChartCard>

      <ChartCard title="Manifest & Parquet Rates" icon={FileStack}>
        <ResponsiveContainer width="100%" height="100%">
          <LineChart data={chartData} margin={{ top: 10, right: 30, left: 0, bottom: 0 }}>
            <CartesianGrid strokeDasharray="3 3" vertical={false} stroke={CHART_GRID} />
            <XAxis dataKey="timestamp" type="number" domain={["dataMin", "dataMax"]} tickFormatter={timeLabels.axis} tick={AXIS_TICK} stroke={CHART_GRID} tickMargin={10} minTickGap={30} />
            <YAxis yAxisId="count" tick={AXIS_TICK} stroke={CHART_GRID} allowDecimals={false} />
            <YAxis yAxisId="rate" orientation="right" tick={AXIS_TICK} stroke={CHART_GRID} tickFormatter={formatRateValue} />
            <Tooltip formatter={(value, name) => name === "Manifest Count" ? formatRateValue(value as number) : `${formatRateValue(value as number)}/s`} labelFormatter={(value) => timeLabels.tooltip(Number(value))} contentStyle={chartTooltipStyle} />
            <Legend iconType="circle" iconSize={8} wrapperStyle={{ paddingTop: 12, fontSize: 12 }} />
            <Line yAxisId="count" type="step" dataKey="manifest_cache_rocksdb_entries" name="Manifest Count" stroke={SERIES_FILES} strokeWidth={2} dot={false} connectNulls />
            <Line yAxisId="count" type="step" dataKey="flush_operations_total" name="Flush Count" stroke="#0f766e" strokeWidth={2} dot={false} connectNulls />
            <Line yAxisId="rate" type="step" dataKey="manifest_writes_per_second" name="Manifest Writes/s" stroke={ACCENT} strokeWidth={2} dot={false} connectNulls />
            <Line yAxisId="rate" type="step" dataKey="manifest_reads_per_second" name="Manifest Reads/s" stroke="#f59e0b" strokeWidth={2} dot={false} connectNulls />
            <Line yAxisId="rate" type="step" dataKey="parquet_files_written_per_second" name="Parquet Written/s" stroke={SERIES_MEMORY} strokeDasharray="6 4" strokeWidth={2} dot={false} connectNulls />
            <Line yAxisId="rate" type="step" dataKey="parquet_files_read_per_second" name="Parquet Read/s" stroke="#dc2626" strokeDasharray="6 4" strokeWidth={2} dot={false} connectNulls />
          </LineChart>
        </ResponsiveContainer>
      </ChartCard>

      {trailingPanel}
    </div>
  );
}
