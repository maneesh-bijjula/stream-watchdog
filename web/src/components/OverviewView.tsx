import {
  Activity,
  AlertTriangle,
  Cpu,
  Database,
  Play,
  ShieldCheck,
  Zap,
} from "lucide-react";
import type {
  ChunkSummary,
  EngineStats,
  ReplayScenario,
  SegmentStatus,
  WatchdogReport,
  WatermarkSnapshot,
} from "../types";

interface Props {
  stats: EngineStats;
  watermarks: WatermarkSnapshot;
  watchdog: WatchdogReport;
  chunks: ChunkSummary[];
  segments: SegmentStatus | null;
  scenarios: ReplayScenario[];
  busyScenario: string | null;
  onInjectScenario: (id: string) => void;
  onSelectChunk: (id: number) => void;
}

export function OverviewView({
  stats,
  watermarks,
  watchdog,
  chunks,
  segments,
  scenarios,
  busyScenario,
  onInjectScenario,
  onSelectChunk,
}: Props) {
  const a = stats.accounting;
  const c = stats.compression;
  const totalOut = Math.max(1, a.ingested);
  const segBars = [
    { label: "accepted", val: a.accepted, color: "bg-emerald-500" },
    { label: "rolled_up", val: a.rolled_up, color: "bg-cyan-500" },
    { label: "side_output", val: a.side_output, color: "bg-violet-500" },
    { label: "deduped", val: a.deduped, color: "bg-sky-500" },
    { label: "shed", val: a.shed, color: "bg-amber-500" },
    { label: "quarantined", val: a.quarantined, color: "bg-rose-500" },
    { label: "late_dropped", val: a.late_dropped, color: "bg-orange-500" },
    { label: "invalid", val: a.invalid, color: "bg-slate-500" },
  ];

  const memPct = Math.min(
    100,
    (watchdog.estimated_memory_bytes / Math.max(1, watchdog.max_memory_bytes)) * 100
  );

  return (
    <div className="space-y-4">
      <div className="grid grid-cols-2 lg:grid-cols-5 gap-3">
        <KpiCard
          label="Samples Ingested"
          value={a.ingested.toLocaleString()}
          sub={`${a.deduped.toLocaleString()} retries deduped`}
          icon={<Activity className="w-4 h-4 text-cyan-400" />}
        />
        <KpiCard
          label="Active Series"
          value={stats.active_series.toLocaleString()}
          sub={`of ${stats.max_series.toLocaleString()} hard cap`}
          icon={<Database className="w-4 h-4 text-emerald-400" />}
        />
        <KpiCard
          label="Gorilla vs Chimp"
          value={`${c.bytes_per_sample.toFixed(2)} B/s`}
          sub={`Chimp ${c.chimp_bytes_per_sample.toFixed(2)} B/s · ${c.ratio_vs_raw.toFixed(1)}×`}
          icon={<Cpu className="w-4 h-4 text-violet-400" />}
        />
        <KpiCard
          label="Watermark Guard"
          value={`${watermarks.poison_quarantined_count} poison`}
          sub={`${watermarks.idle_evicted_count} idle evicted · holdback ${watermarks.holdback_partition ?? "none"}`}
          icon={<AlertTriangle className="w-4 h-4 text-amber-400" />}
          accent={watermarks.poison_quarantined_count > 0 ? "text-amber-300" : undefined}
        />
        <KpiCard
          label="Accounting Drift"
          value={a.drift.toString()}
          sub={a.drift === 0 ? "Strict conservation verified" : "Drift detected"}
          icon={<ShieldCheck className="w-4 h-4 text-emerald-400" />}
          accent={a.drift === 0 ? "text-emerald-400" : "text-rose-400"}
        />
      </div>

      <div className="panel p-4">
        <div className="flex items-center justify-between mb-2.5">
          <div className="text-xs font-semibold uppercase tracking-wider text-slate-400">
            Zero-Silent-Drop Outcome Distribution
          </div>
          <div className="font-mono text-xs text-slate-400 tabular-nums">
            {a.accepted + a.rolled_up + a.side_output + a.late_dropped + a.shed + a.quarantined + a.deduped + a.invalid} / {a.ingested} accounted
          </div>
        </div>
        <div className="h-3 w-full rounded bg-slate-900 overflow-hidden flex gap-px border border-slate-800">
          {segBars
            .filter((s) => s.val > 0)
            .map((s) => (
              <div
                key={s.label}
                className={`${s.color} h-full transition-all duration-300`}
                style={{ width: `${Math.max(1.2, (s.val / totalOut) * 100)}%` }}
                title={`${s.label}: ${s.val.toLocaleString()}`}
              />
            ))}
        </div>
        <div className="mt-3 flex flex-wrap gap-x-5 gap-y-1.5 text-xs font-mono">
          {segBars.map((s) => (
            <div key={s.label} className="flex items-center gap-1.5 text-slate-300 tabular-nums">
              <span className={`w-2 h-2 rounded-xs ${s.color}`} />
              <span className="text-slate-400">{s.label}</span>
              <span className="font-semibold">{s.val.toLocaleString()}</span>
            </div>
          ))}
        </div>
      </div>

      <div className="grid grid-cols-1 xl:grid-cols-3 gap-4">
        <div className="panel p-4 xl:col-span-2">
          <div className="flex items-center justify-between mb-3">
            <div>
              <h2 className="text-sm font-semibold text-slate-100">
                Recent Sealed Chunks — Gorilla vs Chimp Race
              </h2>
              <p className="text-xs text-slate-400">
                Click any chunk to open its sample-by-sample Bit-Strip X-Ray & 0-ULP proof.
              </p>
            </div>
            <div className="flex gap-2 font-mono text-xs tabular-nums">
              <span className="px-2 py-0.5 rounded bg-cyan-500/15 text-cyan-300 border border-cyan-500/30">
                Gorilla wins {c.gorilla_wins}
              </span>
              <span className="px-2 py-0.5 rounded bg-violet-500/15 text-violet-300 border border-violet-500/30">
                Chimp wins {c.chimp_wins}
              </span>
            </div>
          </div>
          <div className="overflow-x-auto">
            <table className="w-full text-xs font-mono">
              <thead>
                <tr className="text-left text-slate-400 border-b border-slate-800">
                  <th className="py-2 pr-3 font-medium">ID</th>
                  <th className="py-2 pr-3 font-medium">Series</th>
                  <th className="py-2 pr-3 font-medium text-right">Samples</th>
                  <th className="py-2 pr-3 font-medium text-right">Raw</th>
                  <th className="py-2 pr-3 font-medium text-right">Gorilla</th>
                  <th className="py-2 pr-3 font-medium text-right">Chimp</th>
                  <th className="py-2 pr-3 font-medium text-right">B/s</th>
                  <th className="py-2 font-medium text-right">Winner</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70 tabular-nums">
                {chunks.slice(0, 8).map((ch) => (
                  <tr
                    key={ch.chunk_id}
                    onClick={() => onSelectChunk(ch.chunk_id)}
                    className="hover:bg-slate-800/50 cursor-pointer transition-colors"
                  >
                    <td className="py-2 pr-3 text-cyan-400">#{ch.chunk_id}</td>
                    <td className="py-2 pr-3 text-slate-200 max-w-[260px] truncate" title={ch.series_key}>
                      {ch.series_key}
                    </td>
                    <td className="py-2 pr-3 text-right text-slate-300">{ch.sample_count}</td>
                    <td className="py-2 pr-3 text-right text-slate-500">{ch.raw_bytes}B</td>
                    <td className="py-2 pr-3 text-right text-cyan-300">{ch.compressed_bytes}B</td>
                    <td className="py-2 pr-3 text-right text-violet-300">{ch.chimp_bytes}B</td>
                    <td className="py-2 pr-3 text-right text-emerald-300">{ch.bytes_per_sample.toFixed(2)}</td>
                    <td className="py-2 text-right">
                      <span
                        className={`px-1.5 py-0.5 rounded text-[10px] uppercase font-semibold ${
                          ch.codec_winner === "chimp"
                            ? "bg-violet-500/20 text-violet-300"
                            : "bg-cyan-500/20 text-cyan-300"
                        }`}
                      >
                        {ch.codec_winner}
                      </span>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="space-y-4">
          <div className="panel p-4">
            <div className="flex items-center gap-2 mb-3">
              <Zap className="w-4 h-4 text-amber-400" />
              <h2 className="text-sm font-semibold text-slate-100">Live Incident Injector</h2>
            </div>
            <div className="grid grid-cols-1 gap-1.5">
              {scenarios.map((sc) => (
                <button
                  key={sc.id}
                  onClick={() => onInjectScenario(sc.id)}
                  disabled={busyScenario !== null}
                  className="flex items-center justify-between text-left px-3 py-2 rounded border border-slate-800 bg-slate-900/60 hover:border-cyan-500/50 hover:bg-slate-800/70 transition-colors disabled:opacity-50"
                >
                  <div className="min-w-0 pr-2">
                    <div className="font-mono text-xs text-slate-100 truncate">{sc.id}</div>
                    <div className="text-[11px] text-slate-400 truncate">{sc.description}</div>
                  </div>
                  <Play className="w-3.5 h-3.5 text-cyan-400 shrink-0" />
                </button>
              ))}
            </div>
          </div>

          <div className="panel p-4 space-y-3">
            <div className="flex items-center justify-between">
              <span className="text-xs font-semibold uppercase tracking-wider text-slate-400">
                Memory Breaker & WAL
              </span>
              <span
                className={`font-mono text-[10px] px-1.5 py-0.5 rounded uppercase ${
                  watchdog.memory_breaker_open
                    ? "bg-rose-500/20 text-rose-300"
                    : "bg-emerald-500/15 text-emerald-300"
                }`}
              >
                {watchdog.memory_breaker_open ? "open" : "closed"}
              </span>
            </div>
            <div>
              <div className="flex justify-between font-mono text-xs text-slate-300 tabular-nums mb-1">
                <span>{(watchdog.estimated_memory_bytes / 1024 / 1024).toFixed(2)} MiB</span>
                <span className="text-slate-500">
                  / {(watchdog.max_memory_bytes / 1024 / 1024).toFixed(0)} MiB ({memPct.toFixed(1)}%)
                </span>
              </div>
              <div className="h-2 rounded bg-slate-900 border border-slate-800 overflow-hidden">
                <div
                  className="h-full bg-gradient-to-r from-emerald-500 via-cyan-500 to-amber-500"
                  style={{ width: `${Math.max(2, memPct)}%` }}
                />
              </div>
            </div>
            <div className="grid grid-cols-3 gap-2 font-mono text-[11px] tabular-nums pt-1 border-t border-slate-800/80">
              <div>
                <div className="text-slate-500">OOO Penalty</div>
                <div className="text-slate-200 font-semibold">{c.ooo_penalty_ratio.toFixed(2)}×</div>
              </div>
              <div>
                <div className="text-slate-500">WAL Corrupt</div>
                <div className="text-emerald-400 font-semibold">
                  {segments?.wal_corrupt_frames ?? 0}
                </div>
              </div>
              <div>
                <div className="text-slate-500">Revisions</div>
                <div className="text-violet-300 font-semibold">{stats.revisions_buffered}</div>
              </div>
            </div>
          </div>
        </div>
      </div>
    </div>
  );
}

function KpiCard({
  label,
  value,
  sub,
  icon,
  accent,
}: {
  label: string;
  value: string;
  sub: string;
  icon: React.ReactNode;
  accent?: string;
}) {
  return (
    <div className="panel p-3.5">
      <div className="flex items-center justify-between mb-1.5">
        <span className="text-[11px] font-medium uppercase tracking-wider text-slate-400">
          {label}
        </span>
        {icon}
      </div>
      <div className={`text-xl font-semibold font-mono tabular-nums ${accent ?? "text-slate-100"}`}>
        {value}
      </div>
      <div className="text-[11px] text-slate-400 mt-0.5 truncate">{sub}</div>
    </div>
  );
}
