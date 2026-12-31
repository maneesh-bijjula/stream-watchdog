import { useState } from "react";
import { Check, Copy, Eye, ShieldAlert, Sparkles } from "lucide-react";
import type { WatchdogReport } from "../types";

interface Props {
  watchdog: WatchdogReport;
  promYaml: string;
  onToggleShadow: (enabled: boolean) => void;
  onApplyRollup: (metric: string, label: string) => void;
}

const FSM_STATES = ["normal", "warn", "rollup", "shed", "quarantine"] as const;

export function CardinalityView({
  watchdog,
  promYaml,
  onToggleShadow,
  onApplyRollup,
}: Props) {
  const [selectedMetric, setSelectedMetric] = useState<string>("");
  const [copied, setCopied] = useState(false);

  const activeMetric =
    watchdog.metrics.find((m) => m.metric === selectedMetric) ?? watchdog.metrics[0];
  const shadowOn = watchdog.metrics.some((m) => m.shadow_dry_run_active);

  const handleCopy = () => {
    void navigator.clipboard.writeText(promYaml);
    setCopied(true);
    setTimeout(() => setCopied(false), 1800);
  };

  return (
    <div className="space-y-3">
      <div className="panel px-4 py-2.5 flex flex-wrap items-center justify-between gap-3">
        <div>
          <h2 className="text-sm font-semibold text-slate-100">
            Marginal Drop-One-Label Cardinality Lab
          </h2>
          <p className="text-xs text-slate-400">
            Detects combinatorial cross-products & correlated 1:1 labels (<code className="font-mono text-slate-300">pod_ip</code> vs <code className="font-mono text-slate-300">container_id</code>) via drop-one HLL sketches.
          </p>
        </div>
        <button
          onClick={() => onToggleShadow(!shadowOn)}
          className={`inline-flex items-center gap-2 px-3 py-1.5 rounded text-xs font-mono border transition-colors ${
            shadowOn
              ? "bg-amber-500/20 text-amber-300 border-amber-500/40"
              : "bg-slate-900 text-slate-300 border-slate-700 hover:border-cyan-500/50"
          }`}
        >
          <Eye className="w-3.5 h-3.5" />
          Shadow Dry-Run: {shadowOn ? "ON" : "OFF"}
        </button>
      </div>

      <div className="grid grid-cols-1 xl:grid-cols-3 gap-3">
        <div className="panel p-3 space-y-1 max-h-[370px] overflow-y-auto">
          <div className="text-[11px] font-semibold uppercase tracking-wider text-slate-400 mb-1">
            Tracked Metrics ({watchdog.metrics.length})
          </div>
          {watchdog.metrics.map((m) => {
            const isSel = activeMetric?.metric === m.metric;
            return (
              <button
                key={m.metric}
                onClick={() => setSelectedMetric(m.metric)}
                className={`w-full text-left px-2.5 py-1.5 rounded border transition-colors ${
                  isSel
                    ? "bg-slate-800/80 border-cyan-500/60"
                    : "bg-slate-900/50 border-slate-800 hover:border-slate-700"
                }`}
              >
                <div className="flex items-center justify-between gap-2">
                  <span className="font-mono text-xs text-slate-100 truncate">{m.metric}</span>
                  <StateBadge state={m.state} />
                </div>
                <div className="mt-1.5 flex items-center justify-between font-mono text-[11px] text-slate-400 tabular-nums">
                  <span>{m.active_series} / {m.budget} series</span>
                  <span>{m.utilization_pct.toFixed(1)}%</span>
                </div>
                <div className="mt-1 h-1.5 rounded bg-slate-950 overflow-hidden">
                  <div
                    className={`h-full ${
                      m.utilization_pct >= 95
                        ? "bg-rose-500"
                        : m.utilization_pct >= 80
                          ? "bg-amber-400"
                          : m.utilization_pct >= 60
                            ? "bg-cyan-400"
                            : "bg-emerald-500"
                    }`}
                    style={{ width: `${Math.min(100, Math.max(2, m.utilization_pct))}%` }}
                  />
                </div>
              </button>
            );
          })}
        </div>

        <div className="panel p-3.5 xl:col-span-2 space-y-2.5">
          {activeMetric ? (
            <>
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div>
                  <div className="font-mono text-base font-semibold text-slate-100">
                    {activeMetric.metric}
                  </div>
                  <div className="text-xs text-slate-400 font-mono tabular-nums mt-0.5">
                    HLL est: {activeMetric.full_series_hll_est} series · Shadow projected:{" "}
                    <span className="text-emerald-300">{activeMetric.shadow_projected_series}</span>{" "}
                    (−{activeMetric.shadow_reduction_pct.toFixed(1)}%)
                  </div>
                </div>
                <div className="flex items-center gap-1">
                  {FSM_STATES.map((st) => (
                    <span
                      key={st}
                      className={`px-2 py-0.5 rounded font-mono text-[10px] uppercase border ${
                        activeMetric.state === st
                          ? "bg-cyan-500/20 text-cyan-200 border-cyan-500/50 font-semibold"
                          : "bg-slate-900/60 text-slate-500 border-slate-800"
                      }`}
                    >
                      {st}
                    </span>
                  ))}
                </div>
              </div>

              <div className="space-y-1.5">
                <div className="text-xs font-semibold uppercase tracking-wider text-slate-400">
                  Marginal Series Reduction If Label Is Dropped / Rolled Up
                </div>
                {activeMetric.attributions.length === 0 ? (
                  <div className="text-xs text-slate-500 font-mono py-3">
                    No non-protected label keys observed yet.
                  </div>
                ) : (
                  activeMetric.attributions.map((attr) => {
                    const isToxic = attr.marginal_reduction_pct >= 50;
                    return (
                      <div key={attr.label_key} className="space-y-1">
                        <div className="flex items-center justify-between text-xs font-mono">
                          <div className="flex items-center gap-2">
                            <span className="text-slate-100 font-medium">{attr.label_key}</span>
                            <span className="text-slate-500 text-[11px] tabular-nums">
                              ~{attr.distinct_values_est} distinct
                            </span>
                            {isToxic && (
                              <span className="inline-flex items-center gap-1 px-1.5 py-0.5 rounded text-[10px] bg-rose-500/20 text-rose-300">
                                <ShieldAlert className="w-2.5 h-2.5" /> primary driver
                              </span>
                            )}
                          </div>
                          <div className="flex items-center gap-3 tabular-nums">
                            <span className={isToxic ? "text-rose-300 font-semibold" : "text-slate-300"}>
                              −{attr.marginal_reduction_pct.toFixed(1)}% ({attr.series_without_label_est} left)
                            </span>
                            {attr.marginal_reduction_pct >= 15 && (
                              <button
                                onClick={() => onApplyRollup(activeMetric.metric, attr.label_key)}
                                className="inline-flex items-center gap-1 px-2 py-0.5 rounded text-[10px] bg-cyan-500/15 text-cyan-300 border border-cyan-500/30 hover:bg-cyan-500/25"
                              >
                                <Sparkles className="w-2.5 h-2.5" /> Enforce Rollup
                              </button>
                            )}
                          </div>
                        </div>
                        <div className="h-2.5 rounded bg-slate-950 border border-slate-800 overflow-hidden">
                          <div
                            className={`h-full transition-all duration-300 ${
                              isToxic
                                ? "bg-rose-500"
                                : attr.marginal_reduction_pct >= 15
                                  ? "bg-amber-400"
                                  : "bg-slate-600"
                            }`}
                            style={{ width: `${Math.max(1.5, attr.marginal_reduction_pct)}%` }}
                          />
                        </div>
                      </div>
                    );
                  })
                )}
              </div>
            </>
          ) : (
            <div className="text-sm text-slate-400">No metrics recorded yet.</div>
          )}
        </div>
      </div>

      <div className="grid grid-cols-1 xl:grid-cols-2 gap-3">
        <div className="panel p-3.5">
          <h2 className="text-sm font-semibold text-slate-100 mb-3">
            Tenant Fair-Share Isolation Lanes
          </h2>
          <div className="overflow-x-auto">
            <table className="w-full text-xs font-mono">
              <thead>
                <tr className="text-left text-slate-400 border-b border-slate-800">
                  <th className="py-1.5 pr-3 font-medium">Tenant</th>
                  <th className="py-1.5 pr-3 font-medium text-right">Active Series</th>
                  <th className="py-1.5 pr-3 font-medium text-right">Budget</th>
                  <th className="py-1.5 pr-3 font-medium text-right">Shed</th>
                  <th className="py-1.5 font-medium text-right">Quarantined</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70 tabular-nums">
                {watchdog.tenants.map((t) => (
                  <tr key={t.tenant}>
                    <td className="py-2 pr-3 text-slate-100">{t.tenant}</td>
                    <td className="py-2 pr-3 text-right text-cyan-300">{t.active_series}</td>
                    <td className="py-2 pr-3 text-right text-slate-400">{t.budget}</td>
                    <td className="py-2 pr-3 text-right text-amber-300">{t.shed_total}</td>
                    <td className="py-2 text-right text-rose-300">{t.quarantined_total}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="panel p-3.5">
          <div className="flex items-center justify-between mb-1.5">
            <h2 className="text-sm font-semibold text-slate-100">
              Exportable Prometheus <code className="font-mono text-xs text-cyan-300">metric_relabel_configs</code>
            </h2>
            <button
              onClick={handleCopy}
              className="inline-flex items-center gap-1.5 px-2.5 py-1 rounded text-xs font-mono bg-slate-900 border border-slate-700 hover:border-cyan-500/50 text-slate-200"
            >
              {copied ? <Check className="w-3.5 h-3.5 text-emerald-400" /> : <Copy className="w-3.5 h-3.5" />}
              {copied ? "Copied" : "Copy YAML"}
            </button>
          </div>
          <pre className="p-3 rounded bg-[#070a0f] border border-slate-800 text-[11px] font-mono text-emerald-300 overflow-x-auto max-h-[190px]">
            {promYaml}
          </pre>
        </div>
      </div>
    </div>
  );
}

function StateBadge({ state }: { state: string }) {
  const cls =
    state === "quarantine"
      ? "bg-rose-500/20 text-rose-300"
      : state === "shed"
        ? "bg-orange-500/20 text-orange-300"
        : state === "rollup"
          ? "bg-amber-500/20 text-amber-300"
          : state === "warn"
            ? "bg-cyan-500/20 text-cyan-300"
            : "bg-emerald-500/15 text-emerald-300";
  return <span className={`px-1.5 py-0.5 rounded text-[10px] font-mono uppercase ${cls}`}>{state}</span>;
}
