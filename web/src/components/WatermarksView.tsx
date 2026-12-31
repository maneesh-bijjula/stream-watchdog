import { AlertTriangle, Clock, GitCommitHorizontal, Radio } from "lucide-react";
import type { LateEventRecord, RevisionRecord, WatermarkSnapshot, WindowBucket } from "../types";

interface Props {
  watermarks: WatermarkSnapshot;
  windows: WindowBucket[];
  revisions: RevisionRecord[];
  lateEvents: LateEventRecord[];
}

export function WatermarksView({ watermarks, windows, revisions, lateEvents }: Props) {
  const maxAbsOffset = Math.max(
    watermarks.poison_clock_threshold_ms * 1.4,
    ...watermarks.partitions.map((p) => Math.abs(p.median_offset_ms)),
    5_000
  );

  // Pareto SVG coordinate bounds.
  const W = 540;
  const H = 200;
  const padL = 44;
  const padR = 18;
  const padT = 18;
  const padB = 34;
  const plotW = W - padL - padR;
  const plotH = H - padT - padB;
  const curve = watermarks.regret_curve;
  const pts = curve.map((pt, idx) => {
    const x = padL + (idx / Math.max(1, curve.length - 1)) * plotW;
    const y = padT + (1 - pt.completeness_pct / 100) * plotH;
    return { x, y, pt };
  });
  const pathD = pts.map((p, i) => `${i === 0 ? "M" : "L"}${p.x.toFixed(1)},${p.y.toFixed(1)}`).join(" ");
  const areaD =
    pts.length > 0
      ? `${pathD} L${pts[pts.length - 1].x.toFixed(1)},${(padT + plotH).toFixed(1)} L${pts[0].x.toFixed(1)},${(padT + plotH).toFixed(1)} Z`
      : "";

  return (
    <div className="space-y-4">
      <div className="grid grid-cols-1 xl:grid-cols-2 gap-4">
        <div className="panel p-4">
          <div className="flex items-center justify-between mb-3">
            <div className="flex items-center gap-2">
              <Radio className="w-4 h-4 text-cyan-400" />
              <div>
                <h2 className="text-sm font-semibold text-slate-100">
                  Poison-Clock & Partition Offset Radar
                </h2>
                <p className="text-xs text-slate-400">
                  Signed offset (event_ts − ingest_ts) vs cohort median ({watermarks.cohort_median_offset_ms} ms)
                </p>
              </div>
            </div>
            <span className="font-mono text-[11px] px-2 py-0.5 rounded bg-amber-500/15 text-amber-300 border border-amber-500/30">
              Threshold +{watermarks.poison_clock_threshold_ms / 1000}s
            </span>
          </div>

          <div className="space-y-2.5">
            {watermarks.partitions.map((p) => {
              const frac = (p.median_offset_ms / maxAbsOffset) * 50;
              const leftPct = frac >= 0 ? 50 : 50 + frac;
              const widthPct = Math.max(1.5, Math.abs(frac));
              const isHoldback = p.partition === watermarks.holdback_partition;
              const barColor =
                p.health === "poison_clock_quarantined"
                  ? "bg-amber-400"
                  : p.health === "idle_evicted"
                    ? "bg-slate-600"
                    : "bg-cyan-400";

              return (
                <div key={p.partition} className="space-y-1">
                  <div className="flex items-center justify-between text-xs font-mono">
                    <div className="flex items-center gap-2">
                      <span className="text-slate-100">{p.partition}</span>
                      {p.health === "poison_clock_quarantined" && (
                        <span className="inline-flex items-center gap-1 px-1.5 py-0.5 rounded text-[10px] bg-amber-500/20 text-amber-300 border border-amber-500/40 uppercase">
                          <AlertTriangle className="w-2.5 h-2.5" /> poison clock
                        </span>
                      )}
                      {p.health === "idle_evicted" && (
                        <span className="px-1.5 py-0.5 rounded text-[10px] bg-slate-700/60 text-slate-300 uppercase">
                          idle evicted
                        </span>
                      )}
                      {isHoldback && p.health === "active" && (
                        <span className="px-1.5 py-0.5 rounded text-[10px] bg-cyan-500/20 text-cyan-300 uppercase">
                          holdback
                        </span>
                      )}
                    </div>
                    <div className="text-slate-300 tabular-nums">
                      {p.median_offset_ms >= 0 ? "+" : ""}
                      {(p.median_offset_ms / 1000).toFixed(2)}s · {p.samples} pts
                    </div>
                  </div>
                  <div className="relative h-3 rounded bg-slate-900 border border-slate-800 overflow-hidden">
                    <div className="absolute left-1/2 top-0 bottom-0 w-px bg-slate-700" />
                    <div
                      className={`absolute top-0.5 bottom-0.5 rounded-xs ${barColor}`}
                      style={{ left: `${leftPct}%`, width: `${widthPct}%` }}
                    />
                  </div>
                </div>
              );
            })}
          </div>
          <div className="mt-3 pt-2.5 border-t border-slate-800 flex justify-between text-[11px] font-mono text-slate-400">
            <span>−{(maxAbsOffset / 1000).toFixed(0)}s (lag)</span>
            <span>0s (clock aligned)</span>
            <span>+{(maxAbsOffset / 1000).toFixed(0)}s (future drift)</span>
          </div>
        </div>

        <div className="panel p-4">
          <div className="flex items-center justify-between mb-2">
            <div className="flex items-center gap-2">
              <Clock className="w-4 h-4 text-emerald-400" />
              <div>
                <h2 className="text-sm font-semibold text-slate-100">
                  Pareto Watermark Regret Curve
                </h2>
                <p className="text-xs text-slate-400">
                  Completeness % vs allowed lateness (Δ) — exact latency/drop frontier
                </p>
              </div>
            </div>
            <div className="flex gap-2 font-mono text-[11px] tabular-nums">
              <span className="px-2 py-0.5 rounded bg-emerald-500/15 text-emerald-300 border border-emerald-500/30">
                p95 Δ {watermarks.recommended_lateness_p95_ms}ms
              </span>
              <span className="px-2 py-0.5 rounded bg-violet-500/15 text-violet-300 border border-violet-500/30">
                p99 Δ {watermarks.recommended_lateness_p99_ms}ms
              </span>
            </div>
          </div>

          <svg viewBox={`0 0 ${W} ${H}`} className="w-full h-auto mt-1">
            {[0, 25, 50, 75, 100].map((tick) => {
              const y = padT + (1 - tick / 100) * plotH;
              return (
                <g key={tick}>
                  <line
                    x1={padL}
                    x2={padL + plotW}
                    y1={y}
                    y2={y}
                    stroke="#1e293b"
                    strokeDasharray={tick === 99 || tick === 100 ? undefined : "3 3"}
                  />
                  <text
                    x={padL - 8}
                    y={y + 3}
                    textAnchor="end"
                    fill="#64748b"
                    fontSize="10"
                    fontFamily="ui-monospace, monospace"
                  >
                    {tick}%
                  </text>
                </g>
              );
            })}
            {areaD && <path d={areaD} fill="rgba(16,185,129,0.12)" />}
            {pathD && (
              <path d={pathD} fill="none" stroke="#10b981" strokeWidth="2.2" strokeLinejoin="round" />
            )}
            {pts.map(({ x, y, pt }, idx) => {
              const isConfigured = pt.allowed_lateness_ms === watermarks.allowed_lateness_ms;
              const showLabel = idx === 0 || idx === 3 || idx === 7 || idx === 10 || idx === pts.length - 1;
              return (
                <g key={pt.allowed_lateness_ms}>
                  <circle
                    cx={x}
                    cy={y}
                    r={isConfigured ? 4.5 : 2.5}
                    fill={isConfigured ? "#06b6d4" : "#10b981"}
                    stroke="#090c11"
                    strokeWidth="1.2"
                  />
                  {showLabel && (
                    <text
                      x={x}
                      y={H - 10}
                      textAnchor="middle"
                      fill={isConfigured ? "#22d3ee" : "#64748b"}
                      fontSize="9.5"
                      fontFamily="ui-monospace, monospace"
                    >
                      {pt.allowed_lateness_ms >= 1000
                        ? `${(pt.allowed_lateness_ms / 1000).toFixed(pt.allowed_lateness_ms % 1000 === 0 ? 0 : 1)}s`
                        : `${pt.allowed_lateness_ms}ms`}
                    </text>
                  )}
                </g>
              );
            })}
          </svg>
          <div className="mt-1 flex items-center justify-between text-[11px] font-mono text-slate-400">
            <span>Configured Δ: <strong className="text-cyan-300">{watermarks.allowed_lateness_ms}ms</strong></span>
            <span>Grace period: <strong className="text-slate-200">{watermarks.grace_ms}ms</strong></span>
          </div>
        </div>
      </div>

      <div className="grid grid-cols-1 xl:grid-cols-2 gap-4">
        <div className="panel p-4">
          <h2 className="text-sm font-semibold text-slate-100 mb-3">
            Event-Time Windows (DDSketch α=0.02 Quantiles)
          </h2>
          <div className="overflow-x-auto">
            <table className="w-full text-xs font-mono">
              <thead>
                <tr className="text-left text-slate-400 border-b border-slate-800">
                  <th className="py-1.5 pr-2 font-medium">Series</th>
                  <th className="py-1.5 pr-2 font-medium">State</th>
                  <th className="py-1.5 pr-2 font-medium text-right">Rev</th>
                  <th className="py-1.5 pr-2 font-medium text-right">Cnt</th>
                  <th className="py-1.5 pr-2 font-medium text-right">p50</th>
                  <th className="py-1.5 pr-2 font-medium text-right">p95</th>
                  <th className="py-1.5 font-medium text-right">p99</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70 tabular-nums">
                {windows.slice(0, 8).map((w, idx) => (
                  <tr key={`${w.series_key}-${w.window_start_ms}-${idx}`}>
                    <td className="py-1.5 pr-2 text-slate-200 max-w-[180px] truncate" title={w.series_key}>
                      {w.series_key}
                    </td>
                    <td className="py-1.5 pr-2">
                      <span
                        className={`px-1.5 py-0.5 rounded text-[10px] uppercase ${
                          w.state === "accumulating"
                            ? "bg-violet-500/20 text-violet-300"
                            : w.state === "fired"
                              ? "bg-cyan-500/20 text-cyan-300"
                              : w.state === "sealed"
                                ? "bg-slate-700/60 text-slate-300"
                                : "bg-emerald-500/15 text-emerald-300"
                        }`}
                      >
                        {w.state}
                      </span>
                    </td>
                    <td className="py-1.5 pr-2 text-right text-violet-300">r{w.revision}</td>
                    <td className="py-1.5 pr-2 text-right text-slate-300">{w.count}</td>
                    <td className="py-1.5 pr-2 text-right text-slate-300">{w.p50.toFixed(1)}</td>
                    <td className="py-1.5 pr-2 text-right text-amber-300">{w.p95.toFixed(1)}</td>
                    <td className="py-1.5 text-right text-rose-300">{w.p99.toFixed(1)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="panel p-4">
          <div className="flex items-center gap-2 mb-3">
            <GitCommitHorizontal className="w-4 h-4 text-violet-400" />
            <h2 className="text-sm font-semibold text-slate-100">
              Revision Ledger & Late Side-Output ({revisions.length} revs · {lateEvents.length} side-out)
            </h2>
          </div>
          <div className="overflow-x-auto">
            <table className="w-full text-xs font-mono">
              <thead>
                <tr className="text-left text-slate-400 border-b border-slate-800">
                  <th className="py-1.5 pr-2 font-medium">Type</th>
                  <th className="py-1.5 pr-2 font-medium">Series</th>
                  <th className="py-1.5 pr-2 font-medium">Partition</th>
                  <th className="py-1.5 pr-2 font-medium text-right">Late By</th>
                  <th className="py-1.5 font-medium text-right">Value / Δ</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70 tabular-nums">
                {revisions.slice(0, 4).map((r) => (
                  <tr key={`rev-${r.seq}`}>
                    <td className="py-1.5 pr-2">
                      <span className="px-1.5 py-0.5 rounded text-[10px] bg-violet-500/20 text-violet-300">
                        REV r{r.revision}
                      </span>
                    </td>
                    <td className="py-1.5 pr-2 text-slate-200 max-w-[160px] truncate">{r.series_key}</td>
                    <td className="py-1.5 pr-2 text-slate-400">{r.cause_partition}</td>
                    <td className="py-1.5 pr-2 text-right text-amber-300">{r.lateness_ms}ms</td>
                    <td className="py-1.5 text-right text-violet-300">+{r.delta_value.toFixed(2)}</td>
                  </tr>
                ))}
                {lateEvents.slice(0, 5).map((e) => (
                  <tr key={`late-${e.seq}`}>
                    <td className="py-1.5 pr-2">
                      <span className="px-1.5 py-0.5 rounded text-[10px] bg-amber-500/15 text-amber-300">
                        SIDE-OUT
                      </span>
                    </td>
                    <td className="py-1.5 pr-2 text-slate-200 max-w-[160px] truncate">{e.series_key}</td>
                    <td className="py-1.5 pr-2 text-slate-400">{e.partition}</td>
                    <td className="py-1.5 pr-2 text-right text-amber-300">{e.lateness_ms}ms</td>
                    <td className="py-1.5 text-right text-slate-300">{e.value.toFixed(2)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      </div>
    </div>
  );
}
