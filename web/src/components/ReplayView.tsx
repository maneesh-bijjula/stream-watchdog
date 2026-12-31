import { GitCompare, Play } from "lucide-react";
import type { AbReplayResult, ReplayOutcome, ReplayScenario } from "../types";

const POLICY_PRESETS = [
  { id: "naive_watermark", label: "Naive WM (no guard, drop)" },
  { id: "guarded_watermark", label: "Guarded WM (poison + idle)" },
  { id: "blind_drop", label: "Blind Drop (no rollup)" },
  { id: "marginal_rollup", label: "Marginal Rollup (__other__)" },
  { id: "strict_side_output", label: "Side-Output + Rollup" },
];

interface Props {
  scenarios: ReplayScenario[];
  scenario: string;
  policyA: string;
  policyB: string;
  result: AbReplayResult | null;
  running: boolean;
  onChangeScenario: (s: string) => void;
  onChangePolicyA: (p: string) => void;
  onChangePolicyB: (p: string) => void;
  onRun: () => void;
}

export function ReplayView({
  scenarios,
  scenario,
  policyA,
  policyB,
  result,
  running,
  onChangeScenario,
  onChangePolicyA,
  onChangePolicyB,
  onRun,
}: Props) {
  return (
    <div className="space-y-4">
      <div className="panel p-4">
        <div className="flex items-center gap-2 mb-3">
          <GitCompare className="w-4 h-4 text-violet-400" />
          <div>
            <h2 className="text-sm font-semibold text-slate-100">
              Deterministic Flight Recorder — A/B Policy Replay
            </h2>
            <p className="text-xs text-slate-400">
              Executes the exact same synthetic incident trace through two isolated engines side-by-side.
            </p>
          </div>
        </div>
        <div className="grid grid-cols-1 md:grid-cols-4 gap-3">
          <div>
            <label className="block text-[10px] uppercase tracking-wider text-slate-400 mb-1">
              Scenario Trace
            </label>
            <select
              value={scenario}
              onChange={(e) => onChangeScenario(e.target.value)}
              className="w-full bg-slate-900 border border-slate-700 rounded px-2.5 py-1.5 font-mono text-xs text-slate-200"
            >
              {scenarios.map((s) => (
                <option key={s.id} value={s.id}>
                  {s.id}
                </option>
              ))}
            </select>
          </div>
          <div>
            <label className="block text-[10px] uppercase tracking-wider text-amber-400 mb-1">
              Policy A (Baseline)
            </label>
            <select
              value={policyA}
              onChange={(e) => onChangePolicyA(e.target.value)}
              className="w-full bg-slate-900 border border-slate-700 rounded px-2.5 py-1.5 font-mono text-xs text-slate-200"
            >
              {POLICY_PRESETS.map((p) => (
                <option key={p.id} value={p.id}>
                  {p.label}
                </option>
              ))}
            </select>
          </div>
          <div>
            <label className="block text-[10px] uppercase tracking-wider text-emerald-400 mb-1">
              Policy B (Candidate)
            </label>
            <select
              value={policyB}
              onChange={(e) => onChangePolicyB(e.target.value)}
              className="w-full bg-slate-900 border border-slate-700 rounded px-2.5 py-1.5 font-mono text-xs text-slate-200"
            >
              {POLICY_PRESETS.map((p) => (
                <option key={p.id} value={p.id}>
                  {p.label}
                </option>
              ))}
            </select>
          </div>
          <div className="flex items-end">
            <button
              onClick={onRun}
              disabled={running}
              className="w-full inline-flex items-center justify-center gap-2 px-4 py-1.5 rounded bg-cyan-600 hover:bg-cyan-500 text-slate-950 font-semibold text-xs transition-colors disabled:opacity-50"
            >
              <Play className="w-3.5 h-3.5" />
              {running ? "Replaying..." : "Run A/B Replay"}
            </button>
          </div>
        </div>
      </div>

      {result && (
        <>
          <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
            <OutcomeCard tag="Policy A" accent="border-amber-500/40" data={result.a} />
            <OutcomeCard tag="Policy B" accent="border-emerald-500/40" data={result.b} />
          </div>

          <div className="panel p-4">
            <div className="text-xs font-semibold uppercase tracking-wider text-slate-400 mb-3">
              Side-by-Side Diff · <code className="font-mono text-cyan-300 lowercase">{result.scenario}</code> · {result.points_replayed} deterministic samples
            </div>
            <div className="grid grid-cols-2 md:grid-cols-5 gap-3 font-mono text-xs tabular-nums">
              <DiffPill label="Late Dropped" a={result.a.late_dropped} b={result.b.late_dropped} lowerBetter />
              <DiffPill label="Rolled-Up Preserved" a={result.a.rolled_up} b={result.b.rolled_up} />
              <DiffPill label="Active Series" a={result.a.active_series} b={result.b.active_series} lowerBetter />
              <DiffPill label="Poison Quarantined" a={result.a.poison_quarantined} b={result.b.poison_quarantined} />
              <DiffPill label="Revisions Emitted" a={result.a.revisions_emitted} b={result.b.revisions_emitted} />
            </div>
          </div>
        </>
      )}
    </div>
  );
}

function OutcomeCard({
  tag,
  accent,
  data,
}: {
  tag: string;
  accent: string;
  data: ReplayOutcome;
}) {
  return (
    <div className={`panel p-4 border-t-2 ${accent} font-mono text-xs tabular-nums space-y-2`}>
      <div className="flex items-center justify-between border-b border-slate-800 pb-2">
        <div>
          <span className="text-[10px] uppercase tracking-wider text-slate-400">{tag}</span>
          <div className="text-sm font-semibold text-slate-100">{data.policy}</div>
        </div>
        <span className="px-2 py-0.5 rounded bg-emerald-500/15 text-emerald-300 text-[10px]">
          drift={data.drift} · {data.duration_ms.toFixed(2)}ms
        </span>
      </div>
      <div className="grid grid-cols-2 gap-y-1.5">
        <Row k="accepted" v={data.accepted} cls="text-emerald-300" />
        <Row k="rolled_up" v={data.rolled_up} cls="text-cyan-300" />
        <Row k="side_output" v={data.side_output} cls="text-violet-300" />
        <Row k="late_dropped" v={data.late_dropped} cls="text-orange-300" />
        <Row k="shed / quarantined" v={`${data.shed} / ${data.quarantined}`} cls="text-rose-300" />
        <Row k="active_series" v={data.active_series} cls="text-slate-100" />
        <Row k="poison / idle" v={`${data.poison_quarantined} / ${data.idle_evicted}`} cls="text-amber-300" />
        <Row k="revisions" v={data.revisions_emitted} cls="text-violet-300" />
        <Row
          k="Gorilla / Chimp"
          v={`${data.gorilla_bytes}B / ${data.chimp_bytes}B (${data.codec_winner})`}
          cls="text-cyan-300"
        />
        <Row
          k="WM vs now"
          v={`${(data.watermark_delta_from_now_ms / 1000).toFixed(1)}s`}
          cls={data.watermark_delta_from_now_ms > 5_000 ? "text-amber-300" : "text-emerald-300"}
        />
      </div>
    </div>
  );
}

function Row({ k, v, cls }: { k: string; v: string | number; cls: string }) {
  return (
    <>
      <span className="text-slate-400">{k}</span>
      <span className={`text-right font-semibold ${cls}`}>{v}</span>
    </>
  );
}

function DiffPill({
  label,
  a,
  b,
  lowerBetter,
}: {
  label: string;
  a: number;
  b: number;
  lowerBetter?: boolean;
}) {
  const delta = b - a;
  const good = lowerBetter ? delta < 0 : delta > 0;
  const cls =
    delta === 0
      ? "text-slate-400"
      : good
        ? "text-emerald-400"
        : "text-amber-300";
  return (
    <div className="p-2.5 rounded bg-slate-900/70 border border-slate-800">
      <div className="text-[10px] uppercase text-slate-400">{label}</div>
      <div className="mt-1 text-slate-200">{a} → {b}</div>
      <div className={`text-[11px] font-semibold ${cls}`}>
        {delta > 0 ? `+${delta}` : delta}
      </div>
    </div>
  );
}
