import { useCallback, useEffect, useState } from "react";
import {
  Activity,
  Binary,
  GitCompare,
  Layers,
  Radio,
  ShieldCheck,
} from "lucide-react";
import { api } from "./api";
import { CardinalityView } from "./components/CardinalityView";
import { OverviewView } from "./components/OverviewView";
import { ReplayView } from "./components/ReplayView";
import { WatermarksView } from "./components/WatermarksView";
import { XrayView } from "./components/XrayView";
import type {
  AbReplayResult,
  ChunkSummary,
  ChunkXray,
  EngineStats,
  LateEventRecord,
  ReplayScenario,
  RevisionRecord,
  SegmentStatus,
  WatchdogReport,
  WatermarkSnapshot,
  WindowBucket,
} from "./types";

type TabId = "overview" | "watermarks" | "cardinality" | "xray" | "replay";

const TABS: { id: TabId; label: string; icon: React.ReactNode }[] = [
  { id: "overview", label: "Overview", icon: <Activity className="w-3.5 h-3.5" /> },
  { id: "watermarks", label: "Watermarks & Radar", icon: <Radio className="w-3.5 h-3.5" /> },
  { id: "cardinality", label: "Cardinality Lab", icon: <Layers className="w-3.5 h-3.5" /> },
  { id: "xray", label: "Gorilla vs Chimp X-Ray", icon: <Binary className="w-3.5 h-3.5" /> },
  { id: "replay", label: "Flight Recorder A/B", icon: <GitCompare className="w-3.5 h-3.5" /> },
];

export default function App() {
  const [tab, setTab] = useState<TabId>("overview");
  const [sseLive, setSseLive] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [stats, setStats] = useState<EngineStats | null>(null);
  const [watermarks, setWatermarks] = useState<WatermarkSnapshot | null>(null);
  const [windows, setWindows] = useState<WindowBucket[]>([]);
  const [revisions, setRevisions] = useState<RevisionRecord[]>([]);
  const [lateEvents, setLateEvents] = useState<LateEventRecord[]>([]);
  const [watchdog, setWatchdog] = useState<WatchdogReport | null>(null);
  const [promYaml, setPromYaml] = useState<string>("");
  const [chunks, setChunks] = useState<ChunkSummary[]>([]);
  const [selectedXray, setSelectedXray] = useState<ChunkXray | null>(null);
  const [segments, setSegments] = useState<SegmentStatus | null>(null);
  const [scenarios, setScenarios] = useState<ReplayScenario[]>([]);
  const [busyScenario, setBusyScenario] = useState<string | null>(null);

  const [replayScenario, setReplayScenario] = useState("combinatorial-cardinality-bomb");
  const [policyA, setPolicyA] = useState("blind_drop");
  const [policyB, setPolicyB] = useState("marginal_rollup");
  const [abResult, setAbResult] = useState<AbReplayResult | null>(null);
  const [abRunning, setAbRunning] = useState(false);

  const refreshAll = useCallback(async () => {
    try {
      const [st, wm, win, rev, late, wd, yaml, ch, seg, sc] = await Promise.all([
        api.stats(),
        api.watermarks(),
        api.windows(24),
        api.revisions(20),
        api.lateEvents(20),
        api.watchdog(),
        api.promYaml(),
        api.chunks(40),
        api.segments(),
        api.scenarios(),
      ]);
      setStats(st);
      setWatermarks(wm);
      setWindows(win.windows);
      setRevisions(rev.revisions);
      setLateEvents(late.late_events);
      setWatchdog(wd);
      setPromYaml(yaml);
      setChunks(ch.chunks);
      setSegments(seg);
      setScenarios(sc.scenarios);
      setError(null);

      if (!selectedXray && ch.chunks.length > 0) {
        const rich = ch.chunks.filter((c) => c.sample_count >= 32);
        const best =
          rich.find((c) => c.codec_winner === "chimp") ??
          rich[0] ??
          ch.chunks.find((c) => c.codec_winner === "chimp") ??
          ch.chunks[0];
        const xr = await api.chunkXray(best.chunk_id);
        setSelectedXray(xr);
      }
    } catch (e) {
      setError(e instanceof Error ? e.message : "Failed to load telemetry");
    }
  }, [selectedXray]);

  useEffect(() => {
    void refreshAll();
    const timer = setInterval(() => void refreshAll(), 3_000);
    return () => clearInterval(timer);
  }, [refreshAll]);

  useEffect(() => {
    const es = new EventSource("/v1/events");
    es.onopen = () => setSseLive(true);
    es.addEventListener("telemetry", () => setSseLive(true));
    es.onerror = () => setSseLive(false);
    return () => es.close();
  }, []);

  useEffect(() => {
    // Pre-populate an A/B comparison on initial load so Flight Recorder is instantly rich.
    void (async () => {
      try {
        const r = await api.abReplay(
          "combinatorial-cardinality-bomb",
          "blind_drop",
          "marginal_rollup"
        );
        setAbResult(r);
      } catch {
        // Ignore on initial race before server ready.
      }
    })();
  }, []);

  const handleSelectChunk = async (id: number) => {
    const xr = await api.chunkXray(id);
    setSelectedXray(xr);
    setTab("xray");
  };

  const handleInjectScenario = async (id: string) => {
    setBusyScenario(id);
    try {
      await api.injectScenario(id);
      await refreshAll();
    } finally {
      setBusyScenario(null);
    }
  };

  const handleToggleShadow = async (enabled: boolean) => {
    await api.setShadow(enabled);
    await refreshAll();
  };

  const handleApplyRollup = async (metric: string, label: string) => {
    await api.setRule({ metric, drop_labels: [label], mode: "enforce" });
    await refreshAll();
  };

  const handleRunAb = async () => {
    setAbRunning(true);
    try {
      const r = await api.abReplay(replayScenario, policyA, policyB);
      setAbResult(r);
    } finally {
      setAbRunning(false);
    }
  };

  const a = stats?.accounting;

  return (
    <div className="min-h-screen flex flex-col">
      <header className="border-b border-slate-800/90 bg-[#0b0f16]/95 backdrop-blur sticky top-0 z-30">
        <div className="max-w-[1440px] mx-auto px-5 py-3 flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-3">
            <div className="w-8 h-8 rounded-lg bg-cyan-500/15 border border-cyan-500/40 flex items-center justify-center">
              <ShieldCheck className="w-4 h-4 text-cyan-400" />
            </div>
            <div>
              <div className="flex items-center gap-2">
                <h1 className="font-mono text-sm font-semibold text-slate-100 tracking-tight">
                  stream-watchdog
                </h1>
                <span className="font-mono text-[10px] px-1.5 py-0.5 rounded bg-slate-800 text-slate-300 border border-slate-700">
                  v{stats?.version ?? "3.0.0"}
                </span>
                <span
                  className={`inline-flex items-center gap-1 font-mono text-[10px] px-1.5 py-0.5 rounded ${
                    sseLive
                      ? "bg-emerald-500/15 text-emerald-300 border border-emerald-500/30"
                      : "bg-slate-800 text-slate-400 border border-slate-700"
                  }`}
                >
                  <span
                    className={`w-1.5 h-1.5 rounded-full ${
                      sseLive ? "bg-emerald-400 animate-pulse" : "bg-slate-500"
                    }`}
                  />
                  {sseLive ? "SSE LIVE" : "SYNCING"}
                </span>
              </div>
              <p className="text-[11px] text-slate-400">
                Zero-dep safe Rust · Gorilla vs Chimp · Poison-clock watermarks · Marginal cardinality guard
              </p>
            </div>
          </div>

          {a && (
            <div className="hidden lg:flex items-center gap-2 px-3 py-1.5 rounded-md bg-[#070a0f] border border-slate-800 font-mono text-[11px] tabular-nums">
              <span className="text-slate-400">ING</span>
              <span className="text-slate-100 font-semibold">{a.ingested.toLocaleString()}</span>
              <span className="text-slate-600">=</span>
              <span className="text-emerald-400">{a.accepted.toLocaleString()}</span>
              <span className="text-slate-600">+</span>
              <span className="text-cyan-400">{a.rolled_up}r</span>
              <span className="text-slate-600">+</span>
              <span className="text-violet-400">{a.side_output}s</span>
              <span className="text-slate-600">+</span>
              <span className="text-amber-400">{a.shed + a.quarantined}q</span>
              <span className="text-slate-600">+</span>
              <span className="text-sky-400">{a.deduped}d</span>
              <span className="ml-1 px-1.5 py-0.5 rounded text-[10px] font-semibold bg-emerald-500/20 text-emerald-300 border border-emerald-500/30">
                DRIFT={a.drift}
              </span>
            </div>
          )}
        </div>

        <nav className="max-w-[1440px] mx-auto px-5 flex gap-1 overflow-x-auto">
          {TABS.map((t) => {
            const active = tab === t.id;
            return (
              <button
                key={t.id}
                onClick={() => setTab(t.id)}
                className={`inline-flex items-center gap-1.5 px-3.5 py-2 text-xs font-medium border-b-2 transition-colors whitespace-nowrap ${
                  active
                    ? "border-cyan-400 text-cyan-300"
                    : "border-transparent text-slate-400 hover:text-slate-200"
                }`}
              >
                {t.icon}
                {t.label}
              </button>
            );
          })}
        </nav>
      </header>

      <main className="max-w-[1440px] w-full mx-auto px-5 py-4 flex-1">
        {error && (
          <div className="mb-4 px-3 py-2 rounded border border-rose-500/40 bg-rose-500/10 text-rose-300 text-xs font-mono">
            {error}
          </div>
        )}
        {!stats || !watermarks || !watchdog ? (
          <div className="panel p-8 text-center font-mono text-xs text-slate-400">
            Connecting to stream-watchdog control plane…
          </div>
        ) : tab === "overview" ? (
          <OverviewView
            stats={stats}
            watermarks={watermarks}
            watchdog={watchdog}
            chunks={chunks}
            segments={segments}
            scenarios={scenarios}
            busyScenario={busyScenario}
            onInjectScenario={(id) => void handleInjectScenario(id)}
            onSelectChunk={(id) => void handleSelectChunk(id)}
          />
        ) : tab === "watermarks" ? (
          <WatermarksView
            watermarks={watermarks}
            windows={windows}
            revisions={revisions}
            lateEvents={lateEvents}
          />
        ) : tab === "cardinality" ? (
          <CardinalityView
            watchdog={watchdog}
            promYaml={promYaml}
            onToggleShadow={(en) => void handleToggleShadow(en)}
            onApplyRollup={(m, l) => void handleApplyRollup(m, l)}
          />
        ) : tab === "xray" ? (
          <XrayView
            chunks={chunks}
            xray={selectedXray}
            onSelectChunk={(id) => void handleSelectChunk(id)}
          />
        ) : (
          <ReplayView
            scenarios={scenarios}
            scenario={replayScenario}
            policyA={policyA}
            policyB={policyB}
            result={abResult}
            running={abRunning}
            onChangeScenario={setReplayScenario}
            onChangePolicyA={setPolicyA}
            onChangePolicyB={setPolicyB}
            onRun={() => void handleRunAb()}
          />
        )}
      </main>
    </div>
  );
}
