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

async function fetchJson<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, init);
  if (!res.ok) {
    throw new Error(`${res.status} ${res.statusText} (${url})`);
  }
  return (await res.json()) as T;
}

export const api = {
  stats: () => fetchJson<EngineStats>("/v1/stats"),
  watermarks: () => fetchJson<WatermarkSnapshot>("/v1/watermarks"),
  windows: (limit = 24) =>
    fetchJson<{ windows: WindowBucket[] }>(`/v1/windows?limit=${limit}`),
  revisions: (limit = 20) =>
    fetchJson<{ revisions: RevisionRecord[] }>(`/v1/revisions?limit=${limit}`),
  lateEvents: (limit = 20) =>
    fetchJson<{ late_events: LateEventRecord[] }>(`/v1/late-events?limit=${limit}`),
  watchdog: () => fetchJson<WatchdogReport>("/v1/watchdog/report"),
  promYaml: async () => {
    const res = await fetch("/v1/watchdog/recommendations/prometheus");
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    return await res.text();
  },
  setShadow: (enabled: boolean) =>
    fetchJson<{ shadow_dry_run: boolean }>("/v1/watchdog/shadow", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ enabled }),
    }),
  setRule: (payload: {
    metric: string;
    drop_labels: string[];
    mode: "shadow" | "enforce";
    series_budget?: number;
  }) =>
    fetchJson<{ status: string }>("/v1/watchdog/rules", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    }),
  chunks: (limit = 40) =>
    fetchJson<{ chunks: ChunkSummary[] }>(`/v1/chunks?limit=${limit}`),
  chunkXray: (id: number) => fetchJson<ChunkXray>(`/v1/chunks/${id}/xray`),
  segments: () => fetchJson<SegmentStatus>("/v1/segments"),
  scenarios: () => fetchJson<{ scenarios: ReplayScenario[] }>("/v1/replay/scenarios"),
  injectScenario: (scenario: string) =>
    fetchJson<{ scenario: string; points_injected: number }>("/v1/replay/scenario", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ scenario }),
    }),
  abReplay: (scenario: string, policy_a: string, policy_b: string) =>
    fetchJson<AbReplayResult>("/v1/replay/ab", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ scenario, policy_a, policy_b }),
    }),
};
