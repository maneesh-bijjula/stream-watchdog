import { useState } from "react";
import { Binary, CheckCircle2 } from "lucide-react";
import type { ChunkSummary, ChunkXray, SampleXray } from "../types";

interface Props {
  chunks: ChunkSummary[];
  xray: ChunkXray | null;
  onSelectChunk: (id: number) => void;
}

function bitColor(bits: number): string {
  if (bits <= 2) return "bg-emerald-500";
  if (bits <= 14) return "bg-cyan-500";
  if (bits <= 32) return "bg-violet-500";
  if (bits <= 56) return "bg-amber-400";
  return "bg-rose-500";
}

export function XrayView({ chunks, xray, onSelectChunk }: Props) {
  const [selectedIdx, setSelectedIdx] = useState<number>(0);

  const sample: SampleXray | undefined =
    xray?.samples.find((s) => s.idx === selectedIdx) ?? xray?.samples[0];

  return (
    <div className="space-y-4">
      <div className="panel p-4 flex flex-wrap items-center justify-between gap-3">
        <div className="flex items-center gap-2">
          <Binary className="w-4 h-4 text-cyan-400" />
          <div>
            <h2 className="text-sm font-semibold text-slate-100">
              Gorilla vs Chimp Bit-Strip X-Ray Inspector
            </h2>
            <p className="text-xs text-slate-400">
              Inspect every sample&apos;s exact delta-of-delta + IEEE-754 XOR bit width and verify 0-ULP round-trip exactness.
            </p>
          </div>
        </div>
        <select
          value={xray?.chunk_id ?? ""}
          onChange={(e) => {
            setSelectedIdx(0);
            onSelectChunk(Number(e.target.value));
          }}
          className="bg-slate-900 border border-slate-700 rounded px-3 py-1.5 font-mono text-xs text-slate-200 max-w-[380px]"
        >
          {chunks.map((c) => (
            <option key={c.chunk_id} value={c.chunk_id}>
              #{c.chunk_id} · {c.series_key} ({c.bytes_per_sample.toFixed(2)} B/s, {c.codec_winner})
            </option>
          ))}
        </select>
      </div>

      {xray && (
        <>
          <div className="grid grid-cols-2 lg:grid-cols-6 gap-3 font-mono tabular-nums">
            <MiniStat label="Raw 16 B/s" value={`${xray.raw_bytes} B`} color="text-slate-300" />
            <MiniStat label="Delta-Only" value={`${xray.delta_only_bytes} B`} color="text-slate-300" />
            <MiniStat label="Unsorted OOO" value={`${xray.unsorted_gorilla_bytes} B`} color="text-amber-300" />
            <MiniStat
              label="Gorilla"
              value={`${xray.compressed_bytes} B`}
              color="text-cyan-300"
              badge={xray.codec_winner === "gorilla" ? "WIN" : undefined}
            />
            <MiniStat
              label="Chimp"
              value={`${xray.chimp_bytes} B`}
              color="text-violet-300"
              badge={xray.codec_winner === "chimp" ? "WIN" : undefined}
            />
            <div className="panel p-3">
              <div className="text-[10px] uppercase tracking-wider text-slate-400">Round-Trip Proof</div>
              <div className="mt-1 flex items-center gap-1.5 text-sm font-semibold text-emerald-400">
                <CheckCircle2 className="w-4 h-4" />
                {xray.round_trip_exact ? "0 ULP" : "DIFF"}
              </div>
              <div className="text-[10px] text-slate-500 mt-0.5">crc32c {xray.crc32c}</div>
            </div>
          </div>

          <div className="panel p-4">
            <div className="flex flex-wrap items-center justify-between gap-2 mb-3">
              <div className="text-xs font-semibold uppercase tracking-wider text-slate-400">
                Sample Bit-Width Heatmap ({xray.samples.length} samples · {xray.bit_len} total bits)
              </div>
              <div className="flex items-center gap-3 text-[11px] font-mono text-slate-400">
                <span className="flex items-center gap-1"><i className="w-2.5 h-2.5 rounded-xs bg-emerald-500 inline-block" />≤2b</span>
                <span className="flex items-center gap-1"><i className="w-2.5 h-2.5 rounded-xs bg-cyan-500 inline-block" />≤14b</span>
                <span className="flex items-center gap-1"><i className="w-2.5 h-2.5 rounded-xs bg-violet-500 inline-block" />≤32b</span>
                <span className="flex items-center gap-1"><i className="w-2.5 h-2.5 rounded-xs bg-amber-400 inline-block" />≤56b</span>
                <span className="flex items-center gap-1"><i className="w-2.5 h-2.5 rounded-xs bg-rose-500 inline-block" />&gt;56b</span>
              </div>
            </div>
            <div className="grid grid-cols-16 sm:grid-cols-24 lg:grid-cols-32 gap-1">
              {xray.samples.map((s) => {
                const isSel = sample?.idx === s.idx;
                return (
                  <button
                    key={s.idx}
                    onClick={() => setSelectedIdx(s.idx)}
                    title={`#${s.idx}: ${s.total_bits}b (DoD ${s.dod_bucket} ${s.dod_bits}b + XOR ${s.xor_bucket} ${s.xor_bits}b)`}
                    className={`h-5 rounded-[3px] transition-transform ${bitColor(s.total_bits)} ${
                      isSel ? "ring-2 ring-white scale-110 z-10" : "opacity-85 hover:opacity-100"
                    }`}
                  />
                );
              })}
            </div>
          </div>

          {sample && (
            <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
              <div className="panel p-4 font-mono text-xs space-y-2 tabular-nums">
                <div className="flex items-center justify-between border-b border-slate-800 pb-2">
                  <span className="text-slate-100 font-semibold">Sample #{sample.idx} Forensic Trace</span>
                  <span className="px-2 py-0.5 rounded bg-slate-800 text-cyan-300">
                    {sample.total_bits} bits total
                  </span>
                </div>
                <div className="grid grid-cols-2 gap-y-1.5">
                  <span className="text-slate-400">timestamp_ms</span>
                  <span className="text-right text-slate-200">{sample.ts_ms}</span>
                  <span className="text-slate-400">value (f64)</span>
                  <span className="text-right text-emerald-300">{sample.value}</span>
                  <span className="text-slate-400">DoD (ms / bucket / bits)</span>
                  <span className="text-right text-cyan-300">
                    {sample.dod_ms} / {sample.dod_bucket} / {sample.dod_bits}b
                  </span>
                  <span className="text-slate-400">XOR (bucket / bits)</span>
                  <span className="text-right text-violet-300">
                    {sample.xor_bucket} / {sample.xor_bits}b
                  </span>
                  <span className="text-slate-400">XOR hex diff</span>
                  <span className="text-right text-amber-300">0x{sample.xor_hex}</span>
                  <span className="text-slate-400">leading / meaningful / trailing</span>
                  <span className="text-right text-slate-200">
                    {sample.xor_leading} / {sample.xor_meaningful_bits} / {sample.xor_trailing}
                  </span>
                </div>
              </div>

              <div className="panel p-4 font-mono text-xs">
                <div className="text-xs font-semibold uppercase tracking-wider text-slate-400 mb-3">
                  Chunk Bit-Bucket Histogram
                </div>
                <div className="grid grid-cols-2 gap-4 tabular-nums">
                  <div className="space-y-1.5">
                    <div className="text-cyan-300 text-[11px] uppercase">DoD Timestamps</div>
                    <HistRow label="raw64" val={xray.histogram.dod_raw_first} />
                    <HistRow label="d=0 (1b)" val={xray.histogram.dod_zero} />
                    <HistRow label="[-63,64] (9b)" val={xray.histogram.dod_7b} />
                    <HistRow label="[-255,256] (12b)" val={xray.histogram.dod_9b} />
                    <HistRow label="[-2047,2048] (16b)" val={xray.histogram.dod_12b} />
                    <HistRow label="i32 (37b)" val={xray.histogram.dod_32b} />
                    <HistRow label="i64 (69b)" val={xray.histogram.dod_64b} />
                  </div>
                  <div className="space-y-1.5">
                    <div className="text-violet-300 text-[11px] uppercase">f64 XOR Values</div>
                    <HistRow label="raw64" val={xray.histogram.xor_raw_first} />
                    <HistRow label="xor=0 (1b)" val={xray.histogram.xor_zero} />
                    <HistRow label="reuse window" val={xray.histogram.xor_reuse} />
                    <HistRow label="new window" val={xray.histogram.xor_new} />
                  </div>
                </div>
              </div>
            </div>
          )}
        </>
      )}
    </div>
  );
}

function MiniStat({
  label,
  value,
  color,
  badge,
}: {
  label: string;
  value: string;
  color: string;
  badge?: string;
}) {
  return (
    <div className="panel p-3">
      <div className="flex items-center justify-between text-[10px] uppercase tracking-wider text-slate-400">
        <span>{label}</span>
        {badge && (
          <span className="px-1 rounded bg-emerald-500/20 text-emerald-300 font-semibold">{badge}</span>
        )}
      </div>
      <div className={`mt-1 text-base font-semibold ${color}`}>{value}</div>
    </div>
  );
}

function HistRow({ label, val }: { label: string; val: number }) {
  return (
    <div className="flex justify-between border-b border-slate-800/50 pb-1">
      <span className="text-slate-400">{label}</span>
      <span className="text-slate-200">{val}</span>
    </div>
  );
}
