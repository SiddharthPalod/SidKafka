import React from "react";
import { HardDrive, Terminal, RefreshCw } from "lucide-react";

export default function DiskLogsPage({ status, storage, logs, onRefresh }) {
  const parts = storage.partitions || [];

  return (
    <div className="animate-fade-up" style={{ display: "flex", flexDirection: "column", gap: 36 }}>
      {/* Editorial Header */}
      <div
        style={{
          display: "flex",
          flexWrap: "wrap",
          justifyContent: "space-between",
          alignItems: "flex-end",
          gap: 16,
          paddingBottom: 20,
          borderBottom: "1px solid var(--border)",
        }}
      >
        <div>
          <div style={{ fontSize: 12, fontWeight: 700, color: "var(--violet)", marginBottom: 6 }}>
            STORAGE &amp; RUNTIME INTERNALS
          </div>
          <h2 style={{ fontSize: 30, fontWeight: 800, letterSpacing: "-0.03em", margin: 0 }}>
            On-Disk Segments &amp; Broker Logs
          </h2>
        </div>

        <button className="btn" style={{ borderRadius: 999 }} onClick={onRefresh}>
          <RefreshCw size={13} /> Refresh Disk
        </button>
      </div>

      {/* 2-Column Open Layout */}
      <div className="bento-2" style={{ gap: 32 }}>
        <div>
          <div style={{ display: "flex", alignItems: "center", gap: 8, marginBottom: 14 }}>
            <HardDrive size={16} color="var(--blue)" />
            <h3 style={{ margin: 0, fontSize: 15, fontWeight: 700 }}>
              Partition Segments (.log &amp; .index)
            </h3>
          </div>

          <div style={{ borderTop: "1px solid var(--border)" }}>
            {parts.length === 0 ? (
              <div className="mono" style={{ padding: "16px 0", fontSize: 12, color: "var(--muted)" }}>
                No .log segments yet in {storage.data_dir}
              </div>
            ) : (
              parts.map((p) => (
                <div key={p.partition} style={{ padding: "12px 0", borderBottom: "1px solid var(--border)" }}>
                  <div className="mono" style={{ fontSize: 12.5, fontWeight: 700, color: "var(--blue)" }}>
                    {p.partition}/
                  </div>
                  {p.segments.map((s) => (
                    <div key={s.log_file} className="mono" style={{ fontSize: 12, color: "var(--ink-2)", marginTop: 4 }}>
                      {s.log_file} ({s.log_bytes} B) • {s.index_file || "no index"} ({s.index_bytes} B) •{" "}
                      <strong>{s.record_count} recs</strong>
                    </div>
                  ))}
                </div>
              ))
            )}
          </div>
        </div>

        <div>
          <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 14 }}>
            <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
              <Terminal size={16} color="var(--violet)" />
              <h3 style={{ margin: 0, fontSize: 15, fontWeight: 700 }}>Live C Broker Stdout</h3>
            </div>
            {status.api_versions && (
              <span className="mono" style={{ fontSize: 12, color: "var(--muted)" }}>
                Protocol v{status.api_versions.min_version}..{status.api_versions.max_version}
              </span>
            )}
          </div>

          <div
            className="mono"
            style={{
              background: "var(--surface)",
              border: "1px solid var(--border)",
              borderRadius: 12,
              padding: 14,
              maxHeight: 400,
              overflowY: "auto",
              fontSize: 12,
              color: "var(--ink-2)",
            }}
          >
            {logs.length === 0 ? (
              <span style={{ color: "var(--muted)" }}>No broker logs yet.</span>
            ) : (
              logs
                .slice()
                .reverse()
                .map((l, i) => (
                  <div key={i} style={{ padding: "3px 0", borderBottom: "1px solid var(--border)" }}>
                    {l}
                  </div>
                ))
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
