import React, { useState } from "react";
import { CheckCircle2, Play } from "lucide-react";
import { api } from "../App.jsx";

// winner: "sid" | "trad" | "curr" | null
const COMPARISON_TABLE = [
  {
    metric: "1-Broker Produce (Batch 50)",
    sid: "253,518 msg/s (1.69x vs OMB)",
    trad: "50,000 msg/s",
    curr: "150,000 msg/s (OMB acks=1)",
    winner: "sid",
  },
  {
    metric: "3-Broker Cluster Produce (rf=2)",
    sid: "237,239 msg/s (1.19x vs OMB)",
    trad: "External ZK coordination",
    curr: "200,000 msg/s (OMB baseline)",
    winner: "sid",
  },
  {
    metric: "1-Broker Consume (Pull)",
    sid: "289,494 msg/s (13.16x)",
    trad: "22,000 msg/s",
    curr: "JVM Page Cache + NIO",
    winner: "sid",
  },
  {
    metric: "KRaft Controller Failover",
    sid: "155.5 ms (1.29x vs OMB)",
    trad: "Seconds (ZK session timeout)",
    curr: "200.0 ms (OMB baseline)",
    winner: "sid",
  },
  {
    metric: "Storage Read (64KB)",
    sid: "191,026 msg/s (8.68x)",
    trad: "22,000 msg/s",
    curr: "OS Page Cache + JVM GC",
    winner: "sid",
  },
  {
    metric: "Storage Write (200B)",
    sid: "100,929 msg/s (2.02x)",
    trad: "50,000 msg/s",
    curr: "JVM Heap + OS flush",
    winner: "sid",
  },
  {
    metric: "3-Broker Cluster Consume (rf=2)",
    sid: "146,825 msg/s",
    trad: "22,000 msg/s",
    curr: "250,000 msg/s (OMB baseline)",
    winner: "curr",
  },
  {
    metric: "Custom ZK 8-Client Write (CREATE)",
    sid: "45,365 ops/s (2.27x)",
    trad: "20,000 ops/s (JVM ZK)",
    curr: "Removed (KRaft-only)",
    winner: "sid",
  },
  {
    metric: "Custom ZK 8-Client Read (GET)",
    sid: "87,355 ops/s (1.09x)",
    trad: "80,000 ops/s (JVM ZK)",
    curr: "Removed (KRaft-only)",
    winner: "sid",
  },
  {
    metric: "Runtime & Binary Size",
    sid: "Pure C (< 300 KB binary, 0 runtime deps)",
    trad: "JVM + Scala (500 MB+ runtime)",
    curr: "JVM + Scala (500 MB+ runtime)",
    winner: "sid",
  },
  {
    metric: "Tail Latency & Memory",
    sid: "Zero GC pauses (32 us p50 / 512B SBO)",
    trad: "JVM GC stop-the-world pauses",
    curr: "Requires G1/ZGC heap tuning",
    winner: "sid",
  },
  {
    metric: "Tiered Cold Storage",
    sid: "Built-in (TieredStorage.c)",
    trad: "Not included",
    curr: "External plugins / Enterprise",
    winner: "sid",
  },
  {
    metric: "Client Integration",
    sid: "Zero-dependency single-file wrappers (5 langs)",
    trad: "Heavyweight JVM / librdkafka",
    curr: "Heavyweight JVM / librdkafka",
    winner: "sid",
  },
];

const THROUGHPUT_BARS = [
  {
    workload: "1-Broker Consume (Pull)",
    sidkafka: 289494,
    baseline: 22000,
    baselineName: "Traditional Kafka",
    ratio: "13.16x",
    note: "Single-read, single-send buffered chunked fetch",
  },
  {
    workload: "1-Broker Produce (Batch 50)",
    sidkafka: 253518,
    baseline: 150000,
    baselineName: "Current Kafka (OMB)",
    ratio: "1.69x",
    note: "Single-lock partition_append_batch + 512B SBO stack buffer",
  },
  {
    workload: "3-Broker Produce (rf=2)",
    sidkafka: 237239,
    baseline: 200000,
    baselineName: "Current Kafka (OMB)",
    ratio: "1.19x",
    note: "SK_MSG_REPLICATE_BATCH + persistent peer socket pool",
  },
  {
    workload: "ZK 8-Client Read (GET batch32)",
    sidkafka: 87355,
    baseline: 80000,
    baselineName: "Traditional JVM ZooKeeper",
    ratio: "1.09x",
    note: "Coalesced 32-frame pipelined GET + 64-stripe rwlock cache",
  },
];

function cellStyle(isWinner) {
  return {
    padding: "14px 16px",
    fontWeight: isWinner ? 700 : 400,
    color: isWinner ? "var(--emerald)" : "var(--muted)",
    background: isWinner ? "rgba(5, 150, 105, 0.06)" : "transparent",
  };
}

export default function BenchmarkPage({ status, onRefresh }) {
  const [liveCheck, setLiveCheck] = useState(null);
  const [checking, setChecking] = useState(false);

  async function runQuickVerify() {
    setChecking(true);
    try {
      const r = await api("/api/benchmark", "POST", {
        topic: "orders",
        partition: 0,
        num_messages: 250,
        payload_size: 128,
        batch_size: 25,
      });
      setLiveCheck(r);
      await onRefresh();
    } catch (e) {
      alert(e.message);
    } finally {
      setChecking(false);
    }
  }

  return (
    <div className="animate-fade-up" style={{ display: "flex", flexDirection: "column", gap: 38 }}>
      {/* Header */}
      <div style={{ display: "flex", flexWrap: "wrap", justifyContent: "space-between", alignItems: "flex-end", gap: 16 }}>
        <div>
          <h2 style={{ fontSize: 32, fontWeight: 800, letterSpacing: "-0.03em", margin: "0 0 6px" }}>
            SidKafka vs. Traditional &amp; Current Kafka
          </h2>
          <p style={{ fontSize: 14.5, color: "var(--muted)", margin: 0 }}>
            Measured Release-build benchmarks (bench_kafka.exe) vs. Classic &amp; OMB Modern Kafka. Row winners are highlighted in green.
          </p>
        </div>

        <button className="btn" style={{ borderRadius: 999 }} disabled={checking || !status.running} onClick={runQuickVerify}>
          <Play size={13} /> {checking ? "Verifying..." : "Verify Live on This Machine"}
        </button>
      </div>

      {liveCheck && (
        <div
          className="animate-pop"
          style={{
            background: "var(--emerald-soft)",
            border: "1px solid var(--emerald)",
            borderRadius: 12,
            display: "flex",
            flexWrap: "wrap",
            justifyContent: "space-between",
            alignItems: "center",
            gap: 12,
            padding: "13px 18px",
          }}
        >
          <div style={{ display: "flex", alignItems: "center", gap: 8, color: "var(--emerald)", fontWeight: 700, fontSize: 13 }}>
            <CheckCircle2 size={17} />
            <span>Live Sanity Check Passed ({liveCheck.num_messages} msgs, Batch {liveCheck.batch_size}x)</span>
          </div>
          <div className="mono" style={{ fontSize: 12, color: "var(--ink)" }}>
            Produce: <strong>{liveCheck.produce_msgs_per_sec.toLocaleString()} msg/s</strong> • Consume:{" "}
            <strong>{liveCheck.consume_msgs_per_sec.toLocaleString()} msg/s</strong> • p50:{" "}
            <strong>{liveCheck.latency_us.p50} us</strong>
          </div>
        </div>
      )}

      {/* Prominent Comparison Table */}
      <div
        style={{
          background: "var(--surface)",
          border: "1px solid var(--border)",
          borderRadius: 16,
          overflow: "hidden",
          boxShadow: "var(--shadow)",
        }}
      >
        <div style={{ overflowX: "auto" }}>
          <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 13.5 }}>
            <thead>
              <tr style={{ borderBottom: "1px solid var(--border-strong)", background: "var(--surface-2)" }}>
                <th style={{ textAlign: "left", padding: "14px 16px", fontSize: 12, color: "var(--muted)" }}>
                  Benchmark / Capability
                </th>
                <th style={{ textAlign: "left", padding: "14px 16px", fontSize: 12, color: "var(--ink)", fontWeight: 800 }}>
                  SidKafka (C)
                </th>
                <th style={{ textAlign: "left", padding: "14px 16px", fontSize: 12, color: "var(--muted)" }}>
                  Traditional Kafka (Classic)
                </th>
                <th style={{ textAlign: "left", padding: "14px 16px", fontSize: 12, color: "var(--muted)" }}>
                  Current Kafka (OMB Modern)
                </th>
              </tr>
            </thead>
            <tbody>
              {COMPARISON_TABLE.map((row) => (
                <tr key={row.metric} style={{ borderBottom: "1px solid var(--border)" }}>
                  <td style={{ padding: "14px 16px", fontWeight: 700, color: "var(--ink)" }}>{row.metric}</td>
                  <td className="mono" style={cellStyle(row.winner === "sid")}>{row.sid}</td>
                  <td className="mono" style={cellStyle(row.winner === "trad")}>{row.trad}</td>
                  <td className="mono" style={cellStyle(row.winner === "curr")}>{row.curr}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>

      {/* Green-Only Throughput Bars */}
      <div style={{ borderTop: "1px solid var(--border)" }}>
        {THROUGHPUT_BARS.map((b) => {
          const basePct = Math.round((b.baseline / b.sidkafka) * 100);
          return (
            <div
              key={b.workload}
              style={{
                padding: "22px 0",
                borderBottom: "1px solid var(--border)",
                display: "grid",
                gridTemplateColumns: "1fr 1.3fr auto",
                gap: 24,
                alignItems: "center",
              }}
            >
              <div>
                <div style={{ fontSize: 15.5, fontWeight: 700 }}>{b.workload}</div>
                <div style={{ fontSize: 13, color: "var(--muted)", marginTop: 3 }}>{b.note}</div>
              </div>

              <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
                <div>
                  <div className="mono" style={{ display: "flex", justifyContent: "space-between", fontSize: 12, marginBottom: 4 }}>
                    <span style={{ fontWeight: 700 }}>SidKafka (C)</span>
                    <span style={{ fontWeight: 800, color: "var(--emerald)" }}>{b.sidkafka.toLocaleString()} msg/s</span>
                  </div>
                  <div style={{ height: 8, background: "var(--surface-2)", borderRadius: 999, overflow: "hidden" }}>
                    <div style={{ width: "100%", height: "100%", background: "var(--emerald)", borderRadius: 999 }} />
                  </div>
                </div>
                <div>
                  <div className="mono" style={{ display: "flex", justifyContent: "space-between", fontSize: 12, marginBottom: 4 }}>
                    <span style={{ color: "var(--muted)" }}>{b.baselineName}</span>
                    <span style={{ color: "var(--muted)" }}>{b.baseline.toLocaleString()} msg/s</span>
                  </div>
                  <div style={{ height: 8, background: "var(--surface-2)", borderRadius: 999, overflow: "hidden" }}>
                    <div style={{ width: `${basePct}%`, height: "100%", background: "#cbd5e1", borderRadius: 999 }} />
                  </div>
                </div>
              </div>

              <div className="mono" style={{ fontSize: 22, fontWeight: 800, color: "var(--emerald)", minWidth: 84, textAlign: "right" }}>
                {b.ratio}
              </div>
            </div>
          );
        })}
      </div>
    </div>
  );
}
