import React, { useState } from "react";
import { ArrowRight, Cpu, Layers, ShieldCheck, Zap, Check, Copy } from "lucide-react";

export default function OverviewPage({ status, onNavigate }) {
  const [copied, setCopied] = useState(false);

  const topics = status.metadata?.topics || {};
  const topicCount = Object.keys(topics).length;
  const totalPartitions = Object.values(topics).reduce((acc, arr) => acc + arr.length, 0);
  const totalStored = Object.values(topics)
    .flat()
    .reduce((acc, p) => acc + (p.high_watermark || 0), 0);

  function copyUri() {
    navigator.clipboard?.writeText(`sidkafka://127.0.0.1:${status.port || 9092}`);
    setCopied(true);
    setTimeout(() => setCopied(false), 1500);
  }

  const highlights = [
    { label: "3-Broker Produce (rf=2)", value: "199,279", unit: "msg/s", note: "1.00x TIE vs Modern OMB", color: "var(--emerald)" },
    { label: "Storage Read (64KB)", value: "192,775", unit: "msg/s", note: "8.76x vs Classic Kafka", color: "var(--emerald)" },
    { label: "1-Broker Consume", value: "145,852", unit: "msg/s", note: "6.63x vs Classic Kafka", color: "var(--emerald)" },
    { label: "1-Broker Produce", value: "119,423", unit: "msg/s", note: "2.39x vs Classic Kafka", color: "var(--emerald)" },
  ];

  const pillars = [
    {
      icon: Zap,
      title: "Predictable C Latency",
      desc: "Eliminates JVM heap bloat and stop-the-world GC spikes using a 512-byte inline SBO stack buffer and rwlock-protected sparse-index lookups.",
    },
    {
      icon: Layers,
      title: "Dual Consensus: KRaft & ZK",
      desc: "Switch seamlessly between ZooKeeper-less KRaft Raft consensus and classical embedded TCP ZooKeeper with automatic controller failover.",
    },
    {
      icon: ShieldCheck,
      title: "Tiered Storage & CRC32",
      desc: "Every record is sealed with IEEE 802.3 CRC32. Cold segments offload automatically while reads replay transparently across hot and cold tiers.",
    },
  ];

  const sdks = [
    { lang: "Python", snippet: 'SidKafka.connect("sidkafka://127.0.0.1:9092")' },
    { lang: "Node / TS", snippet: 'await SidKafka.connect("sidkafka://127.0.0.1:9092")' },
    { lang: "Go", snippet: 'sidkafka.Connect("sidkafka://127.0.0.1:9092")' },
    { lang: "Java", snippet: 'SidKafkaClient.connect("sidkafka://127.0.0.1:9092")' },
    { lang: "C / C++", snippet: 'skw_connect("sidkafka://127.0.0.1:9092")' },
  ];

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 56 }}>
      {/* Open Editorial Hero (No Outer Box) */}
      <section className="animate-fade-up" style={{ paddingTop: 12 }}>
        <div className="hero-grid" style={{ alignItems: "end" }}>
          <div>
            <div
              style={{
                display: "inline-flex",
                alignItems: "center",
                gap: 8,
                fontSize: 12,
                fontWeight: 600,
                color: "var(--blue)",
                letterSpacing: "0.02em",
                marginBottom: 18,
              }}
            >
              <Cpu size={14} />
              <span>PURE C EVENT STREAMING ENGINE</span>
            </div>

            <h1
              style={{
                fontSize: "clamp(38px, 5vw, 60px)",
                fontWeight: 800,
                letterSpacing: "-0.04em",
                lineHeight: 1.03,
                margin: "0 0 20px",
                color: "var(--ink)",
              }}
            >
              Kafka-grade streaming,{" "}
              <span className="serif-accent" style={{ fontSize: "1.1em", color: "var(--brand-ink)", textDecoration: "underline", textDecorationColor: "#F9B41F", textUnderlineOffset: "6px" }}>
                without the JVM.
              </span>
            </h1>

            <p
              style={{
                fontSize: 16.5,
                lineHeight: 1.65,
                color: "var(--muted)",
                margin: "0 0 30px",
                maxWidth: 580,
              }}
            >
              Segmented append-only logs, sparse indexing, tiered storage, and KRaft / ZooKeeper consensus in a single
              native C binary — delivering up to{" "}
              <strong style={{ color: "var(--ink)" }}>199,279 msg/s</strong> on 3-broker replicated produce and{" "}
              <strong style={{ color: "var(--ink)" }}>8.76x higher read throughput</strong> than the classic Kafka
              baseline.
            </p>

            <div style={{ display: "flex", flexWrap: "wrap", gap: 12, alignItems: "center" }}>
              <button
                className="btn btn-primary"
                onClick={() => onNavigate("postoffice")}
                style={{ padding: "12px 24px", fontSize: 14, borderRadius: 999 }}
              >
                Launch Interactive Demo <ArrowRight size={16} />
              </button>
              <button
                className="btn"
                onClick={() => onNavigate("benchmark")}
                style={{ padding: "12px 24px", fontSize: 14, borderRadius: 999 }}
              >
                View Benchmarks
              </button>
            </div>
          </div>

          {/* Minimal Live Connection Bar (Single Subtle Surface) */}
          <div
            style={{
              background: "var(--surface)",
              border: "1px solid var(--border)",
              borderRadius: 16,
              padding: "20px 22px",
              display: "flex",
              flexDirection: "column",
              gap: 16,
              boxShadow: "var(--shadow)",
            }}
          >
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
              <span style={{ fontSize: 12, fontWeight: 700, color: "var(--ink)" }}>Live Local Engine</span>
              <span className="mono" style={{ fontSize: 11, color: status.running ? "var(--emerald)" : "var(--rose)", fontWeight: 700 }}>
                {status.running ? `● CONNECTED (PID ${status.pid})` : "● OFFLINE"}
              </span>
            </div>

            <div
              style={{
                display: "grid",
                gridTemplateColumns: "repeat(3, 1fr)",
                borderTop: "1px solid var(--border)",
                borderBottom: "1px solid var(--border)",
                padding: "12px 0",
              }}
            >
              <div>
                <div style={{ fontSize: 11, color: "var(--muted)" }}>Consensus</div>
                <div className="mono" style={{ fontSize: 14, fontWeight: 700, marginTop: 2 }}>
                  {(status.mode || "kraft").toUpperCase()}
                </div>
              </div>
              <div>
                <div style={{ fontSize: 11, color: "var(--muted)" }}>Topics</div>
                <div className="mono" style={{ fontSize: 14, fontWeight: 700, marginTop: 2 }}>
                  {topicCount} ({totalPartitions}p)
                </div>
              </div>
              <div>
                <div style={{ fontSize: 11, color: "var(--muted)" }}>Stored</div>
                <div className="mono" style={{ fontSize: 14, fontWeight: 700, marginTop: 2 }}>
                  {totalStored} msgs
                </div>
              </div>
            </div>

            <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between", gap: 8 }}>
              <code className="mono" style={{ fontSize: 12, color: "var(--ink-2)" }}>
                sidkafka://127.0.0.1:{status.port || 9092}
              </code>
              <button
                onClick={copyUri}
                style={{
                  border: "none",
                  background: "var(--surface-2)",
                  color: "var(--ink-2)",
                  padding: "5px 10px",
                  borderRadius: 999,
                  fontSize: 11,
                  fontWeight: 600,
                  cursor: "pointer",
                  display: "inline-flex",
                  alignItems: "center",
                  gap: 4,
                }}
              >
                {copied ? <Check size={12} color="var(--emerald)" /> : <Copy size={12} />}
                {copied ? "Copied" : "Copy"}
              </button>
            </div>
          </div>
        </div>

        {/* Hairline-Divided Metric Strip (No 4 Boxes) */}
        <div
          className="bento-4"
          style={{
            marginTop: 48,
            paddingTop: 28,
            borderTop: "1px solid var(--border)",
          }}
        >
          {highlights.map((h, i) => (
            <div
              key={h.label}
              className={`stagger-${i + 1}`}
              style={{
                paddingLeft: i === 0 ? 0 : 18,
                borderLeft: i === 0 ? "none" : "1px solid var(--border)",
              }}
            >
              <div style={{ fontSize: 12, fontWeight: 600, color: "var(--muted)" }}>{h.label}</div>
              <div style={{ display: "flex", alignItems: "baseline", gap: 6, marginTop: 6 }}>
                <span className="mono" style={{ fontSize: 30, fontWeight: 800, letterSpacing: "-0.03em" }}>
                  {h.value}
                </span>
                <span className="mono" style={{ fontSize: 12, color: "var(--muted)" }}>
                  {h.unit}
                </span>
              </div>
              <div className="mono" style={{ fontSize: 11.5, fontWeight: 700, color: h.color, marginTop: 4 }}>
                {h.note}
              </div>
            </div>
          ))}
        </div>
      </section>

      {/* Open 3-Column Pillars (No Boxes) */}
      <section
        className="bento-3"
        style={{
          paddingTop: 36,
          borderTop: "1px solid var(--border)",
        }}
      >
        {pillars.map((p, idx) => {
          const Icon = p.icon;
          return (
            <div key={p.title} className={`stagger-${idx + 1}`} style={{ display: "flex", flexDirection: "column", gap: 10 }}>
              <div style={{ display: "inline-flex", alignItems: "center", gap: 8, color: "var(--ink)", fontWeight: 700, fontSize: 16 }}>
                <Icon size={17} color="var(--blue)" />
                <span>{p.title}</span>
              </div>
              <p style={{ fontSize: 13.5, color: "var(--muted)", margin: 0, lineHeight: 1.65 }}>{p.desc}</p>
            </div>
          );
        })}
      </section>

      {/* Single Clean SDK List (No 5 Boxes) */}
      <section style={{ paddingTop: 36, borderTop: "1px solid var(--border)" }}>
        <div style={{ display: "flex", justifyContent: "space-between", alignItems: "baseline", marginBottom: 16 }}>
          <h3 style={{ margin: 0, fontSize: 16, fontWeight: 700 }}>Drop-In Zero-Dependency SDKs</h3>
          <span style={{ fontSize: 12, color: "var(--muted)" }}>Single-file wrappers • Connect like MySQL</span>
        </div>
        <div style={{ borderTop: "1px solid var(--border)" }}>
          {sdks.map((s) => (
            <div
              key={s.lang}
              style={{
                display: "flex",
                flexWrap: "wrap",
                justifyContent: "space-between",
                alignItems: "center",
                padding: "11px 4px",
                borderBottom: "1px solid var(--border)",
                gap: 12,
              }}
            >
              <span style={{ fontSize: 13, fontWeight: 600, color: "var(--ink-2)", minWidth: 100 }}>{s.lang}</span>
              <code className="mono" style={{ fontSize: 12.5, color: "var(--blue)" }}>
                {s.snippet}
              </code>
            </div>
          ))}
        </div>
      </section>
    </div>
  );
}
