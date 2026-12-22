import React, { useState } from "react";
import { ArrowRight, Cpu, Layers, Zap, Check, Copy, CheckCircle2, Download } from "lucide-react";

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
    { label: "1-Broker Produce", value: "253,518", unit: "msg/s", note: "1.69x vs Modern OMB" },
    { label: "3-Broker Produce (rf=2)", value: "237,239", unit: "msg/s", note: "1.19x vs Modern OMB" },
    { label: "KRaft Failover", value: "155.5", unit: "ms", note: "1.29x faster than OMB" },
    { label: "Median Latency (p50)", value: "32", unit: "us", note: "Zero GC pauses" },
  ];

  const pillars = [
    {
      icon: Zap,
      title: "Faster Than Modern Kafka OMB",
      desc: "Outperforms Modern Kafka (OMB) on single-broker produce (1.69x), 3-broker replicated produce (1.19x), and KRaft failover (155.5 ms vs 200 ms).",
    },
    {
      icon: Cpu,
      title: "< 300 KB Native C Binary",
      desc: "Deploys in milliseconds with zero JVM, zero Scala, and zero garbage-collection pauses. Ideal for edge nodes, containers, and local sandboxes.",
    },
    {
      icon: Layers,
      title: "Batteries Included, Zero Glue",
      desc: "Ships with built-in Tiered Storage offload, dual KRaft + custom TCP ZooKeeper consensus, and 5 zero-dependency client wrappers.",
    },
  ];

  const quickWins = [
    { label: "1-Broker Produce (Batch 50)", sid: "253,518 msg/s", other: "150,000 msg/s (Modern OMB)", ratio: "1.69x faster" },
    { label: "3-Broker Replicated Produce (rf=2)", sid: "237,239 msg/s", other: "200,000 msg/s (Modern OMB)", ratio: "1.19x faster" },
    { label: "1-Broker Consume (Pull)", sid: "289,494 msg/s", other: "22,000 msg/s (Classic Kafka)", ratio: "13.16x faster" },
    { label: "KRaft Controller Failover", sid: "155.5 ms", other: "200.0 ms (Modern OMB)", ratio: "1.29x faster" },
    { label: "Runtime Footprint", sid: "< 300 KB C binary", other: "500 MB+ JVM + Scala", ratio: "1,600x lighter" },
  ];

  const sdks = [
    { lang: "Python", snippet: 'SidKafka.connect("sidkafka://127.0.0.1:9092")' },
    { lang: "Node / TS", snippet: 'await SidKafka.connect("sidkafka://127.0.0.1:9092")' },
    { lang: "Go", snippet: 'sidkafka.Connect("sidkafka://127.0.0.1:9092")' },
    { lang: "Java", snippet: 'SidKafkaClient.connect("sidkafka://127.0.0.1:9092")' },
    { lang: "C / C++", snippet: 'skw_connect("sidkafka://127.0.0.1:9092")' },
  ];

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 60 }}>
      {/* Hero Section */}
      <section className="animate-fade-up" style={{ paddingTop: 12 }}>
        <div className="hero-grid" style={{ alignItems: "end" }}>
          <div>
            <div
              style={{
                display: "inline-flex",
                alignItems: "center",
                gap: 8,
                fontSize: 12,
                fontWeight: 700,
                color: "var(--brand-ink)",
                letterSpacing: "0.04em",
                marginBottom: 18,
              }}
            >
              <span>PURE C EVENT STREAMING • &lt; 300 KB BINARY • ZERO JVM</span>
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
              Streaming at C speed,{" "}
              <span
                className="serif-accent"
                style={{
                  fontSize: "1.1em",
                  color: "var(--brand-ink)",
                  textDecoration: "underline",
                  textDecorationColor: "#F9B41F",
                  textUnderlineOffset: "6px",
                }}
              >
                without the JVM tax.
              </span>
            </h1>

            <p
              style={{
                fontSize: 16.5,
                lineHeight: 1.65,
                color: "var(--muted)",
                margin: "0 0 30px",
                maxWidth: 590,
              }}
            >
              SidKafka replaces 500 MB+ JVM broker clusters with a single native C engine — hitting{" "}
              <strong style={{ color: "var(--ink)" }}>253,518 msg/s</strong> produce,{" "}
              <strong style={{ color: "var(--ink)" }}>289,494 msg/s</strong> consume, and{" "}
              <strong style={{ color: "var(--ink)" }}>155.5 ms</strong> KRaft failover with predictable 32 us median
              latency.
            </p>

            <div style={{ display: "flex", flexWrap: "wrap", gap: 12, alignItems: "center" }}>
              <button
                className="btn btn-primary"
                onClick={() => onNavigate("postoffice")}
                style={{ padding: "12px 24px", fontSize: 14, borderRadius: 999 }}
              >
                Try Interactive Demo <ArrowRight size={16} />
              </button>
              <button
                className="btn"
                onClick={() => onNavigate("benchmark")}
                style={{ padding: "12px 24px", fontSize: 14, borderRadius: 999 }}
              >
                See Full Benchmarks
              </button>
            </div>
          </div>

          {/* Live Engine Connection Card */}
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
                {status.running ? `● LIVE (PID ${status.pid})` : "● OFFLINE"}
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

        {/* Hairline-Divided Hero KPI Strip */}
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
              <div className="mono" style={{ fontSize: 11.5, fontWeight: 700, color: "var(--emerald)", marginTop: 4 }}>
                {h.note}
              </div>
            </div>
          ))}
        </div>
      </section>

      {/* Why Teams Switch to SidKafka */}
      <section style={{ paddingTop: 40, borderTop: "1px solid var(--border)" }}>
        <div style={{ marginBottom: 26 }}>
          <div style={{ fontSize: 12, fontWeight: 700, color: "var(--brand-ink)", marginBottom: 6 }}>
            WHY SIDKAFKA
          </div>
          <h2 style={{ fontSize: 28, fontWeight: 800, letterSpacing: "-0.03em", margin: 0 }}>
            Built to outperform traditional &amp; modern JVM brokers.
          </h2>
        </div>

        <div className="bento-3" style={{ gap: 28 }}>
          {pillars.map((p, idx) => {
            const Icon = p.icon;
            return (
              <div key={p.title} className={`stagger-${idx + 1}`} style={{ display: "flex", flexDirection: "column", gap: 10 }}>
                <div style={{ display: "inline-flex", alignItems: "center", gap: 8, color: "var(--ink)", fontWeight: 700, fontSize: 16 }}>
                  <Icon size={17} color="var(--brand-ink)" />
                  <span>{p.title}</span>
                </div>
                <p style={{ fontSize: 13.5, color: "var(--muted)", margin: 0, lineHeight: 1.65 }}>{p.desc}</p>
              </div>
            );
          })}
        </div>
      </section>

      {/* Head-to-Head Win Snapshot */}
      <section style={{ paddingTop: 40, borderTop: "1px solid var(--border)" }}>
        <div style={{ display: "flex", flexWrap: "wrap", justifyContent: "space-between", alignItems: "baseline", gap: 12, marginBottom: 18 }}>
          <div>
            <h3 style={{ margin: 0, fontSize: 20, fontWeight: 800, letterSpacing: "-0.02em" }}>
              Where SidKafka Beats the Competition
            </h3>
            <p style={{ margin: "4px 0 0", fontSize: 13.5, color: "var(--muted)" }}>
              Verified Release-build benchmarks against Traditional Kafka and Current Kafka (OMB).
            </p>
          </div>
          <button
            onClick={() => onNavigate("benchmark")}
            style={{
              background: "none",
              border: "none",
              padding: 0,
              fontSize: 13,
              fontWeight: 700,
              color: "var(--brand-ink)",
              cursor: "pointer",
              display: "inline-flex",
              alignItems: "center",
              gap: 5,
            }}
          >
            Full 13-Row Comparison <ArrowRight size={14} />
          </button>
        </div>

        <div style={{ borderTop: "1px solid var(--border)" }}>
          {quickWins.map((w) => (
            <div
              key={w.label}
              style={{
                display: "grid",
                gridTemplateColumns: "1.4fr 1fr 1.1fr auto",
                alignItems: "center",
                gap: 16,
                padding: "13px 4px",
                borderBottom: "1px solid var(--border)",
                fontSize: 13,
              }}
            >
              <span style={{ fontWeight: 700, color: "var(--ink)" }}>{w.label}</span>
              <span className="mono" style={{ fontWeight: 700, color: "var(--emerald)", display: "inline-flex", alignItems: "center", gap: 6 }}>
                <CheckCircle2 size={14} /> {w.sid}
              </span>
              <span className="mono" style={{ color: "var(--muted)" }}>vs. {w.other}</span>
              <span className="mono" style={{ fontWeight: 800, color: "var(--emerald)", textAlign: "right" }}>
                {w.ratio}
              </span>
            </div>
          ))}
        </div>
      </section>

      {/* Connect in 1 Line + 3-Step Quickstart */}
      <section style={{ paddingTop: 40, borderTop: "1px solid var(--border)" }}>
        <div style={{ display: "flex", flexWrap: "wrap", justifyContent: "space-between", alignItems: "flex-end", gap: 16, marginBottom: 22 }}>
          <div>
            <div style={{ fontSize: 12, fontWeight: 700, color: "var(--brand-ink)", marginBottom: 6 }}>
              DEVELOPER QUICKSTART
            </div>
            <h3 style={{ margin: 0, fontSize: 22, fontWeight: 800, letterSpacing: "-0.02em" }}>
              Up and running in 3 steps
            </h3>
          </div>
          <div style={{ display: "flex", gap: 10, flexWrap: "wrap" }}>
            <a
              href="/api/download/broker"
              download
              className="btn btn-primary"
              style={{ textDecoration: "none", borderRadius: 999 }}
            >
              <Download size={14} /> Download Broker Binary
            </a>
            <a
              href="https://github.com/SiddharthPalod/SidKafka/releases/latest"
              target="_blank"
              rel="noreferrer"
              className="btn"
              style={{ textDecoration: "none", borderRadius: 999 }}
            >
              GitHub Releases
            </a>
          </div>
        </div>

        <div className="bento-3" style={{ gap: 24, marginBottom: 28 }}>
          {[
            ["1. Start the Broker", "./kafka start --mode kraft --port 9092", "Runs a single < 300 KB native binary with zero JVM or external ZooKeeper."],
            ["2. Copy a 1-File Wrapper", "wrappers/python | node | go | java | c", "Zero external dependencies. Drop the wrapper file straight into your app."],
            ["3. Connect & Stream", 'SidKafka.connect("sidkafka://127.0.0.1:9092")', "Create topics, produce batches, join consumer groups, and commit offsets."],
          ].map(([title, cmd, desc]) => (
            <div key={title} style={{ paddingTop: 14, borderTop: "1px solid var(--border)" }}>
              <div style={{ fontSize: 14, fontWeight: 700, color: "var(--ink)" }}>{title}</div>
              <code className="mono" style={{ display: "block", fontSize: 12, color: "var(--brand-ink)", margin: "6px 0" }}>
                {cmd}
              </code>
              <div style={{ fontSize: 12.5, color: "var(--muted)" }}>{desc}</div>
            </div>
          ))}
        </div>

        <div style={{ display: "flex", justifyContent: "space-between", alignItems: "baseline", marginBottom: 12 }}>
          <h4 style={{ margin: 0, fontSize: 14, fontWeight: 700, color: "var(--ink-2)" }}>All 5 Zero-Dependency SDKs</h4>
          <span style={{ fontSize: 12, color: "var(--muted)" }}>Connect like MySQL</span>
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
              <code className="mono" style={{ fontSize: 12.5, color: "var(--brand-ink)" }}>
                {s.snippet}
              </code>
            </div>
          ))}
        </div>
      </section>

      {/* Engineering Honesty & Tradeoffs */}
      <section style={{ paddingTop: 40, borderTop: "1px solid var(--border)" }}>
        <div style={{ marginBottom: 20 }}>
          <h3 style={{ margin: "0 0 6px", fontSize: 18, fontWeight: 800, letterSpacing: "-0.02em" }}>
            Engineering Transparency: Built-In Safeguards &amp; Tradeoffs
          </h3>
          <p style={{ margin: 0, fontSize: 13.5, color: "var(--muted)" }}>
            How SidKafka addresses the real-world tradeoffs of building a broker in C.
          </p>
        </div>

        <div className="bento-2" style={{ gap: 36 }}>
          <div style={{ borderTop: "1px solid var(--border)" }}>
            {[
              ["CRC32 Record Integrity", "Every 16B record header carries IEEE 802.3 CRC32 with torn-tail recovery on startup; verified by 5/5 CTest suites."],
              ["Surgical Memory Layout", "512B SBO stack protocol buffers, 64B inline ZNodes, 256-node slab allocator, and FNV-1a open-addressed index."],
            ].map(([title, body]) => (
              <div key={title} style={{ padding: "12px 0", borderBottom: "1px solid var(--border)" }}>
                <div style={{ fontSize: 13.5, fontWeight: 700, color: "var(--ink)" }}>{title}</div>
                <div style={{ fontSize: 13, color: "var(--muted)", marginTop: 3 }}>{body}</div>
              </div>
            ))}
          </div>

          <div style={{ borderTop: "1px solid var(--border)" }}>
            {[
              ["Scope & Ecosystem", "Includes 5 zero-dependency client wrappers and a C Streams API; enterprise Kafka Connect / Schema Registry remain outside scope."],
              ["Network & Replication Ceiling", "Once syscall overhead is removed, multi-broker throughput is bounded by loopback TCP and rf=2 replication rather than language speed."],
            ].map(([title, body]) => (
              <div key={title} style={{ padding: "12px 0", borderBottom: "1px solid var(--border)" }}>
                <div style={{ fontSize: 13.5, fontWeight: 700, color: "var(--ink)" }}>{title}</div>
                <div style={{ fontSize: 13, color: "var(--muted)", marginTop: 3 }}>{body}</div>
              </div>
            ))}
          </div>
        </div>
      </section>

      {/* Bottom CTA */}
      <section
        style={{
          paddingTop: 40,
          borderTop: "1px solid var(--border)",
          display: "flex",
          flexWrap: "wrap",
          justifyContent: "space-between",
          alignItems: "center",
          gap: 20,
        }}
      >
        <div>
          <h3 style={{ margin: "0 0 4px", fontSize: 22, fontWeight: 800, letterSpacing: "-0.02em" }}>
            See SidKafka run live on your machine.
          </h3>
          <p style={{ margin: 0, fontSize: 14, color: "var(--muted)" }}>
            Create topics, send custom messages, inspect .log segments on disk, and verify CRC32 integrity.
          </p>
        </div>
        <button
          className="btn btn-primary"
          onClick={() => onNavigate("postoffice")}
          style={{ padding: "12px 24px", fontSize: 14, borderRadius: 999 }}
        >
          Launch Interactive Demo <ArrowRight size={16} />
        </button>
      </section>
    </div>
  );
}
