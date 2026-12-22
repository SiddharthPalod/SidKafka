import React, { useState, useEffect } from "react";
import { Send, Inbox, Server, Plus, ShieldCheck, Sparkles, Mail } from "lucide-react";
import { api } from "../App.jsx";

export default function PostOfficeFlow({ status, storage, onRefresh }) {
  const topics = status.metadata?.topics || {};
  const topicNames = Object.keys(topics);

  const [selectedTopic, setSelectedTopic] = useState("orders");
  const [selectedPartition, setSelectedPartition] = useState(0);
  const [newTopicName, setNewTopicName] = useState("");
  const [newTopicParts, setNewTopicParts] = useState(3);
  const [messageText, setMessageText] = useState("Hello SidKafka! Order #1042 confirmed.");
  const [consumerGroup, setConsumerGroup] = useState("postoffice-readers");

  const [lastSent, setLastSent] = useState(null);
  const [delivered, setDelivered] = useState(null);
  const [flyPacket, setFlyPacket] = useState(0);
  const [sending, setSending] = useState(false);
  const [pickingUp, setPickingUp] = useState(false);

  useEffect(() => {
    if (topicNames.length > 0 && !topics[selectedTopic]) {
      setSelectedTopic(topicNames[0]);
      setSelectedPartition(0);
    }
  }, [topicNames, selectedTopic, topics]);

  const parts = topics[selectedTopic] || [];
  const folderName = `${selectedTopic}-${selectedPartition}`;
  const diskPart = (storage.partitions || []).find((p) => p.partition === folderName);
  const diskRecords = diskPart ? diskPart.segments.flatMap((s) => s.records) : [];

  async function handleCreateTopic(e) {
    e.preventDefault();
    const name = newTopicName.trim();
    if (!name) return;
    try {
      await api("/api/topic", "POST", { topic: name, partitions: Number(newTopicParts) || 3 });
      setSelectedTopic(name);
      setSelectedPartition(0);
      setNewTopicName("");
      await onRefresh();
    } catch (err) {
      alert(err.message);
    }
  }

  async function handleProduce(count) {
    if (!messageText) return;
    setSending(true);
    try {
      const r = await api("/api/produce", "POST", {
        topic: selectedTopic,
        partition: selectedPartition,
        value: messageText,
        count,
      });
      setFlyPacket((k) => k + 1);
      setLastSent({
        value: count === 1 ? r.value : `${r.value} #${count}`,
        rawLabel: count === 1 ? r.value : `[Batch of ${count}] "${r.value} #1..#${count}"`,
        crc32: r.crc32,
        bytes: r.payload_bytes,
        offset: r.base_offset,
        topic: r.topic,
        partition: r.partition,
        sbo: r.sbo_stack,
        latencyUs: r.latency_us,
      });
      await onRefresh();
    } catch (err) {
      alert(err.message);
    } finally {
      setSending(false);
    }
  }

  async function handleConsume(fromStart) {
    setPickingUp(true);
    try {
      const body = {
        topic: selectedTopic,
        partition: selectedPartition,
        group: consumerGroup.trim() || "postoffice-readers",
      };
      if (fromStart) body.offset = 0;
      const r = await api("/api/consume", "POST", body);
      setFlyPacket((k) => k + 1);
      const exactMatch =
        lastSent &&
        lastSent.topic === selectedTopic &&
        lastSent.partition === selectedPartition &&
        r.messages.some((m) => m.value === lastSent.value && m.crc32 === lastSent.crc32);
      setDelivered({ ...r, exactMatch });
      await onRefresh();
    } catch (err) {
      alert(err.message);
    } finally {
      setPickingUp(false);
    }
  }

  return (
    <div className="animate-fade-up" style={{ display: "flex", flexDirection: "column", gap: 32 }}>
      {/* Editorial Header + Topic Switcher */}
      <div
        style={{
          display: "flex",
          flexWrap: "wrap",
          alignItems: "flex-end",
          justifyContent: "space-between",
          gap: 20,
          paddingBottom: 24,
          borderBottom: "1px solid var(--border)",
        }}
      >
        <div>
          <div style={{ fontSize: 12, fontWeight: 700, color: "var(--blue)", marginBottom: 6 }}>
            LIVE POST OFFICE EXPLORER
          </div>
          <h2 style={{ fontSize: 30, fontWeight: 800, letterSpacing: "-0.03em", margin: "0 0 6px" }}>
            Send, Store &amp; Verify Integrity
          </h2>
          <div style={{ display: "flex", alignItems: "center", gap: 10, marginTop: 10 }}>
            <span style={{ fontSize: 13, color: "var(--muted)" }}>Active Topic:</span>
            <select
              className="input"
              value={selectedTopic}
              onChange={(e) => {
                setSelectedTopic(e.target.value);
                setSelectedPartition(0);
              }}
              style={{ fontWeight: 700, padding: "6px 10px" }}
            >
              {topicNames.map((t) => (
                <option key={t} value={t}>
                  {t}
                </option>
              ))}
            </select>
            <span className="mono" style={{ fontSize: 12, color: "var(--muted)" }}>
              {parts.length} partition{parts.length === 1 ? "" : "s"}
            </span>
          </div>
        </div>

        <form onSubmit={handleCreateTopic} style={{ display: "flex", flexWrap: "wrap", alignItems: "flex-end", gap: 8 }}>
          <div>
            <div style={{ fontSize: 11, fontWeight: 600, color: "var(--muted)" }}>New Topic</div>
            <input
              className="input"
              placeholder="e.g. payments"
              value={newTopicName}
              onChange={(e) => setNewTopicName(e.target.value)}
              style={{ width: 150, marginTop: 3 }}
            />
          </div>
          <div>
            <div style={{ fontSize: 11, fontWeight: 600, color: "var(--muted)" }}>Partitions</div>
            <input
              className="input"
              type="number"
              min={1}
              max={12}
              value={newTopicParts}
              onChange={(e) => setNewTopicParts(e.target.value)}
              style={{ width: 70, marginTop: 3 }}
            />
          </div>
          <button type="submit" className="btn btn-primary" style={{ borderRadius: 999 }}>
            <Plus size={14} /> Create Topic
          </button>
        </form>
      </div>

      {/* Open Animated Packet Transit Line (No Box) */}
      <div
        style={{
          display: "grid",
          gridTemplateColumns: "auto 1fr auto 1fr auto",
          alignItems: "center",
          gap: 14,
          padding: "4px 0",
        }}
      >
        <span style={{ fontSize: 12, fontWeight: 700, color: "var(--blue)" }}>Sender</span>
        <div className="packet-lane">
          <div className="packet-track" />
          {flyPacket > 0 && (
            <div key={`p1-${flyPacket}`} className="packet-dot">
              <Mail size={12} />
            </div>
          )}
        </div>
        <span className="mono" style={{ fontSize: 12, fontWeight: 700, color: "var(--violet)" }}>
          C Broker ({selectedTopic}-{selectedPartition})
        </span>
        <div className="packet-lane">
          <div className="packet-track" />
          {flyPacket > 0 && (
            <div key={`p2-${flyPacket}`} className="packet-dot" style={{ animationDelay: "0.18s" }}>
              <Mail size={12} />
            </div>
          )}
        </div>
        <span style={{ fontSize: 12, fontWeight: 700, color: "var(--emerald)" }}>Recipient</span>
      </div>

      {/* 3-Column Open Workspace (Single Subtle Surface per Stage, No Nested Boxes) */}
      <div className="bento-3" style={{ gap: 24 }}>
        {/* 1. SENDER */}
        <div style={{ display: "flex", flexDirection: "column", justifyContent: "space-between", gap: 18 }}>
          <div>
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 8 }}>
              <span style={{ display: "inline-flex", alignItems: "center", gap: 6, fontSize: 12, fontWeight: 700, color: "var(--blue)" }}>
                <Send size={13} /> 1. SENDER (PRODUCER)
              </span>
              <span className="mono" style={{ fontSize: 11, color: "var(--muted)" }}>SK_MSG_PRODUCE</span>
            </div>

            <p style={{ fontSize: 13, color: "var(--muted)", margin: "0 0 14px" }}>
              Write a custom message and mail it over TCP to a partition mailbox.
            </p>

            <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
              <select
                className="input"
                value={selectedPartition}
                onChange={(e) => setSelectedPartition(Number(e.target.value))}
                style={{ width: "100%" }}
              >
                {parts.map((p) => (
                  <option key={p.id} value={p.id}>
                    Mailbox #{p.id} ({p.high_watermark} msgs)
                  </option>
                ))}
              </select>

              <textarea
                className="input"
                rows={3}
                value={messageText}
                onChange={(e) => setMessageText(e.target.value)}
                style={{ width: "100%", resize: "vertical" }}
              />

              <div style={{ display: "flex", flexWrap: "wrap", gap: 6 }}>
                <button
                  type="button"
                  className="btn"
                  style={{ padding: "4px 10px", fontSize: 11, borderRadius: 999 }}
                  onClick={() => setMessageText("Hello SidKafka! Order #1042 confirmed.")}
                >
                  Order Text
                </button>
                <button
                  type="button"
                  className="btn"
                  style={{ padding: "4px 10px", fontSize: 11, borderRadius: 999 }}
                  onClick={() => setMessageText(JSON.stringify({ event: "payment_ok", amount: 99.5 }))}
                >
                  JSON Event
                </button>
                <button
                  type="button"
                  className="btn"
                  style={{ padding: "4px 10px", fontSize: 11, borderRadius: 999 }}
                  onClick={() => setMessageText("LARGE_MAIL:" + "A".repeat(600))}
                >
                  Large (&gt;512B Heap)
                </button>
              </div>

              <div style={{ display: "flex", gap: 8, marginTop: 4 }}>
                <button className="btn btn-primary" disabled={sending} onClick={() => handleProduce(1)} style={{ flex: 1, borderRadius: 999 }}>
                  <Send size={13} /> Send Letter
                </button>
                <button className="btn" disabled={sending} onClick={() => handleProduce(4)} style={{ flex: 1, borderRadius: 999 }}>
                  <Sparkles size={13} /> 4x Bundle
                </button>
              </div>
            </div>
          </div>

          <div
            key={lastSent ? `sent-${lastSent.offset}-${lastSent.crc32}` : "sent-empty"}
            className={lastSent ? "animate-pop" : ""}
            style={{ paddingTop: 14, borderTop: "1px solid var(--border)" }}
          >
            <div style={{ fontSize: 11, fontWeight: 700, textTransform: "uppercase", color: "var(--muted)" }}>
              Last Sent Letter
            </div>
            <div className="mono" style={{ fontSize: 12, marginTop: 5, wordBreak: "break-all", color: lastSent ? "var(--ink)" : "var(--muted)" }}>
              {lastSent ? lastSent.rawLabel : "No letter sent yet."}
            </div>
            {lastSent && (
              <div className="mono" style={{ fontSize: 11, marginTop: 5, color: "var(--blue)", fontWeight: 600 }}>
                Offset {lastSent.offset} • {lastSent.bytes} B ({lastSent.sbo ? "SBO Stack" : "Heap"}) • CRC {lastSent.crc32}
              </div>
            )}
          </div>
        </div>

        {/* 2. POST OFFICE (BROKER & MAILBOXES) */}
        <div style={{ display: "flex", flexDirection: "column", justifyContent: "space-between", gap: 18 }}>
          <div>
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 8 }}>
              <span style={{ display: "inline-flex", alignItems: "center", gap: 6, fontSize: 12, fontWeight: 700, color: "var(--violet)" }}>
                <Server size={13} /> 2. POST OFFICE (BROKER)
              </span>
              <span className="mono" style={{ fontSize: 11, color: "var(--muted)" }}>Partition.c</span>
            </div>

            <p style={{ fontSize: 13, color: "var(--muted)", margin: "0 0 14px" }}>
              Stamps an immutable <strong>Offset #</strong> + <strong>CRC32</strong> seal and appends to <code className="mono">.log</code>.
            </p>

            <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fill, minmax(105px, 1fr))", gap: 8 }}>
              {parts.map((p) => {
                const active = p.id === selectedPartition;
                return (
                  <div
                    key={p.id}
                    onClick={() => setSelectedPartition(p.id)}
                    style={{
                      padding: "10px 12px",
                      borderRadius: 11,
                      cursor: "pointer",
                      background: active ? "var(--violet-soft)" : "var(--surface)",
                      border: active ? "1.5px solid var(--violet)" : "1px solid var(--border)",
                      transition: "all 0.15s ease",
                    }}
                  >
                    <div style={{ display: "flex", justifyContent: "space-between", fontSize: 11, fontWeight: 700, color: "var(--muted)" }}>
                      <span>Box #{p.id}</span>
                      <span className="mono">L:{p.leader_id}</span>
                    </div>
                    <div className="mono" style={{ fontSize: 22, fontWeight: 800, marginTop: 2 }}>
                      {p.high_watermark}
                    </div>
                  </div>
                );
              })}
            </div>
          </div>

          <div style={{ paddingTop: 14, borderTop: "1px solid var(--border)" }}>
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
              <span style={{ fontSize: 11, fontWeight: 700, textTransform: "uppercase", color: "var(--muted)" }}>
                On-Disk Records
              </span>
              <span className="mono" style={{ fontSize: 11, color: "var(--violet)", fontWeight: 700 }}>
                {folderName}/
              </span>
            </div>
            <div className="mono" style={{ fontSize: 12, marginTop: 6, maxHeight: 140, overflowY: "auto" }}>
              {diskRecords.length === 0 ? (
                <span style={{ color: "var(--muted)" }}>Empty mailbox on disk.</span>
              ) : (
                diskRecords
                  .slice(-5)
                  .reverse()
                  .map((r) => (
                    <div key={r.offset} style={{ padding: "4px 0", borderBottom: "1px solid var(--border)" }}>
                      <span style={{ color: "var(--violet)", fontWeight: 700 }}>off={r.offset}</span>{" "}
                      <span style={{ color: "var(--muted)" }}>({r.length}B, {r.crc32})</span> {r.preview}
                    </div>
                  ))
              )}
            </div>
          </div>
        </div>

        {/* 3. RECIPIENT */}
        <div style={{ display: "flex", flexDirection: "column", justifyContent: "space-between", gap: 18 }}>
          <div>
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 8 }}>
              <span style={{ display: "inline-flex", alignItems: "center", gap: 6, fontSize: 12, fontWeight: 700, color: "var(--emerald)" }}>
                <Inbox size={13} /> 3. RECIPIENT (CONSUMER)
              </span>
              <span className="mono" style={{ fontSize: 11, color: "var(--muted)" }}>FETCH + COMMIT</span>
            </div>

            <p style={{ fontSize: 13, color: "var(--muted)", margin: "0 0 14px" }}>
              Pick up mail and verify the delivered message matches byte-for-byte.
            </p>

            <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
              <input
                className="input"
                value={consumerGroup}
                onChange={(e) => setConsumerGroup(e.target.value)}
                placeholder="Consumer group name"
                style={{ width: "100%" }}
              />

              <div style={{ display: "flex", gap: 8 }}>
                <button className="btn btn-emerald" disabled={pickingUp} onClick={() => handleConsume(false)} style={{ flex: 1, borderRadius: 999 }}>
                  <Inbox size={13} /> Pick Up New
                </button>
                <button className="btn" disabled={pickingUp} onClick={() => handleConsume(true)} style={{ borderRadius: 999 }}>
                  From Start
                </button>
              </div>
            </div>
          </div>

          <div
            key={delivered ? `del-${delivered.committed_offset}-${delivered.messages.length}` : "del-empty"}
            className={delivered ? "animate-pop" : ""}
            style={{
              paddingTop: 14,
              borderTop: delivered?.exactMatch ? "2px solid var(--emerald)" : "1px solid var(--border)",
            }}
          >
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", gap: 6 }}>
              <span style={{ fontSize: 11, fontWeight: 700, textTransform: "uppercase", color: "var(--muted)" }}>
                Delivered Letter
              </span>
              {delivered?.exactMatch && (
                <span className="mono" style={{ display: "inline-flex", alignItems: "center", gap: 4, fontSize: 11, fontWeight: 800, color: "var(--emerald)" }}>
                  <ShieldCheck size={14} /> EXACT MATCH (CRC32 VERIFIED)
                </span>
              )}
            </div>

            <div className="mono" style={{ fontSize: 12, marginTop: 6, maxHeight: 140, overflowY: "auto" }}>
              {!delivered ? (
                <span style={{ color: "var(--muted)" }}>Click "Pick Up New" to fetch from the C broker.</span>
              ) : delivered.messages.length === 0 ? (
                <span style={{ color: "var(--muted)" }}>Caught up! No unread mail in {selectedTopic}-{selectedPartition}.</span>
              ) : (
                delivered.messages.slice(-5).map((m) => (
                  <div key={m.offset} style={{ padding: "4px 0", borderBottom: "1px solid var(--border)" }}>
                    <span style={{ color: "var(--emerald)", fontWeight: 700 }}>off={m.offset}</span>{" "}
                    <span style={{ color: "var(--muted)" }}>[{m.crc32}]</span> {m.value}
                  </div>
                ))
              )}
            </div>

            {delivered && (
              <div className="mono" style={{ fontSize: 11, marginTop: 6, color: "var(--emerald)", fontWeight: 600 }}>
                Committed offset → {delivered.committed_offset} ({delivered.latency_us} us)
              </div>
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
