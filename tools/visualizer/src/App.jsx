import React, { useEffect, useState, useCallback } from "react";
import { Power, RefreshCw } from "lucide-react";
import OverviewPage from "./components/OverviewPage.jsx";
import PostOfficeFlow from "./components/PostOfficeFlow.jsx";
import BenchmarkPage from "./components/BenchmarkPage.jsx";
import DiskLogsPage from "./components/DiskLogsPage.jsx";

export async function api(path, method = "GET", body = null) {
  const opts = { method, headers: {} };
  if (body !== null) {
    opts.headers["Content-Type"] = "application/json";
    opts.body = JSON.stringify(body);
  }
  const res = await fetch(path, opts);
  const data = await res.json();
  if (!res.ok) throw new Error(data.error || "Request failed");
  return data;
}

export default function App() {
  const [page, setPage] = useState("overview");
  const [status, setStatus] = useState({ running: false, mode: "kraft", port: 9092, metadata: null });
  const [storage, setStorage] = useState({ data_dir: "", partitions: [] });
  const [logs, setLogs] = useState([]);
  const [modeInput, setModeInput] = useState("kraft");
  const [busyBroker, setBusyBroker] = useState(false);

  const refreshAll = useCallback(async () => {
    try {
      const [st, stor, lg] = await Promise.all([
        api("/api/status"),
        api("/api/storage"),
        api("/api/logs"),
      ]);
      setStatus(st);
      setStorage(stor);
      setLogs(lg.logs || []);
      if (st.mode) setModeInput(st.mode);
    } catch {
      // Ignore transient poll errors while restarting
    }
  }, []);

  useEffect(() => {
    refreshAll();
    const id = setInterval(refreshAll, 2500);
    return () => clearInterval(id);
  }, [refreshAll]);

  async function handleStartSwitch(nextMode) {
    const targetMode = nextMode || modeInput;
    setModeInput(targetMode);
    setBusyBroker(true);
    try {
      await api("/api/broker/start", "POST", { mode: targetMode, port: 9092, reset_data: false });
      await refreshAll();
    } catch (e) {
      alert(e.message);
    } finally {
      setBusyBroker(false);
    }
  }

  async function handleStop() {
    setBusyBroker(true);
    try {
      await api("/api/broker/stop", "POST", {});
      await refreshAll();
    } finally {
      setBusyBroker(false);
    }
  }

  const tabs = [
    { id: "overview", label: "Overview" },
    { id: "postoffice", label: "Interactive Demo" },
    { id: "benchmark", label: "Benchmarks" },
    { id: "internals", label: "Internals" },
  ];

  return (
    <div style={{ minHeight: "100vh", display: "flex", flexDirection: "column" }}>
      {/* Clean Minimal Editorial Navbar */}
      <header
        style={{
          position: "sticky",
          top: 0,
          zIndex: 40,
          background: "rgba(250, 250, 249, 0.90)",
          backdropFilter: "blur(16px)",
          borderBottom: "1px solid var(--border)",
        }}
      >
        <div
          style={{
            maxWidth: 1240,
            margin: "0 auto",
            padding: "14px 28px",
            display: "flex",
            flexWrap: "wrap",
            alignItems: "center",
            justifyContent: "space-between",
            gap: 20,
          }}
        >
          {/* Minimal Brand Wordmark */}
          <button
            onClick={() => setPage("overview")}
            style={{
              background: "none",
              border: "none",
              padding: 0,
              cursor: "pointer",
              display: "flex",
              alignItems: "center",
              gap: 10,
              color: "var(--ink)",
            }}
          >
            <span
              style={{
                width: 26,
                height: 26,
                borderRadius: 7,
                background: "#F9B41F",
                color: "#090d16",
                display: "grid",
                placeItems: "center",
                fontWeight: 800,
                fontSize: 11,
                letterSpacing: "-0.02em",
              }}
            >
              SK
            </span>
            <span style={{ fontWeight: 800, fontSize: 16, letterSpacing: "-0.03em" }}>
              SidKafka
            </span>
            <span
              style={{
                width: 7,
                height: 7,
                borderRadius: "50%",
                background: status.running ? "var(--emerald)" : "var(--rose)",
                boxShadow: status.running ? "0 0 0 3px rgba(5, 150, 105, 0.16)" : "none",
              }}
              title={status.running ? "Broker Live" : "Broker Offline"}
            />
          </button>

          {/* Clean Borderless Text Links */}
          <nav style={{ display: "flex", alignItems: "center", gap: 28 }}>
            {tabs.map((t) => {
              const active = page === t.id;
              return (
                <button
                  key={t.id}
                  onClick={() => setPage(t.id)}
                  style={{
                    background: "none",
                    border: "none",
                    padding: "4px 0",
                    fontSize: 13.5,
                    fontWeight: active ? 700 : 500,
                    color: active ? "var(--ink)" : "var(--muted)",
                    cursor: "pointer",
                    position: "relative",
                    transition: "color 0.15s ease",
                  }}
                >
                  {t.label}
                  {active && (
                    <span
                      style={{
                        position: "absolute",
                        left: 0,
                        right: 0,
                        bottom: -2,
                        height: 2,
                        background: "#F9B41F",
                        borderRadius: 2,
                      }}
                    />
                  )}
                </button>
              );
            })}
          </nav>

          {/* Minimal Engine Status & Toggle */}
          <div style={{ display: "flex", alignItems: "center", gap: 14, fontSize: 12 }}>
            <span className="mono" style={{ color: "var(--muted)" }}>
              {status.running ? `${status.mode.toUpperCase()} :${status.port}` : "OFFLINE"}
            </span>

            <button
              disabled={busyBroker}
              onClick={() => handleStartSwitch(modeInput === "kraft" ? "zk" : "kraft")}
              title="Switch KRaft / ZooKeeper"
              style={{
                background: "none",
                border: "none",
                padding: "4px 6px",
                fontSize: 12,
                fontWeight: 600,
                color: "var(--ink-2)",
                cursor: "pointer",
                display: "inline-flex",
                alignItems: "center",
                gap: 5,
              }}
            >
              <RefreshCw size={12} />
              {busyBroker ? "..." : modeInput === "kraft" ? "Switch to ZK" : "Switch to KRaft"}
            </button>

            <button
              disabled={busyBroker}
              onClick={() => (status.running ? handleStop() : handleStartSwitch(modeInput))}
              style={{
                background: status.running ? "transparent" : "#F9B41F",
                color: status.running ? "var(--rose)" : "#090d16",
                border: status.running ? "1px solid rgba(225,29,72,0.25)" : "1px solid #F9B41F",
                borderRadius: 999,
                padding: "5px 13px",
                fontSize: 12,
                fontWeight: 700,
                cursor: "pointer",
                display: "inline-flex",
                alignItems: "center",
                gap: 5,
              }}
            >
              <Power size={12} />
              {status.running ? "Stop" : "Start"}
            </button>
          </div>
        </div>
      </header>

      {/* Main Content */}
      <main style={{ maxWidth: 1240, width: "100%", margin: "0 auto", padding: "36px 28px 64px", flex: 1 }}>
        {page === "overview" && <OverviewPage status={status} onNavigate={setPage} />}
        {page === "postoffice" && <PostOfficeFlow status={status} storage={storage} onRefresh={refreshAll} />}
        {page === "benchmark" && <BenchmarkPage status={status} onRefresh={refreshAll} />}
        {page === "internals" && <DiskLogsPage status={status} storage={storage} logs={logs} onRefresh={refreshAll} />}
      </main>
    </div>
  );
}
