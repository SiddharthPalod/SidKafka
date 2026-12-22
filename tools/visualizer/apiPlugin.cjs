"use strict";

const fs = require("node:fs");
const path = require("node:path");
const net = require("node:net");
const { spawn } = require("node:child_process");

const ROOT_DIR = path.resolve(__dirname, "..", "..");
const DATA_DIR = path.join(ROOT_DIR, "tmp_visualizer_data");

const { SidKafka } = require(path.join(ROOT_DIR, "wrappers", "node", "index.js"));

const CRC_TABLE = (() => {
  const t = new Uint32Array(256);
  for (let i = 0; i < 256; i++) {
    let c = i;
    for (let k = 0; k < 8; k++) c = (c & 1) ? (0xedb88320 ^ (c >>> 1)) : (c >>> 1);
    t[i] = c >>> 0;
  }
  return t;
})();

function crc32Hex(buf) {
  let c = 0xffffffff;
  for (let i = 0; i < buf.length; i++) {
    c = CRC_TABLE[(c ^ buf[i]) & 0xff] ^ (c >>> 8);
  }
  return "0x" + ((c ^ 0xffffffff) >>> 0).toString(16).padStart(8, "0");
}

function findKafkaBinary() {
  const candidates = [
    path.join(ROOT_DIR, "build", "Debug", "kafka.exe"),
    path.join(ROOT_DIR, "build", "Release", "kafka.exe"),
    path.join(ROOT_DIR, "build", "kafka.exe"),
    path.join(ROOT_DIR, "build", "kafka"),
  ];
  for (const c of candidates) {
    if (fs.existsSync(c)) return c;
  }
  throw new Error("Compiled kafka binary not found in build/. Run CMake build first.");
}

class BrokerManager {
  constructor() {
    this.proc = null;
    this.mode = "kraft";
    this.port = Number(process.env.SIDKAFKA_PORT || 9092);
    this.zkPort = 2181;
    this.logs = [];
  }

  appendLog(line) {
    const clean = String(line).replace(/\r?\n$/, "");
    if (!clean) return;
    this.logs.push(clean);
    if (this.logs.length > 200) this.logs = this.logs.slice(-200);
  }

  isRunning() {
    return this.proc !== null && this.proc.exitCode === null && !this.proc.killed;
  }

  async start({ mode = "kraft", port = 9092, resetData = false } = {}) {
    if (this.isRunning()) await this.stop();
    if (resetData && fs.existsSync(DATA_DIR)) {
      fs.rmSync(DATA_DIR, { recursive: true, force: true });
    }
    fs.mkdirSync(DATA_DIR, { recursive: true });

    const bin = findKafkaBinary();
    this.mode = mode === "zk" ? "zk" : "kraft";
    this.port = Number(port) || 9092;
    this.logs = [`[bridge] Launching ${path.basename(bin)} (mode=${this.mode}, port=${this.port})...`];

    const args = [
      "start",
      "--bind", "127.0.0.1",
      "--advertise-host", "127.0.0.1",
      "--port", String(this.port),
      "--zk-port", String(this.zkPort),
      "--mode", this.mode,
      "--topic", "orders",
      "--partitions", "3",
      "--data-dir", DATA_DIR,
    ];

    this.proc = spawn(bin, args, { cwd: ROOT_DIR, stdio: ["ignore", "pipe", "pipe"] });
    const onChunk = (buf) => {
      for (const line of buf.toString("utf8").split(/\r?\n/)) {
        if (line) this.appendLog(line);
      }
    };
    this.proc.stdout.on("data", onChunk);
    this.proc.stderr.on("data", onChunk);
    this.proc.on("exit", (code) => {
      this.appendLog(`[bridge] Broker exited (code=${code}).`);
      this.proc = null;
    });

    const deadline = Date.now() + 6000;
    while (Date.now() < deadline) {
      if (!this.isRunning()) throw new Error("Broker exited unexpectedly.");
      const ok = await new Promise((resolve) => {
        const s = net.createConnection({ host: "127.0.0.1", port: this.port });
        s.setTimeout(300);
        s.once("connect", () => { s.destroy(); resolve(true); });
        s.once("error", () => { s.destroy(); resolve(false); });
        s.once("timeout", () => { s.destroy(); resolve(false); });
      });
      if (ok) {
        await new Promise((r) => setTimeout(r, 250));
        return;
      }
      await new Promise((r) => setTimeout(r, 100));
    }
    throw new Error(`Timed out waiting for broker on port ${this.port}`);
  }

  async stop() {
    if (!this.proc) return;
    const p = this.proc;
    this.proc = null;
    if (p.exitCode === null) {
      p.kill("SIGTERM");
      await new Promise((resolve) => {
        const t = setTimeout(() => { try { p.kill("SIGKILL"); } catch {} resolve(); }, 1500);
        p.once("exit", () => { clearTimeout(t); resolve(); });
      });
    }
    this.appendLog("[bridge] Broker stopped.");
  }

  async withClient(fn) {
    const client = await SidKafka.connect(`sidkafka://127.0.0.1:${this.port}?timeout_ms=4000`);
    try {
      return await fn(client);
    } finally {
      client.close();
    }
  }
}

function inspectStorage() {
  if (!fs.existsSync(DATA_DIR)) return [];
  const entries = fs.readdirSync(DATA_DIR, { withFileTypes: true })
    .filter((d) => d.isDirectory())
    .sort((a, b) => a.name.localeCompare(b.name));

  const out = [];
  for (const dir of entries) {
    const pPath = path.join(DATA_DIR, dir.name);
    const logs = fs.readdirSync(pPath).filter((f) => f.endsWith(".log")).sort();
    const segments = [];
    for (const logName of logs) {
      const logPath = path.join(pPath, logName);
      const idxName = logName.replace(/\.log$/, ".index");
      const idxPath = path.join(pPath, idxName);
      const raw = fs.readFileSync(logPath);
      const records = [];
      let pos = 0;
      while (pos + 16 <= raw.length) {
        const off = Number(raw.readBigUInt64BE(pos));
        const len = raw.readUInt32BE(pos + 8);
        const crc = raw.readUInt32BE(pos + 12);
        pos += 16;
        if (pos + len > raw.length) break;
        const payload = raw.subarray(pos, pos + len);
        pos += len;
        records.push({
          offset: off,
          length: len,
          crc32: "0x" + crc.toString(16).padStart(8, "0"),
          preview: payload.toString("utf8").slice(0, 90),
        });
      }
      segments.push({
        log_file: logName,
        log_bytes: raw.length,
        index_file: fs.existsSync(idxPath) ? idxName : null,
        index_bytes: fs.existsSync(idxPath) ? fs.statSync(idxPath).size : 0,
        record_count: records.length,
        records: records.slice(-20),
      });
    }
    if (segments.length > 0) out.push({ partition: dir.name, segments });
  }
  return out;
}

function sendJson(res, code, data) {
  const body = Buffer.from(JSON.stringify(data), "utf8");
  res.writeHead(code, {
    "Content-Type": "application/json; charset=utf-8",
    "Content-Length": body.length,
  });
  res.end(body);
}

function readJson(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => {
      if (!chunks.length) return resolve({});
      try { resolve(JSON.parse(Buffer.concat(chunks).toString("utf8"))); } catch (e) { reject(e); }
    });
    req.on("error", reject);
  });
}

function createApiMiddleware({ autoStart = true } = {}) {
  const manager = new BrokerManager();

  if (autoStart) {
    const mode = process.env.SIDKAFKA_MODE || "kraft";
    const port = Number(process.env.SIDKAFKA_PORT || 9092);
    manager.start({ mode, port, resetData: false })
      .then(() => console.log(`SidKafka C broker auto-started (mode=${mode}, port=${port})`))
      .catch((err) => {
        manager.appendLog(`[bridge] Auto-start failed: ${err.message}`);
        console.error(`Warning: Could not auto-start C broker on port ${port}: ${err.message}`);
      });
  }

  const cleanup = async () => { await manager.stop(); };
  process.once("SIGINT", async () => { await cleanup(); process.exit(0); });
  process.once("SIGTERM", async () => { await cleanup(); process.exit(0); });

  const middleware = async (req, res, next) => {
    const urlPath = (req.url || "/").split("?")[0];
    if (!urlPath.startsWith("/api/")) return next();

    try {
      if (req.method === "GET" && urlPath === "/api/status") {
        const running = manager.isRunning();
        let metadata = null;
        let apiVersions = null;
        let error = null;
        if (running) {
          try {
            const info = await manager.withClient(async (c) => ({
              metadata: await c.metadata(),
              apiVersions: await c.apiVersions(),
            }));
            metadata = info.metadata;
            apiVersions = info.apiVersions;
          } catch (e) {
            error = e.message;
          }
        }
        return sendJson(res, 200, {
          running,
          pid: running ? manager.proc.pid : null,
          mode: manager.mode,
          port: manager.port,
          metadata,
          api_versions: apiVersions ? {
            min_version: apiVersions.minVersion,
            max_version: apiVersions.maxVersion,
            auth_required: apiVersions.authRequired,
          } : null,
          error,
        });
      }

      if (req.method === "GET" && urlPath === "/api/storage") {
        return sendJson(res, 200, { data_dir: DATA_DIR, partitions: inspectStorage() });
      }

      if (req.method === "GET" && urlPath === "/api/logs") {
        return sendJson(res, 200, { logs: manager.logs });
      }

      if (req.method === "GET" && urlPath === "/api/download/broker") {
        const binPath = findKafkaBinary();
        const binName = path.basename(binPath);
        const stat = fs.statSync(binPath);
        res.writeHead(200, {
          "Content-Type": "application/octet-stream",
          "Content-Disposition": `attachment; filename="${binName}"`,
          "Content-Length": stat.size,
        });
        return fs.createReadStream(binPath).pipe(res);
      }

      if (req.method === "POST") {
        const body = await readJson(req);

        if (urlPath === "/api/broker/start") {
          await manager.start({ mode: body.mode || "kraft", port: body.port || 9092, resetData: Boolean(body.reset_data) });
          return sendJson(res, 200, { ok: true, mode: manager.mode, port: manager.port });
        }

        if (urlPath === "/api/broker/stop") {
          await manager.stop();
          return sendJson(res, 200, { ok: true });
        }

        if (!manager.isRunning()) {
          return sendJson(res, 400, { error: "Broker is not running." });
        }

        if (urlPath === "/api/topic") {
          const topic = String(body.topic || "").trim();
          const partitions = Number(body.partitions || 3);
          if (!topic) return sendJson(res, 400, { error: "Topic name is required." });
          await manager.withClient((c) => c.createTopic(topic, partitions, 1));
          return sendJson(res, 200, { ok: true, topic, partitions });
        }

        if (urlPath === "/api/produce") {
          const topic = body.topic || "orders";
          const partition = Number(body.partition || 0);
          const value = String(body.value ?? "hello-sidkafka");
          const count = Math.max(1, Math.min(50, Number(body.count || 1)));
          const t0 = performance.now();
          const offset = await manager.withClient((c) => {
            if (count === 1) return c.produce(topic, value, partition);
            const vals = Array.from({ length: count }, (_, i) => `${value} #${i + 1}`);
            return c.produceBatch(topic, vals, partition);
          });
          const latencyUs = Number(((performance.now() - t0) * 1000).toFixed(1));
          const rawBuf = Buffer.from(value, "utf8");
          return sendJson(res, 200, {
            ok: true,
            topic,
            partition,
            base_offset: offset,
            count,
            value,
            crc32: crc32Hex(rawBuf),
            payload_bytes: rawBuf.length,
            sbo_stack: rawBuf.length <= 512,
            latency_us: latencyUs,
          });
        }

        if (urlPath === "/api/consume") {
          const topic = body.topic || "orders";
          const partition = Number(body.partition || 0);
          const group = body.group || "postoffice-readers";
          let offset = body.offset;
          const t0 = performance.now();
          const result = await manager.withClient(async (c) => {
            if (offset === undefined || offset === null) {
              offset = await c.fetchOffset(group, topic, partition);
            }
            const msgs = await c.fetch(topic, partition, Number(offset), 65536);
            const nextOffset = msgs.length ? msgs[msgs.length - 1].offset + 1 : Number(offset);
            if (msgs.length && group) {
              await c.commitOffset(group, topic, partition, nextOffset);
            }
            return { msgs, nextOffset };
          });
          const latencyUs = Number(((performance.now() - t0) * 1000).toFixed(1));
          return sendJson(res, 200, {
            ok: true,
            topic,
            partition,
            group,
            committed_offset: result.nextOffset,
            latency_us: latencyUs,
            messages: result.msgs.map((m) => ({
              offset: m.offset,
              value: m.value.toString("utf8"),
              bytes: m.value.length,
              crc32: crc32Hex(m.value),
            })),
          });
        }

        if (urlPath === "/api/benchmark") {
          const topic = body.topic || "orders";
          const partition = Number(body.partition || 0);
          const numMessages = Math.max(10, Math.min(5000, Number(body.num_messages || 500)));
          const payloadSize = Math.max(16, Math.min(4096, Number(body.payload_size || 128)));
          const batchSize = Math.max(1, Math.min(100, Number(body.batch_size || 1)));
          const payloadStr = ("SidKafkaBench-" + "X".repeat(payloadSize)).slice(0, payloadSize);

          const benchRes = await manager.withClient(async (c) => {
            const meta = await c.metadata();
            let startOff = 0;
            for (const p of meta.topics[topic] || []) {
              if (p.id === partition) { startOff = p.high_watermark || 0; break; }
            }

            const latenciesUs = [];
            const tProd0 = performance.now();
            let sent = 0;
            if (batchSize === 1) {
              for (let i = 0; i < numMessages; i++) {
                const t1 = performance.now();
                await c.produce(topic, payloadStr, partition);
                latenciesUs.push((performance.now() - t1) * 1000);
                sent++;
              }
            } else {
              const fullBatch = Array.from({ length: batchSize }, () => payloadStr);
              while (sent < numMessages) {
                const cur = Math.min(batchSize, numMessages - sent);
                const vals = cur === batchSize ? fullBatch : Array.from({ length: cur }, () => payloadStr);
                const t1 = performance.now();
                await c.produceBatch(topic, vals, partition);
                latenciesUs.push((performance.now() - t1) * 1000);
                sent += cur;
              }
            }
            const prodSec = Math.max(1e-6, (performance.now() - tProd0) / 1000);

            const tCons0 = performance.now();
            let consumed = 0;
            let curOff = startOff;
            while (consumed < sent) {
              const msgs = await c.fetch(topic, partition, curOff, 262144);
              if (!msgs.length) break;
              consumed += msgs.length;
              curOff = msgs[msgs.length - 1].offset + 1;
            }
            const consSec = Math.max(1e-6, (performance.now() - tCons0) / 1000);

            latenciesUs.sort((a, b) => a - b);
            const pct = (p) => latenciesUs.length ? Number(latenciesUs[Math.min(latenciesUs.length - 1, Math.floor((p / 100) * latenciesUs.length))].toFixed(1)) : 0;
            const totalMb = (sent * payloadSize) / (1024 * 1024);

            return {
              ok: true,
              topic,
              partition,
              num_messages: sent,
              consumed_messages: consumed,
              payload_bytes: payloadSize,
              batch_size: batchSize,
              sbo_stack: payloadSize <= 512,
              produce_sec: Number(prodSec.toFixed(4)),
              consume_sec: Number(consSec.toFixed(4)),
              produce_msgs_per_sec: Number((sent / prodSec).toFixed(1)),
              consume_msgs_per_sec: Number((consumed / consSec).toFixed(1)),
              throughput_mb_per_sec: Number((totalMb / prodSec).toFixed(2)),
              latency_us: {
                min: latenciesUs.length ? Number(latenciesUs[0].toFixed(1)) : 0,
                p50: pct(50),
                p95: pct(95),
                p99: pct(99),
                max: latenciesUs.length ? Number(latenciesUs[latenciesUs.length - 1].toFixed(1)) : 0,
              },
            };
          });
          return sendJson(res, 200, benchRes);
        }
      }

      return sendJson(res, 404, { error: "Unknown API endpoint" });
    } catch (e) {
      return sendJson(res, 500, { error: e.message || String(e) });
    }
  };

  middleware.cleanup = cleanup;
  return middleware;
}

module.exports = { createApiMiddleware };
