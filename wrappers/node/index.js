"use strict";

const net = require("node:net");

const SK_MSG_PRODUCE = 0x01;
const SK_MSG_FETCH = 0x02;
const SK_MSG_METADATA = 0x03;
const SK_MSG_CREATE_TOPIC = 0x04;
const SK_MSG_PRODUCE_BATCH = 0x07;
const SK_MSG_JOIN_GROUP = 0x08;
const SK_MSG_LEAVE_GROUP = 0x09;
const SK_MSG_COMMIT_OFFSET = 0x0a;
const SK_MSG_FETCH_OFFSET = 0x0b;
const SK_MSG_API_VERSIONS = 0x0c;
const SK_MSG_AUTH = 0x0d;
const SK_MSG_ERROR_RESPONSE = 0x7f;

class SidKafkaError extends Error {
  constructor(message) {
    super(message);
    this.name = "SidKafkaError";
  }
}

function parseUri(uri = "sidkafka://127.0.0.1:9092") {
  const normalized = uri.includes("://") ? uri : `sidkafka://${uri}`;
  const u = new URL(normalized);
  if (u.protocol !== "sidkafka:" && u.protocol !== "sidkafkas:") {
    throw new SidKafkaError(`Unsupported scheme: ${u.protocol}`);
  }
  const host = u.hostname || "127.0.0.1";
  const port = u.port ? Number(u.port) : 9092;
  const token = decodeURIComponent(u.password || u.username || "");
  const namespace = u.pathname.replace(/^\/+/, "").replace(/\/+$/, "");
  const timeoutMs = Number(u.searchParams.get("timeout_ms") || u.searchParams.get("timeout") || 5000);
  return { host, port, token, namespace, timeoutMs };
}

function packStr(s) {
  const b = Buffer.from(s, "utf8");
  const hdr = Buffer.allocUnsafe(2);
  hdr.writeUInt16BE(b.length, 0);
  return Buffer.concat([hdr, b]);
}

class Reader {
  constructor(buf) {
    this.buf = buf;
    this.pos = 0;
  }
  u8() { return this.buf[this.pos++]; }
  u16() { const v = this.buf.readUInt16BE(this.pos); this.pos += 2; return v; }
  i32() { const v = this.buf.readInt32BE(this.pos); this.pos += 4; return v; }
  u32() { const v = this.buf.readUInt32BE(this.pos); this.pos += 4; return v; }
  i64() { const v = Number(this.buf.readBigInt64BE(this.pos)); this.pos += 8; return v; }
  str() {
    const n = this.u16();
    const s = this.buf.subarray(this.pos, this.pos + n).toString("utf8");
    this.pos += n;
    return s;
  }
  bytesU32() {
    const n = this.u32();
    const b = this.buf.subarray(this.pos, this.pos + n);
    this.pos += n;
    return b;
  }
}

class SidKafka {
  constructor({ host = "127.0.0.1", port = 9092, token = "", namespace = "", timeoutMs = 5000 } = {}) {
    this.host = host;
    this.port = port;
    this.token = token;
    this.namespace = namespace;
    this.timeoutMs = timeoutMs;
    this._sock = null;
    this._buf = Buffer.alloc(0);
    this._pending = [];
  }

  static async connect(uri = "sidkafka://127.0.0.1:9092") {
    const client = new SidKafka(parseUri(uri));
    await client._connect();
    return client;
  }

  _topic(topic) {
    if (!topic) throw new SidKafkaError("topic must not be empty");
    if (this.namespace && !topic.startsWith(`${this.namespace}.`)) {
      return `${this.namespace}.${topic}`;
    }
    return topic;
  }

  _connect() {
    return new Promise((resolve, reject) => {
      const sock = net.createConnection({ host: this.host, port: this.port });
      sock.setNoDelay(true);
      sock.setTimeout(this.timeoutMs);
      const onErr = (err) => reject(err);
      sock.once("error", onErr);
      sock.once("connect", async () => {
        sock.removeListener("error", onErr);
        this._sock = sock;
        sock.on("data", (chunk) => this._onData(chunk));
        sock.on("close", () => this._rejectAll(new SidKafkaError("Connection closed")));
        sock.on("error", (err) => this._rejectAll(err));
        try {
          if (this.token) {
            const r = await this._request(Buffer.concat([Buffer.from([SK_MSG_AUTH]), packStr(this.token)]));
            r.u8();
            const err = r.i32();
            const msg = r.str();
            if (err !== 0) throw new SidKafkaError(msg || "authentication failed");
          }
          resolve();
        } catch (e) {
          this.close();
          reject(e);
        }
      });
    });
  }

  _rejectAll(err) {
    while (this._pending.length > 0) {
      this._pending.shift().reject(err);
    }
    this._sock = null;
  }

  _onData(chunk) {
    this._buf = Buffer.concat([this._buf, chunk]);
    while (this._buf.length >= 4) {
      const len = this._buf.readUInt32BE(0);
      if (this._buf.length < 4 + len) break;
      const frame = this._buf.subarray(4, 4 + len);
      this._buf = this._buf.subarray(4 + len);
      const waiter = this._pending.shift();
      if (!waiter) continue;
      const r = new Reader(frame);
      const op = r.u8();
      if (op === SK_MSG_ERROR_RESPONSE) {
        r.i32();
        waiter.reject(new SidKafkaError(r.str() || "broker error"));
      } else {
        r.pos = 0;
        waiter.resolve(r);
      }
    }
  }

  async _request(payload) {
    if (!this._sock) await this._connect();
    const hdr = Buffer.allocUnsafe(4);
    hdr.writeUInt32BE(payload.length, 0);
    return new Promise((resolve, reject) => {
      this._pending.push({ resolve, reject });
      this._sock.write(Buffer.concat([hdr, payload]));
    });
  }

  async apiVersions() {
    const r = await this._request(Buffer.from([SK_MSG_API_VERSIONS]));
    r.u8();
    return { minVersion: r.u16(), maxVersion: r.u16(), authRequired: Boolean(r.u8()) };
  }

  async createTopic(topic, partitions = 1, replicationFactor = 1) {
    const tail = Buffer.allocUnsafe(6);
    tail.writeInt32BE(partitions, 0);
    tail.writeInt16BE(replicationFactor, 4);
    const r = await this._request(Buffer.concat([Buffer.from([SK_MSG_CREATE_TOPIC]), packStr(this._topic(topic)), tail]));
    r.u8();
    const err = r.i32();
    const msg = r.str();
    if (err !== 0) throw new SidKafkaError(msg || "createTopic failed");
    return true;
  }

  async metadata() {
    const r = await this._request(Buffer.from([SK_MSG_METADATA]));
    r.u8();
    const err = r.i32();
    const msg = r.str();
    if (err !== 0) throw new SidKafkaError(msg || "metadata failed");
    const brokers = [];
    const bCount = r.u32();
    for (let i = 0; i < bCount; i++) {
      brokers.push({ id: r.i32(), host: r.str(), port: r.u16() });
    }
    const topics = {};
    const tCount = r.u32();
    for (let i = 0; i < tCount; i++) {
      const tname = r.str();
      const pCount = r.u32();
      const parts = [];
      for (let j = 0; j < pCount; j++) {
        const id = r.i32();
        const leaderId = r.i32();
        const highWatermark = r.i64();
        const rCount = r.u32();
        const replicas = [];
        for (let k = 0; k < rCount; k++) replicas.push(r.i32());
        parts.push({ id, leader_id: leaderId, high_watermark: highWatermark, replicas });
      }
      topics[tname] = parts;
    }
    return { brokers, topics };
  }

  async produce(topic, value, partition = 0) {
    const data = Buffer.isBuffer(value) ? value : Buffer.from(String(value), "utf8");
    const hdr = Buffer.allocUnsafe(8);
    hdr.writeInt32BE(partition, 0);
    hdr.writeUInt32BE(data.length, 4);
    const r = await this._request(Buffer.concat([Buffer.from([SK_MSG_PRODUCE]), packStr(this._topic(topic)), hdr, data]));
    r.u8();
    const offset = r.i64();
    const err = r.i32();
    const msg = r.str();
    if (err !== 0) throw new SidKafkaError(msg || "produce failed");
    return offset;
  }

  async produceBatch(topic, values, partition = 0) {
    if (!Array.isArray(values) || values.length === 0) {
      throw new SidKafkaError("values must be a non-empty array");
    }
    const hdr = Buffer.allocUnsafe(8);
    hdr.writeInt32BE(partition, 0);
    hdr.writeUInt32BE(values.length, 4);
    const chunks = [Buffer.from([SK_MSG_PRODUCE_BATCH]), packStr(this._topic(topic)), hdr];
    for (const v of values) {
      const b = Buffer.isBuffer(v) ? v : Buffer.from(String(v), "utf8");
      const lenBuf = Buffer.allocUnsafe(4);
      lenBuf.writeUInt32BE(b.length, 0);
      chunks.push(lenBuf, b);
    }
    const r = await this._request(Buffer.concat(chunks));
    r.u8();
    const offset = r.i64();
    const err = r.i32();
    const msg = r.str();
    if (err !== 0) throw new SidKafkaError(msg || "produceBatch failed");
    return offset;
  }

  async joinGroup(group, memberId, topic) {
    if (!group || !memberId) throw new SidKafkaError("group and memberId must not be empty");
    const r = await this._request(
      Buffer.concat([Buffer.from([SK_MSG_JOIN_GROUP]), packStr(group), packStr(memberId), packStr(this._topic(topic))])
    );
    r.u8();
    const err = r.i32();
    const msg = r.str();
    if (err !== 0) throw new SidKafkaError(msg || "joinGroup failed");
    const count = r.u32();
    const parts = [];
    for (let i = 0; i < count; i++) parts.push(r.i32());
    return parts;
  }

  async leaveGroup(group, memberId) {
    if (!group || !memberId) throw new SidKafkaError("group and memberId must not be empty");
    const r = await this._request(
      Buffer.concat([Buffer.from([SK_MSG_LEAVE_GROUP]), packStr(group), packStr(memberId)])
    );
    r.u8();
    const err = r.i32();
    const msg = r.str();
    if (err !== 0) throw new SidKafkaError(msg || "leaveGroup failed");
    return true;
  }

  async commitOffset(group, topic, partition, offset) {
    const tail = Buffer.allocUnsafe(12);
    tail.writeInt32BE(partition, 0);
    tail.writeBigInt64BE(BigInt(offset), 4);
    const r = await this._request(
      Buffer.concat([Buffer.from([SK_MSG_COMMIT_OFFSET]), packStr(group), packStr(this._topic(topic)), tail])
    );
    r.u8();
    const err = r.i32();
    const msg = r.str();
    if (err !== 0) throw new SidKafkaError(msg || "commitOffset failed");
    return true;
  }

  async fetchOffset(group, topic, partition = 0) {
    const tail = Buffer.allocUnsafe(4);
    tail.writeInt32BE(partition, 0);
    const r = await this._request(
      Buffer.concat([Buffer.from([SK_MSG_FETCH_OFFSET]), packStr(group), packStr(this._topic(topic)), tail])
    );
    r.u8();
    const off = r.i64();
    const err = r.i32();
    r.str();
    return err === 0 && off >= 0 ? off : 0;
  }

  async fetch(topic, partition = 0, offset = 0, maxBytes = 65536) {
    const t = this._topic(topic);
    const tail = Buffer.allocUnsafe(16);
    tail.writeInt32BE(partition, 0);
    tail.writeBigInt64BE(BigInt(offset), 4);
    tail.writeInt32BE(maxBytes, 12);
    const r = await this._request(Buffer.concat([Buffer.from([SK_MSG_FETCH]), packStr(t), tail]));
    r.u8();
    const err = r.i32();
    const msg = r.str();
    if (err !== 0) throw new SidKafkaError(msg || "fetch failed");
    const count = r.u32();
    const out = [];
    for (let i = 0; i < count; i++) {
      out.push({ topic: t, partition, offset: r.i64(), value: r.bytesU32() });
    }
    return out;
  }

  async *consume(topic, { partition = 0, offset = 0, pollIntervalMs = 200 } = {}) {
    let cur = offset;
    while (true) {
      const msgs = await this.fetch(topic, partition, cur);
      for (const m of msgs) {
        yield m;
        cur = m.offset + 1;
      }
      if (msgs.length === 0) {
        await new Promise((r) => setTimeout(r, pollIntervalMs));
      }
    }
  }

  close() {
    if (this._sock) {
      this._sock.destroy();
      this._sock = null;
    }
  }
}

module.exports = { SidKafka, SidKafkaError };
