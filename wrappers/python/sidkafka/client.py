import socket
import struct
import time
from dataclasses import dataclass
from urllib.parse import parse_qs, unquote, urlparse

SK_MSG_PRODUCE = 0x01
SK_MSG_FETCH = 0x02
SK_MSG_METADATA = 0x03
SK_MSG_CREATE_TOPIC = 0x04
SK_MSG_PRODUCE_BATCH = 0x07
SK_MSG_JOIN_GROUP = 0x08
SK_MSG_LEAVE_GROUP = 0x09
SK_MSG_COMMIT_OFFSET = 0x0A
SK_MSG_FETCH_OFFSET = 0x0B
SK_MSG_API_VERSIONS = 0x0C
SK_MSG_AUTH = 0x0D

SK_MSG_PRODUCE_RESPONSE = 0x11
SK_MSG_FETCH_RESPONSE = 0x12
SK_MSG_METADATA_RESPONSE = 0x13
SK_MSG_CREATE_TOPIC_RESPONSE = 0x14
SK_MSG_JOIN_GROUP_RESP = 0x18
SK_MSG_LEAVE_GROUP_RESP = 0x19
SK_MSG_COMMIT_OFFSET_RESP = 0x1A
SK_MSG_FETCH_OFFSET_RESP = 0x1B
SK_MSG_API_VERSIONS_RESP = 0x1C
SK_MSG_AUTH_RESP = 0x1D
SK_MSG_ERROR_RESPONSE = 0x7F


class SidKafkaError(Exception):
    pass


@dataclass
class Message:
    topic: str
    partition: int
    offset: int
    value: bytes


class _Reader:
    def __init__(self, data: bytes):
        self.data = data
        self.pos = 0

    def u8(self) -> int:
        val = self.data[self.pos]
        self.pos += 1
        return val

    def u16(self) -> int:
        (val,) = struct.unpack_from(">H", self.data, self.pos)
        self.pos += 2
        return val

    def i32(self) -> int:
        (val,) = struct.unpack_from(">i", self.data, self.pos)
        self.pos += 4
        return val

    def u32(self) -> int:
        (val,) = struct.unpack_from(">I", self.data, self.pos)
        self.pos += 4
        return val

    def i64(self) -> int:
        (val,) = struct.unpack_from(">q", self.data, self.pos)
        self.pos += 8
        return val

    def string(self) -> str:
        n = self.u16()
        s = self.data[self.pos : self.pos + n].decode("utf-8", errors="replace")
        self.pos += n
        return s

    def bytes_u32(self) -> bytes:
        n = self.u32()
        b = self.data[self.pos : self.pos + n]
        self.pos += n
        return b


def _pack_str(s: str) -> bytes:
    b = s.encode("utf-8")
    return struct.pack(">H", len(b)) + b


def parse_sidkafka_uri(uri: str):
    if "://" not in uri:
        uri = "sidkafka://" + uri
    parsed = urlparse(uri)
    if parsed.scheme not in ("sidkafka", "sidkafkas"):
        raise ValueError(f"Unsupported scheme: {parsed.scheme}")
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 9092
    token = unquote(parsed.password or parsed.username or "")
    ns = parsed.path.lstrip("/")
    qs = parse_qs(parsed.query)
    timeout_ms = int(qs.get("timeout_ms", qs.get("timeout", ["5000"]))[0])
    return host, port, token, ns, timeout_ms / 1000.0


class SidKafka:
    def __init__(self, host="127.0.0.1", port=9092, token="", namespace="", timeout=5.0, max_retries=3):
        self.host = host
        self.port = port
        self.token = token
        self.namespace = namespace.strip("/")
        self.timeout = timeout
        self.max_retries = max_retries
        self._sock = None
        self._connect()

    @classmethod
    def connect(cls, uri: str = "sidkafka://127.0.0.1:9092") -> "SidKafka":
        host, port, token, ns, timeout = parse_sidkafka_uri(uri)
        return cls(host=host, port=port, token=token, namespace=ns, timeout=timeout)

    def _topic(self, topic: str) -> str:
        if not topic:
            raise ValueError("topic must not be empty")
        if self.namespace and not topic.startswith(self.namespace + "."):
            return f"{self.namespace}.{topic}"
        return topic

    def _connect(self):
        self.close()
        sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._sock = sock
        if self.token:
            resp = self._send_once(bytes([SK_MSG_AUTH]) + _pack_str(self.token))
            r = _Reader(resp)
            op = r.u8()
            if op == SK_MSG_ERROR_RESPONSE:
                _ = r.i32()
                raise SidKafkaError(r.string())
            err = r.i32()
            msg = r.string()
            if err != 0:
                self.close()
                raise SidKafkaError(msg or "authentication failed")

    def _recv_exact(self, n: int) -> bytes:
        buf = bytearray()
        while len(buf) < n:
            chunk = self._sock.recv(n - len(buf))
            if not chunk:
                raise ConnectionError("SidKafka connection closed")
            buf.extend(chunk)
        return bytes(buf)

    def _send_once(self, payload: bytes) -> bytes:
        if self._sock is None:
            raise ConnectionError("Not connected")
        self._sock.sendall(struct.pack(">I", len(payload)) + payload)
        (rlen,) = struct.unpack(">I", self._recv_exact(4))
        return self._recv_exact(rlen)

    def _request(self, payload: bytes) -> _Reader:
        delay = 0.05
        last_err = None
        for attempt in range(self.max_retries):
            try:
                if self._sock is None:
                    self._connect()
                raw = self._send_once(payload)
                r = _Reader(raw)
                op = r.u8()
                if op == SK_MSG_ERROR_RESPONSE:
                    _ = r.i32()
                    raise SidKafkaError(r.string() or "broker error")
                r.pos = 0
                return r
            except (OSError, ConnectionError) as e:
                last_err = e
                self.close()
                if attempt + 1 < self.max_retries:
                    time.sleep(delay)
                    delay = min(delay * 2, 1.0)
        raise SidKafkaError(f"Connection failed after {self.max_retries} attempts: {last_err}")

    def api_versions(self) -> dict:
        r = self._request(bytes([SK_MSG_API_VERSIONS]))
        _ = r.u8()
        return {"min_version": r.u16(), "max_version": r.u16(), "auth_required": bool(r.u8())}

    def create_topic(self, topic: str, partitions: int = 1, replication_factor: int = 1) -> bool:
        t = self._topic(topic)
        payload = bytes([SK_MSG_CREATE_TOPIC]) + _pack_str(t) + struct.pack(">ih", partitions, replication_factor)
        r = self._request(payload)
        _ = r.u8()
        err = r.i32()
        msg = r.string()
        if err != 0:
            raise SidKafkaError(msg or f"create_topic failed ({err})")
        return True

    def metadata(self) -> dict:
        r = self._request(bytes([SK_MSG_METADATA]))
        _ = r.u8()
        err = r.i32()
        msg = r.string()
        if err != 0:
            raise SidKafkaError(msg or "metadata failed")
        brokers = []
        for _ in range(r.u32()):
            brokers.append({"id": r.i32(), "host": r.string(), "port": r.u16()})
        topics = {}
        for _ in range(r.u32()):
            tname = r.string()
            parts = []
            for _ in range(r.u32()):
                pid = r.i32()
                leader = r.i32()
                hwm = r.i64()
                reps = [r.i32() for _ in range(r.u32())]
                parts.append({"id": pid, "leader_id": leader, "high_watermark": hwm, "replicas": reps})
            topics[tname] = parts
        return {"brokers": brokers, "topics": topics}

    def produce(self, topic: str, value, partition: int = 0) -> int:
        data = value if isinstance(value, (bytes, bytearray)) else str(value).encode("utf-8")
        t = self._topic(topic)
        payload = bytes([SK_MSG_PRODUCE]) + _pack_str(t) + struct.pack(">iI", partition, len(data)) + data
        r = self._request(payload)
        _ = r.u8()
        offset = r.i64()
        err = r.i32()
        msg = r.string()
        if err != 0:
            raise SidKafkaError(msg or f"produce failed ({err})")
        return offset

    def produce_batch(self, topic: str, values, partition: int = 0) -> int:
        if not values:
            raise ValueError("values must not be empty")
        t = self._topic(topic)
        parts = [bytes([SK_MSG_PRODUCE_BATCH]), _pack_str(t), struct.pack(">iI", partition, len(values))]
        for v in values:
            b = v if isinstance(v, (bytes, bytearray)) else str(v).encode("utf-8")
            parts.append(struct.pack(">I", len(b)) + b)
        r = self._request(b"".join(parts))
        _ = r.u8()
        offset = r.i64()
        err = r.i32()
        msg = r.string()
        if err != 0:
            raise SidKafkaError(msg or f"produce_batch failed ({err})")
        return offset

    def fetch(self, topic: str, partition: int = 0, offset: int = 0, max_bytes: int = 65536) -> list:
        if partition < 0 or offset < 0 or max_bytes <= 0:
            raise ValueError("partition/offset must be >= 0 and max_bytes > 0")
        t = self._topic(topic)
        payload = bytes([SK_MSG_FETCH]) + _pack_str(t) + struct.pack(">iqi", partition, offset, max_bytes)
        r = self._request(payload)
        _ = r.u8()
        err = r.i32()
        msg = r.string()
        if err != 0:
            raise SidKafkaError(msg or f"fetch failed ({err})")
        count = r.u32()
        out = []
        for _ in range(count):
            off = r.i64()
            val = r.bytes_u32()
            out.append(Message(topic=t, partition=partition, offset=off, value=val))
        return out

    def join_group(self, group: str, member_id: str, topic: str) -> list:
        if not group or not member_id:
            raise ValueError("group and member_id must not be empty")
        t = self._topic(topic)
        payload = bytes([SK_MSG_JOIN_GROUP]) + _pack_str(group) + _pack_str(member_id) + _pack_str(t)
        r = self._request(payload)
        _ = r.u8()
        err = r.i32()
        msg = r.string()
        if err != 0:
            raise SidKafkaError(msg or f"join_group failed ({err})")
        return [r.i32() for _ in range(r.u32())]

    def leave_group(self, group: str, member_id: str) -> bool:
        if not group or not member_id:
            raise ValueError("group and member_id must not be empty")
        payload = bytes([SK_MSG_LEAVE_GROUP]) + _pack_str(group) + _pack_str(member_id)
        r = self._request(payload)
        _ = r.u8()
        err = r.i32()
        msg = r.string()
        if err != 0:
            raise SidKafkaError(msg or f"leave_group failed ({err})")
        return True

    def commit_offset(self, group: str, topic: str, partition: int, offset: int) -> bool:
        t = self._topic(topic)
        payload = bytes([SK_MSG_COMMIT_OFFSET]) + _pack_str(group) + _pack_str(t) + struct.pack(">iq", partition, offset)
        r = self._request(payload)
        _ = r.u8()
        err = r.i32()
        msg = r.string()
        if err != 0:
            raise SidKafkaError(msg or f"commit_offset failed ({err})")
        return True

    def fetch_offset(self, group: str, topic: str, partition: int = 0) -> int:
        t = self._topic(topic)
        payload = bytes([SK_MSG_FETCH_OFFSET]) + _pack_str(group) + _pack_str(t) + struct.pack(">i", partition)
        r = self._request(payload)
        _ = r.u8()
        off = r.i64()
        err = r.i32()
        _ = r.string()
        return off if err == 0 and off >= 0 else 0

    def consume(self, topic: str, group: str = None, partition: int = 0, from_beginning: bool = True, poll_interval: float = 0.2):
        offset = 0 if from_beginning else (self.fetch_offset(group, topic, partition) if group else 0)
        while True:
            msgs = self.fetch(topic, partition=partition, offset=offset)
            for m in msgs:
                yield m
                offset = m.offset + 1
                if group:
                    self.commit_offset(group, topic, partition, offset)
            if not msgs:
                time.sleep(poll_interval)

    def close(self):
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None

    def __enter__(self) -> "SidKafka":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
