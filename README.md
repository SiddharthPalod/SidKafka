# SidKafka

A from-scratch, low-bloat **C** implementation of **Apache Kafka** and **Apache ZooKeeper** featuring both classical ZooKeeper-coordinated mode and modern **KRaft (Kafka Raft)** + **Tiered Storage** architectures.

[![SidKafka Demo](https://img.youtube.com/vi/kqVdsc0a1_o/maxresdefault.jpg)](https://youtu.be/kqVdsc0a1_o)
[Watch the full demo on YouTube](https://youtu.be/kqVdsc0a1_o)


## Why SidKafka?

- **Faster Than Modern Kafka OMB**: Beats Modern Kafka (OpenMessaging Benchmark, `acks=1`) on 1-broker produce (**253,518 msg/s**, `1.69x`), 3-broker `rf=2` produce (**237,239 msg/s**, `1.19x`), and KRaft controller failover (**155.5 ms**, `1.29x`), and outperforms classic Kafka pulls by **13.16x** (**289,494 msg/s**).
- **Zero JVM Tax & `< 300 KB` Binary**: No 500 MB+ JVM runtime, no heap tuning, and no stop-the-world GC pauses (`32 us` median latency, `64 us` p95).
- **Batteries Included**: Built-in `TieredStorage` cold-segment offload, dual KRaft + custom embedded TCP ZooKeeper consensus, and 5 zero-dependency single-file client wrappers.
- **Data Integrity**: Every 16-byte record header carries an IEEE 802.3 CRC32 checksum with torn-tail recovery on startup.

## 3-Step Developer Quickstart

1. **Download & Start the Broker**  
   Grab the latest prebuilt binary from [GitHub Releases](https://github.com/SiddharthPalod/SidKafka/releases/latest) (or build from source below), then run:
   ```sh
   ./kafka start --mode kraft --port 9092
   ```
2. **Copy a 1-File Wrapper**  
   Pick your language from `wrappers/` (`python`, `node`, `go`, `java`, or `c`) — zero external dependencies required.
3. **Connect & Stream**  
   ```python
   from sidkafka import SidKafka

   with SidKafka.connect("sidkafka://127.0.0.1:9092") as client:
       client.create_topic("orders", partitions=3)
       offset = client.produce("orders", "hello-sidkafka", partition=0)
       msgs = client.fetch("orders", partition=0, offset=offset)
   ```

---

## Architecture & Design Choices

### 1. Dual Metadata Mode: Classical ZooKeeper vs. Modern KRaft
- **Classical ZooKeeper Mode (`BROKER_MODE_ZOOKEEPER`)**:
  - Uses an embedded from-scratch TCP ZooKeeper server ([Zookeeper.c](broker/zookeeper/server/Zookeeper.c)) and async watch client ([Zookeeper_Client.c](broker/zookeeper/client/Zookeeper_Client.c)).
  - Brokers register ephemerally under `/brokers/ids/<id>`, elect a controller via `/controller`, watch `/brokers/ids` for broker failures, and rebalance partition leaders automatically.
- **Modern KRaft Mode (`BROKER_MODE_KRAFT`)**:
  - Removes the external ZooKeeper dependency using an internal Raft consensus log ([KRaft.c](broker/kraft/KRaft.c)).
  - Supports `KRAFT_FOLLOWER`, `KRAFT_CANDIDATE`, and `KRAFT_LEADER` roles, randomized election timeouts, heartbeats, and majority-quorum metadata commits (`TOPIC_CREATE`, `PART_STATE`) multiplexed over the broker's TCP port.

### 2. Segmented Append-Only Log & Tiered Storage
- **Segmented Log + Sparse Index ([Partition.c](broker/partition/Partition.c))**:
  - Each partition writes sequentially to 20-digit zero-padded `.log` segments (with 16-byte record headers containing offset, payload length, and IEEE 802.3 CRC32) paired with `.index` sparse index files (16-byte `offset + position` entries).
  - Lookups use $O(\log S)$ segment binary search + $O(\log I)$ sparse index binary search, protected by `sk_rwlock_t` for concurrent readers and exclusive writers.
  - Startup recovery validates record CRCs and safely ignores torn tails.
- **Disaggregated / Tiered Object Storage ([TieredStorage.c](broker/partition/TieredStorage.c))**:
  - When `local_retention_segments` is configured, retired cold segments are offloaded to `TieredStorage` and deleted from local hot disk while `partition_read` transparently replays across both tiered and hot segments.

### 3. Binary Wire Protocol & C Optimizations
- **Small Buffer Optimization (SBO) ([Protocol.c](broker/protocol/Protocol.c))**:
  - `ProtocolBuffer` embeds a 512-byte inline stack buffer (`SK_PROTO_INLINE_CAP`), avoiding `malloc`/`free` on typical RPCs and only promoting to heap when payloads exceed 512 bytes.
  - All TCP frames use big-endian 4-byte length-prefixed framing (`proto_send_frame` / `proto_recv_frame`).
- **Keep-Alive Connection Pooling, Consumer Groups & Streams API ([SimpleKafkaClient.c](client/SimpleKafkaClient.c), [Consumer.c](client/Consumer.c), [Streams.c](client/Streams.c))**:
  - `SimpleKafkaClient` caches persistent `TCP_NODELAY` sockets per broker and supports `kafka_client_send_batch` (`SK_MSG_PRODUCE_BATCH`) to amortize RPC round-trips.
  - **Consumer Groups**: Broker-side Group Coordinator (`JOIN_GROUP`, `LEAVE_GROUP`, `COMMIT_OFFSET`, `FETCH_OFFSET`) with balanced round-robin partition assignment and durable `__consumer_offsets.dat` persistence.
  - **C Streams API**: Lightweight functional pipeline (`sk_stream_create`, `sk_stream_filter`, `sk_stream_map`, `sk_stream_for_each`, `sk_stream_to`) backed by Consumer Groups.
- **Live Broker Observability ([metrics.c](common/metrics.c))**:
  - Tracks total/per-RPC counts, bytes/messages produced & fetched, RPS, and power-of-2 microsecond latency histogram percentiles (`p50`, `p95`, `p99`, `min`, `max`).

### 4. Modern ZooKeeper (3.5–3.6+) & Performance Optimizations
- **Dynamic Reconfiguration (3.5+)**: Zero-downtime `/zookeeper/config` updates via `zk_reconfig` / `zk_get_config` without restarting the server.
- **Container & TTL ZNodes (3.5–3.6+)**: `ZK_MODE_CONTAINER` auto-deletes when its last child is removed; `ZK_MODE_TTL` auto-expires idle znodes via a dedicated reaper thread.
- **Persistent & Recursive Watches (3.6+)**: `zk_add_watch` with `ZK_WATCH_PERSISTENT` / `ZK_WATCH_PERSISTENT_RECURSIVE` stays armed across mutations and subtree descendants.
- **Local Sessions**: Lightweight `zk_client_create_local` + `zk_ping` heartbeats.
- **C Engine Optimizations**:
  - 64-slot pipelined `PendingReq` table in `ZkClient`
  - 8-thread worker pool + `sk_rwlock_t` shared-read fast path in `ZkServer`
  - $O(1)$ open-addressed FNV-1a path hash index (`PathMapBucket`)
  - 64-byte SBO inline `ZNode` payload + 256-node slab allocator

---

## Classical vs. Modern Kafka Summary

- **Metadata Management**: Classical Kafka relies on external Apache ZooKeeper; modern Kafka uses internal KRaft (Kafka Raft) consensus.
- **Infrastructure & Deployment**: Classical setups target dedicated VMs/bare-metal; modern cloud-native deployments target Kubernetes, managed/serverless platforms, and disaggregated storage.
- **Storage & Scaling**: Classical setups tightly couple compute and local disk; modern setups offload cold segments to tiered/object storage for elastic scaling and lower cost.
- **Ecosystem & Role**: Both rely on partitioned, append-only logs, pull-based consumers, and replayable event streams, with modern pipelines emphasizing cloud elasticity and real-time data/AI workloads.

---

## Repository Layout

```text
SidKafka/
├── README.md
├── CMakeLists.txt
├── include/          # Public C headers (platform, protocol, partition, kraft, zookeeper, client, metrics)
├── common/           # Cross-platform FS/CRC (platform.c), net (platform_net.c), sync (platform_sync.c), metrics.c
├── broker/
│   ├── core/       # Broker lifecycle, metadata sync, group coordinator, data RPCs
│   ├── protocol/   # Binary wire protocol codec & SBO buffer
│   ├── partition/  # Segmented append-only log, sparse index, tiered storage
│   ├── kraft/      # KRaft consensus log & leader election
│   └── zookeeper/  # Embedded ZK server (server/) & async watch client (client/)
├── client/           # SimpleKafkaClient, Producer, Consumer, Streams
├── wrappers/         # Zero-dependency drop-in wrappers (python, node, c, java, go)
├── tools/visualizer/ # Live web visualizer connected to the C broker & disk segments
├── src/main.c        # Server (start/--server), healthcheck, version, and demo (--demo) entry point
├── src/live_client.c # Standalone async gibberish producer + consumer client
└── test/             # Unit, integration, and benchmark suites (test_*.c, bench_kafka.c, test.md)
```

---

## Prerequisites & Setup

- **CMake** `>= 3.13`
- **C Compiler**:
  - **Windows**: Visual Studio 2022 (MSVC) — links against `ws2_32`
  - **Linux / macOS**: GCC or Clang + `pthreads`

### Build (Windows — MSVC)

```powershell
cmake -B build -S . -G "Visual Studio 17 2022" -A x64
cmake --build build --config Release
```

### Build (Linux / macOS)

```sh
cmake -B build -S . -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
```

---

## How to Run

### 0. Zero-Config Server & Drop-In Wrappers (Connect Like MySQL)

Start a single-node **KRaft** broker with zero ZooKeeper configuration:

```powershell
# Start server (binds 0.0.0.0:9092 in KRaft mode, data in ~/.sidkafka/data)
.\build\Release\kafka.exe start

# Optional flags (or SIDKAFKA_BIND, SIDKAFKA_ADVERTISE_HOST, SIDKAFKA_PORT, SIDKAFKA_MODE, SIDKAFKA_TOKEN, SIDKAFKA_DATA_DIR)
.\build\Release\kafka.exe start --bind 0.0.0.0 --port 9092 --mode kraft --token mysecret --data-dir ./my_kafka

# Healthcheck & version
.\build\Release\kafka.exe healthcheck --addr 127.0.0.1:9092
.\build\Release\kafka.exe version
```

CMake also builds the shared library `sidkafka.dll` / `libsidkafka.so` exporting `include/client.h`.

**Single-File Drop-In Wrappers** (zero external dependencies; copy directly into any project):
- **Python** (`wrappers/python/sidkafka/client.py`, plus `sidkafka-cli` in `cli.py`): `SidKafka.connect("sidkafka://[token@]host:9092/namespace")`
- **Node.js / TypeScript** (`wrappers/node/index.js`, `index.d.ts`): `await SidKafka.connect("sidkafka://[token@]host:9092/namespace")`
- **C / C++** (`wrappers/c/sidkafka_wrapper.h`): `#define SIDKAFKA_IMPLEMENTATION` + `#include "sidkafka_wrapper.h"` (`skw_connect`, `skw_create_topic`, `skw_produce`, `skw_fetch_one`)
- **Java** (`wrappers/java/SidKafkaClient.java`): `SidKafkaClient.connect("sidkafka://[token@]host:9092/namespace")`
- **Go** (`wrappers/go/sidkafka.go`): `sidkafka.Connect("sidkafka://[token@]host:9092/namespace")`

### 1. Run a Live Persistent Server + Async Gibberish Client (2 Terminals)
Start the long-running SidKafka server (stays online until `Ctrl+C`, prints live metrics every 3s):

```powershell
# Terminal 1 (Windows) - optional retention flags: --retention-ms <ms> --retention-bytes <bytes>
.\build\Release\kafka.exe --server --port 9092 --zk-port 2181

# Terminal 1 (Linux / macOS)
./build/kafka --server --port 9092 --zk-port 2181
```

In a second terminal, connect the standalone async client (`--count 0` streams random gibberish continuously until `Ctrl+C`):

```powershell
# Terminal 2 (Windows)
.\build\Release\live_client.exe --port 9092 --count 0 --interval-ms 150

# Terminal 2 (Linux / macOS)
./build/live_client --port 9092 --count 0 --interval-ms 150
```

You can also run producer and consumer in **separate terminals** to verify persistence and replay from any offset:

```powershell
# Producer only (Windows)
.\build\Release\live_client.exe --port 9092 --produce-only --count 10

# Separate Consumer / Fetcher only (replays from offset 0 and tails live)
.\build\Release\live_client.exe --port 9092 --consume-only --from-offset 0

# Inspect cluster brokers, topics, partitions, leaders, and replicas
.\build\Release\live_client.exe --port 9092 --metadata
```

### 2. Run the Quick Cluster Demo
Starts an embedded ZooKeeper server and a 3-broker cluster, creates an `orders` topic (3 partitions, replication factor 2), produces 6 messages, and consumes them back:

```powershell
# Windows
.\build\Release\kafka.exe --demo

# Linux / macOS
./build/kafka --demo
```

### 3. Run the Full Test Suite (`ctest`)
Runs all 5 unit & integration suites (`test_protocol`, `test_partition`, `test_zookeeper`, `test_cluster`, `test_modern_kafka`):

```powershell
# Windows
ctest --test-dir build -C Release --output-on-failure

# Linux / macOS
ctest --test-dir build --output-on-failure
```

### 4. Run Benchmarks (vs. 2011 Kafka Paper, 2010 ZK Paper, & Modern Kafka OMB)

```powershell
# Windows
.\build\Release\bench_kafka.exe

# Linux / macOS
./build/bench_kafka
```

---

## Benchmark Highlights (Windows Release Build)

| Workload | SidKafka / SidZK | Baseline | Ratio |
| --- | ---: | ---: | ---: |
| **1-Broker Produce (Batch 50)** | 253,518 msg/s | 150,000 msg/s (Modern OMB) | 1.69x |
| **3-Broker Produce (`rf=2`)** | 237,239 msg/s | 200,000 msg/s (Modern OMB) | 1.19x |
| **1-Broker Consume (Pull)** | 289,494 msg/s | 22,000 msg/s (Classic Kafka) | 13.16x |
| **KRaft Controller Failover** | 155.5 ms | 200.0 ms (Modern OMB) | 1.29x |
| **Storage Read (64KB)** | 191,026 msg/s | 22,000 msg/s (Classic Kafka) | 8.68x |
| **Storage Write (200B)** | 100,929 msg/s | 50,000 msg/s (Classic Kafka) | 2.02x |
| **ZK 8-Client Write (CREATE)** | 45,365 ops/s | 20,000 ops/s (Classic ZK) | 2.27x |
| **ZK 8-Client Read (GET batch32)** | 87,355 ops/s | 80,000 ops/s (Classic ZK) | 1.09x |
| **Kafka 1-Broker Consume (pull)** | 17,419 msg/s | 22,000 msg/s (NetDB 2011) | 0.79x |
| **Kafka 3-Broker Multi-Client Prod (`rf=2`)** | 16,448 msg/s | 200,000 msg/s (Modern OMB) | 0.08x |
| **Kafka 3-Broker Multi-Client Cons (`rf=2`)** | 24,805 msg/s | 250,000 msg/s (Modern OMB) | 0.10x |
| **KRaft Controller Failover** | 302.2 ms | 200.0 ms (Modern OMB) | 0.66x |
| **ZK 8-Client Write (`CREATE`)** | 28,550 ops/s | 20,000 ops/s (USENIX 2010) | 1.43x |
| **ZK 8-Client Read (`GET batch32`)** | 32,829 ops/s | 80,000 ops/s (USENIX 2010) | 0.41x |
