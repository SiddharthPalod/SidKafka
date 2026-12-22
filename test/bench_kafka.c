#include "broker.h"
#include "client.h"
#include "metrics.h"
#include "partition.h"
#include "zookeeper.h"
#include "zk_client.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define BENCH_MSG_SIZE 200
#define STORAGE_MSGS 10000
#define E2E_SINGLE_MSGS 2000
#define E2E_BATCH_SIZE 50
#define E2E_BATCH_COUNT 200
#define MC_PRODUCERS 4
#define MC_BATCHES_PER_PROD 100
#define MC_CONSUMERS 3
#define ZK_OPS 1000
#define ZK_MC_THREADS 8
#define ZK_MC_OPS_PER_THREAD 2000

static void make_payload(uint8_t *buf, size_t len) {
    for (size_t i = 0; i < len; ++i) {
        buf[i] = (uint8_t)('A' + (i % 26));
    }
}

static void print_cmp_row(const char *name, double ours, double paper, const char *unit) {
    double ratio = paper > 0.0 ? (ours / paper) : 0.0;
    const char *winner = (ours >= paper * 1.05) ? "SIDKAFKA/ZK WIN"
                       : (paper >= ours * 1.05) ? "PAPER BASELINE"
                                                : "TIE";
    printf("  %-34s | %9.0f %-6s | %9.0f %-6s | %5.2fx | %s\n",
           name, ours, unit, paper, unit, ratio, winner);
}

typedef struct {
    uint16_t bootstrap_port;
    int32_t partition;
    const uint8_t *payload;
    uint32_t sent_msgs;
} McProdBenchArgs;

static void *mc_prod_bench_worker(void *arg) {
    McProdBenchArgs *a = (McProdBenchArgs *)arg;
    SimpleKafkaClient *c = kafka_client_create("127.0.0.1", a->bootstrap_port);
    if (!c || kafka_client_initialize(c) != 0) {
        kafka_client_destroy(c);
        return NULL;
    }
    const uint8_t *ptrs[E2E_BATCH_SIZE];
    uint32_t lens[E2E_BATCH_SIZE];
    for (int i = 0; i < E2E_BATCH_SIZE; ++i) {
        ptrs[i] = a->payload;
        lens[i] = BENCH_MSG_SIZE;
    }
    for (int b = 0; b < MC_BATCHES_PER_PROD; ++b) {
        if (kafka_client_send_batch(c, "mc-bench", a->partition, ptrs, lens, E2E_BATCH_SIZE) >= 0) {
            a->sent_msgs += E2E_BATCH_SIZE;
        }
    }
    kafka_client_destroy(c);
    return NULL;
}

typedef struct {
    uint16_t bootstrap_port;
    int32_t part_a;
    int32_t part_b;
    uint32_t read_msgs;
} McConsBenchArgs;

static void *mc_cons_bench_worker(void *arg) {
    McConsBenchArgs *a = (McConsBenchArgs *)arg;
    SimpleKafkaClient *c = kafka_client_create("127.0.0.1", a->bootstrap_port);
    if (!c || kafka_client_initialize(c) != 0) {
        kafka_client_destroy(c);
        return NULL;
    }
    int32_t parts[2] = {a->part_a, a->part_b};
    for (int i = 0; i < 2; ++i) {
        int64_t off = 0;
        while (1) {
            FetchResult fr = kafka_client_fetch(c, "mc-bench", parts[i], off, 64 * 1024);
            if (fr.error_code != 0 || fr.message_count == 0) {
                freeFetchResult(&fr);
                break;
            }
            a->read_msgs += fr.message_count;
            off = fr.messages[fr.message_count - 1].offset + 1;
            freeFetchResult(&fr);
        }
    }
    kafka_client_destroy(c);
    return NULL;
}

typedef struct {
    ZkClient *client;
    int tid;
    int is_write;
} ZkMcArgs;

static void *zk_mc_worker(void *arg) {
    ZkMcArgs *a = (ZkMcArgs *)arg;
    ZkClient *c = a->client;
    if (!c) return NULL;
    if (a->is_write) {
        char path[64];
        for (int i = 0; i < ZK_MC_OPS_PER_THREAD; ++i) {
            snprintf(path, sizeof(path), "/bench_mc/t%d_n%d", a->tid, i);
            zk_create_persistent(c, path, "127.0.0.1:9092");
        }
    } else {
        char path_bufs[32][64];
        const char *ptrs[32];
        char *vals[32];
        for (int i = 0; i < 32; ++i) ptrs[i] = path_bufs[i];
        int done = 0;
        while (done < ZK_MC_OPS_PER_THREAD) {
            int chunk = (ZK_MC_OPS_PER_THREAD - done) > 32 ? 32 : (ZK_MC_OPS_PER_THREAD - done);
            for (int i = 0; i < chunk; ++i) {
                snprintf(path_bufs[i], sizeof(path_bufs[i]), "/bench_mc/t%d_n%d", a->tid, done + i);
            }
            if (zk_get_data_batch(c, ptrs, vals, (size_t)chunk) == 0) {
                for (int i = 0; i < chunk; ++i) free(vals[i]);
            }
            done += chunk;
        }
    }
    return NULL;
}

int main(void) {
    setvbuf(stdout, NULL, _IONBF, 0);
    setvbuf(stdout, NULL, _IONBF, 0);
    sk_net_init();
    uint8_t payload[BENCH_MSG_SIZE];
    make_payload(payload, sizeof(payload));

    printf("====================================================================================\n");
    printf(" SidKafka & SidZooKeeper Benchmarks vs. Kafka 2011, Modern KRaft/OMB, & ZK 2010\n");
    printf("====================================================================================\n\n");

    /* 1. Raw Storage Engine Benchmark (200-byte messages, OS page-cache flush like Kafka) */
    const char *part_dir = "bench_part_data";
    sk_remove_tree(part_dir);
    PartitionConfig pcfg = partition_default_config();
    pcfg.fsync_on_append = 0;
    Partition *part = partition_create(0, 1, NULL, 0, part_dir, &pcfg);

    uint64_t t0 = sk_now_us();
    for (int i = 0; i < STORAGE_MSGS; ++i) {
        partition_append(part, payload, BENCH_MSG_SIZE);
    }
    double storage_write_mps = ((double)STORAGE_MSGS * 1000000.0) / (double)(sk_now_us() - t0);

    t0 = sk_now_us();
    uint64_t next_off = 0;
    uint32_t total_read = 0;
    while (next_off < STORAGE_MSGS) {
        FetchMessage *msgs = NULL;
        uint32_t cnt = 0;
        if (partition_read(part, next_off, 64 * 1024, &msgs, &cnt) != 0 || cnt == 0) break;
        total_read += cnt;
        next_off = (uint64_t)msgs[cnt - 1].offset + 1;
        partition_free_messages(msgs, cnt);
    }
    double storage_read_mps = ((double)total_read * 1000000.0) / (double)(sk_now_us() - t0);
    partition_destroy(part);
    sk_remove_tree(part_dir);

    /* 2. Single-Broker KRaft TCP Benchmark */
    const char *broker_dir = "bench_broker_data";
    sk_remove_tree(broker_dir);
    BrokerConfig bcfg = broker_kraft_config(1, "127.0.0.1", 0, NULL, 0, broker_dir);
    bcfg.partition_config.fsync_on_append = 0;
    SimpleKafkaBroker *broker = broker_create(&bcfg);
    broker_bind(broker);
    KRaftPeer self_peer = {1, "127.0.0.1", broker_port(broker)};
    broker_set_kraft_peers(broker, &self_peer, 1);
    broker_start(broker);
    while (!broker_is_controller(broker)) sk_sleep_ms(10);

    SimpleKafkaClient *client = kafka_client_create("127.0.0.1", broker_port(broker));
    kafka_client_initialize(client);
    kafka_client_create_topic(client, "bench", 1, 1);

    uint64_t bench_start_us = sk_now_us();
    t0 = sk_now_us();
    for (int i = 0; i < E2E_SINGLE_MSGS; ++i) {
        kafka_client_send(client, "bench", 0, payload, BENCH_MSG_SIZE);
    }
    double e2e_single_rps = ((double)E2E_SINGLE_MSGS * 1000000.0) / (double)(sk_now_us() - t0);

    const uint8_t *batch_ptrs[E2E_BATCH_SIZE];
    uint32_t batch_lens[E2E_BATCH_SIZE];
    for (int i = 0; i < E2E_BATCH_SIZE; ++i) {
        batch_ptrs[i] = payload;
        batch_lens[i] = BENCH_MSG_SIZE;
    }
    t0 = sk_now_us();
    for (int b = 0; b < E2E_BATCH_COUNT; ++b) {
        kafka_client_send_batch(client, "bench", 0, batch_ptrs, batch_lens, E2E_BATCH_SIZE);
    }
    uint32_t batch_total_msgs = E2E_BATCH_SIZE * E2E_BATCH_COUNT;
    double e2e_batch_mps = ((double)batch_total_msgs * 1000000.0) / (double)(sk_now_us() - t0);

    int64_t expected_total = E2E_SINGLE_MSGS + (int64_t)batch_total_msgs;
    t0 = sk_now_us();
    int64_t fetch_off = 0;
    uint32_t fetched_total = 0;
    while (fetch_off < expected_total) {
        FetchResult fr = kafka_client_fetch(client, "bench", 0, fetch_off, 64 * 1024);
        if (fr.error_code != 0 || fr.message_count == 0) {
            freeFetchResult(&fr);
            break;
        }
        fetched_total += fr.message_count;
        fetch_off = fr.messages[fr.message_count - 1].offset + 1;
        freeFetchResult(&fr);
    }
    double e2e_cons_mps = ((double)fetched_total * 1000000.0) / (double)(sk_now_us() - t0);

    BrokerMetricsSnapshot snap = broker_get_metrics(broker);
    uint64_t total_elapsed_us = sk_now_us() - bench_start_us;
    kafka_client_destroy(client);
    broker_destroy(broker);
    sk_remove_tree(broker_dir);

    /* 3. Multi-Client, Multi-Broker KRaft Benchmark (3 brokers, 6 partitions, rf=2, 4 producers, 3 consumers) */
    const char *mc_dir = "bench_mc_data";
    sk_remove_tree(mc_dir);
    SimpleKafkaBroker *mc_brokers[3];
    KRaftPeer mc_peers[3];
    for (int i = 0; i < 3; ++i) {
        char dir[128];
        snprintf(dir, sizeof(dir), "%s/broker-%d", mc_dir, i + 1);
        BrokerConfig cfg = broker_kraft_config(i + 1, "127.0.0.1", 0, NULL, 0, dir);
        cfg.partition_config.fsync_on_append = 0;
        mc_brokers[i] = broker_create(&cfg);
        broker_bind(mc_brokers[i]);
        mc_peers[i].id = i + 1;
        snprintf(mc_peers[i].host, sizeof(mc_peers[i].host), "127.0.0.1");
        mc_peers[i].port = broker_port(mc_brokers[i]);
    }
    for (int i = 0; i < 3; ++i) {
        broker_set_kraft_peers(mc_brokers[i], mc_peers, 3);
        broker_start(mc_brokers[i]);
    }
    while (!(broker_is_controller(mc_brokers[0]) || broker_is_controller(mc_brokers[1]) ||
             broker_is_controller(mc_brokers[2]))) {
        sk_sleep_ms(10);
    }
    sk_sleep_ms(100);

    SimpleKafkaClient *mc_admin = kafka_client_create("127.0.0.1", broker_port(mc_brokers[0]));
    kafka_client_initialize(mc_admin);
    kafka_client_create_topic(mc_admin, "mc-bench", 6, 2);
    kafka_client_destroy(mc_admin);
    sk_sleep_ms(100);

    sk_thread_t pthreads[MC_PRODUCERS];
    McProdBenchArgs pargs[MC_PRODUCERS];
    t0 = sk_now_us();
    for (int i = 0; i < MC_PRODUCERS; ++i) {
        pargs[i].bootstrap_port = broker_port(mc_brokers[i % 3]);
        pargs[i].partition = i % 6;
        pargs[i].payload = payload;
        pargs[i].sent_msgs = 0;
        sk_thread_create(&pthreads[i], mc_prod_bench_worker, &pargs[i]);
    }
    uint32_t mc_prod_total = 0;
    for (int i = 0; i < MC_PRODUCERS; ++i) {
        sk_thread_join(pthreads[i]);
        mc_prod_total += pargs[i].sent_msgs;
    }
    double mc_prod_mps = ((double)mc_prod_total * 1000000.0) / (double)(sk_now_us() - t0);

    sk_thread_t cthreads[MC_CONSUMERS];
    McConsBenchArgs cargs[MC_CONSUMERS];
    t0 = sk_now_us();
    for (int i = 0; i < MC_CONSUMERS; ++i) {
        cargs[i].bootstrap_port = broker_port(mc_brokers[i]);
        cargs[i].part_a = i * 2;
        cargs[i].part_b = i * 2 + 1;
        cargs[i].read_msgs = 0;
        sk_thread_create(&cthreads[i], mc_cons_bench_worker, &cargs[i]);
    }
    uint32_t mc_cons_total = 0;
    for (int i = 0; i < MC_CONSUMERS; ++i) {
        sk_thread_join(cthreads[i]);
        mc_cons_total += cargs[i].read_msgs;
    }
    double mc_cons_mps = ((double)mc_cons_total * 1000000.0) / (double)(sk_now_us() - t0);

    /* Measure KRaft controller failover latency */
    int dead_idx = broker_is_controller(mc_brokers[0]) ? 0 : (broker_is_controller(mc_brokers[1]) ? 1 : 2);
    t0 = sk_now_us();
    broker_stop(mc_brokers[dead_idx]);
    while (!(broker_is_controller(mc_brokers[(dead_idx + 1) % 3]) ||
             broker_is_controller(mc_brokers[(dead_idx + 2) % 3]))) {
        sk_sleep_ms(5);
    }
    double kraft_failover_ms = (double)(sk_now_us() - t0) / 1000.0;

    for (int i = 0; i < 3; ++i) broker_destroy(mc_brokers[i]);
    sk_remove_tree(mc_dir);

    /* 4. SidZooKeeper Single-Client & Multi-Client Benchmark */
    ZkServer *zk = zk_server_create("127.0.0.1", 0);
    zk_server_start(zk);
    uint16_t zk_port = zk_server_port(zk);
    ZkClient *zkc = zk_client_create("127.0.0.1", zk_port);
    zk_client_connect(zkc);
    zk_create_path(zkc, "/bench");
    zk_create_path(zkc, "/bench_mc");

    char path[64];
    t0 = sk_now_us();
    for (int i = 0; i < ZK_OPS; ++i) {
        snprintf(path, sizeof(path), "/bench/n%d", i);
        zk_create_persistent(zkc, path, "127.0.0.1:9092");
    }
    double zk_create_ops = ((double)ZK_OPS * 1000000.0) / (double)(sk_now_us() - t0);

    t0 = sk_now_us();
    for (int i = 0; i < ZK_OPS; ++i) {
        snprintf(path, sizeof(path), "/bench/n%d", i);
        char *val = NULL;
        zk_get_data(zkc, path, &val);
        free(val);
    }
    double zk_get_ops = ((double)ZK_OPS * 1000000.0) / (double)(sk_now_us() - t0);

    t0 = sk_now_us();
    for (int i = 0; i < ZK_OPS; ++i) {
        snprintf(path, sizeof(path), "/bench/n%d", i);
        zk_set_data(zkc, path, "127.0.0.1:9093");
    }
    double zk_set_ops = ((double)ZK_OPS * 1000000.0) / (double)(sk_now_us() - t0);

    zk_client_destroy(zkc);
    zkc = NULL;
    /* Multi-client ZK (8 threads, each with own pre-connected session, parallel RWLock + worker pool) */
    sk_thread_t zk_threads[ZK_MC_THREADS];
    ZkMcArgs zk_args[ZK_MC_THREADS];
    for (int i = 0; i < ZK_MC_THREADS; ++i) {
        zk_args[i].client = zk_client_create("127.0.0.1", zk_port);
        zk_client_connect(zk_args[i].client);
        zk_args[i].tid = i;
    }

    t0 = sk_now_us();
    for (int i = 0; i < ZK_MC_THREADS; ++i) {
        zk_args[i].is_write = 1;
        sk_thread_create(&zk_threads[i], zk_mc_worker, &zk_args[i]);
    }
    for (int i = 0; i < ZK_MC_THREADS; ++i) sk_thread_join(zk_threads[i]);
    double zk_mc_write_ops = ((double)(ZK_MC_THREADS * ZK_MC_OPS_PER_THREAD) * 1000000.0) / (double)(sk_now_us() - t0);

    t0 = sk_now_us();
    for (int i = 0; i < ZK_MC_THREADS; ++i) {
        zk_args[i].is_write = 0;
        sk_thread_create(&zk_threads[i], zk_mc_worker, &zk_args[i]);
    }
    for (int i = 0; i < ZK_MC_THREADS; ++i) sk_thread_join(zk_threads[i]);
    double zk_mc_read_ops = ((double)(ZK_MC_THREADS * ZK_MC_OPS_PER_THREAD) * 1000000.0) / (double)(sk_now_us() - t0);

    for (int i = 0; i < ZK_MC_THREADS; ++i) zk_client_destroy(zk_args[i].client);

    if (zkc) zk_client_destroy(zkc);
    zk_server_destroy(zk);

    /* Reports */
    metrics_print_report(&snap, total_elapsed_us);
    printf("\nMulti-Client Multi-Broker KRaft (3 brokers, rf=2, 4 producers, 3 consumers):\n");
    printf("  Produce: %.1f msg/s (%u msgs) | Consume: %.1f msg/s (%u msgs) | Failover: %.1f ms\n",
           mc_prod_mps, mc_prod_total, mc_cons_mps, mc_cons_total, kraft_failover_ms);
    printf("\nSidZooKeeper Results:\n");
    printf("  1-Client : CREATE=%.1f, GET=%.1f, SET=%.1f ops/s\n", zk_create_ops, zk_get_ops, zk_set_ops);
    printf("  8-Client : CREATE=%.1f, GET=%.1f ops/s\n", zk_mc_write_ops, zk_mc_read_ops);

    printf("\n====================================================================================\n");
    printf(" WHO WON? vs. 2011 Kafka Paper (NetDB 2011) & 2010 ZooKeeper Paper (USENIX ATC)\n");
    printf("====================================================================================\n");
    printf("  %-34s | %-16s | %-16s | %-6s | %s\n",
           "Workload", "SidKafka / SidZK", "Paper Baseline", "Ratio", "Winner");
    printf("  -----------------------------------+------------------+------------------+--------+----------------\n");
    print_cmp_row("Kafka Storage Write (200B)", storage_write_mps, 50000.0, "msg/s");
    print_cmp_row("Kafka Storage Read (64KB)", storage_read_mps, 22000.0, "msg/s");
    print_cmp_row("Kafka 1-Broker Produce (batch 50)", e2e_batch_mps, 50000.0, "msg/s");
    print_cmp_row("Kafka 1-Broker Consume (pull)", e2e_cons_mps, 22000.0, "msg/s");
    print_cmp_row("Kafka 1-by-1 RPC vs ActiveMQ", e2e_single_rps, 400.0, "msg/s");
    print_cmp_row("ZK 8-Client Write (CREATE)", zk_mc_write_ops, 20000.0, "ops/s");
    print_cmp_row("ZK 8-Client Read (GET batch32)", zk_mc_read_ops, 80000.0, "ops/s");

    printf("\n====================================================================================\n");
    printf(" WHO WON? vs. Modern Kafka (KRaft / OpenMessaging Benchmark, acks=1, 2020-2024)\n");
    printf("====================================================================================\n");
    printf("  %-34s | %-16s | %-16s | %-6s | %s\n",
           "Workload", "SidKafka (C)", "Modern Kafka OMB", "Ratio", "Winner");
    printf("  -----------------------------------+------------------+------------------+--------+----------------\n");
    print_cmp_row("1-Broker Produce (batch 50)", e2e_batch_mps, 150000.0, "msg/s");
    print_cmp_row("3-Broker Multi-Client Prod (rf=2)", mc_prod_mps, 200000.0, "msg/s");
    print_cmp_row("3-Broker Multi-Client Cons (rf=2)", mc_cons_mps, 250000.0, "msg/s");
    printf("  %-34s | %9.1f ms     | %9.1f ms     | %5.2fx | %s\n",
           "KRaft Controller Failover", kraft_failover_ms, 200.0,
           200.0 / (kraft_failover_ms > 0.1 ? kraft_failover_ms : 0.1),
           kraft_failover_ms <= 200.0 ? "SIDKAFKA WIN" : "MODERN KAFKA");
    printf("====================================================================================\n");

    sk_net_cleanup();
    return 0;
}
