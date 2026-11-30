#include "broker.h"
#include "client.h"
#include "metrics.h"
#include "zookeeper.h"

#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static volatile int g_keep_running = 1;

static void on_sigint(int sig) {
    (void)sig;
    g_keep_running = 0;
}

static int run_server(uint16_t port, uint16_t zk_port, const char *topic, int partitions,
                      const char *data_dir, uint64_t retention_ms, uint64_t retention_bytes) {
    signal(SIGINT, on_sigint);
    signal(SIGTERM, on_sigint);

    printf("Starting SidKafka Server (port=%u, zk_port=%u, data=%s, retention_ms=%llu, retention_bytes=%llu)...\n",
           (unsigned)port, (unsigned)zk_port, data_dir,
           (unsigned long long)retention_ms, (unsigned long long)retention_bytes);

    ZkServer *zk = zk_server_create("127.0.0.1", zk_port);
    if (!zk) {
        fprintf(stderr, "Failed to create ZooKeeper\n");
        return 1;
    }
    sk_mkdir_p(data_dir);
    char zk_wal[512];
    snprintf(zk_wal, sizeof(zk_wal), "%s/zk.wal", data_dir);
    zk_server_set_wal(zk, zk_wal);
    if (zk_server_start(zk) != 0) {
        fprintf(stderr, "Failed to start ZooKeeper on port %u\n", (unsigned)zk_port);
        zk_server_destroy(zk);
        return 1;
    }

    BrokerConfig cfg = broker_default_config(1, "127.0.0.1", port, "127.0.0.1", zk_server_port(zk), data_dir);
    cfg.partition_config.retention_ms = retention_ms;
    cfg.partition_config.retention_bytes = retention_bytes;
    SimpleKafkaBroker *broker = broker_create(&cfg);
    if (!broker || broker_start(broker) != 0) {
        fprintf(stderr, "Failed to start Kafka broker on port %u\n", (unsigned)port);
        zk_server_destroy(zk);
        return 1;
    }

    SimpleKafkaClient *admin = kafka_client_create("127.0.0.1", broker_port(broker));
    if (admin && kafka_client_initialize(admin) == 0) {
        if (kafka_client_create_topic(admin, topic, partitions, 1) == 0) {
            printf("Created topic '%s' with %d partitions.\n", topic, partitions);
        }
    }
    kafka_client_destroy(admin);

    printf("SidKafka is LIVE on 127.0.0.1:%u (ZooKeeper on 127.0.0.1:%u). Press Ctrl+C to stop.\n",
           (unsigned)broker_port(broker), (unsigned)zk_server_port(zk));

    uint64_t t0 = sk_now_us();
    uint64_t last_reqs = 0;
    while (g_keep_running) {
        sk_sleep_ms(3000);
        if (!g_keep_running) break;
        BrokerMetricsSnapshot snap = broker_get_metrics(broker);
        if (snap.total_requests != last_reqs) {
            uint64_t elapsed = sk_now_us() - t0;
            printf("[metrics] total_reqs=%llu (%.1f req/s) produce=%llu fetch=%llu msgs_in=%llu avg_lat=%.1f us\n",
                   (unsigned long long)snap.total_requests,
                   metrics_rps(&snap, elapsed),
                   (unsigned long long)snap.produce_requests,
                   (unsigned long long)snap.fetch_requests,
                   (unsigned long long)snap.messages_produced,
                   snap.total_requests ? (double)snap.latency_sum_us / (double)snap.total_requests : 0.0);
            last_reqs = snap.total_requests;
        }
    }

    printf("\nShutting down SidKafka server...\n");
    broker_destroy(broker);
    zk_server_destroy(zk);
    printf("Server stopped cleanly.\n");
    return 0;
}

static int run_demo(void) {
    printf("Starting SidKafka local demo (ZooKeeper + 3 Brokers)...\n");
    sk_remove_tree("demo_data");

    ZkServer *zk = zk_server_create("127.0.0.1", 0);
    if (!zk || zk_server_start(zk) != 0) {
        fprintf(stderr, "Failed to start ZooKeeper\n");
        return 1;
    }
    uint16_t zk_port = zk_server_port(zk);
    printf("ZooKeeper listening on port %u\n", (unsigned)zk_port);

    SimpleKafkaBroker *brokers[3];
    for (int i = 0; i < 3; ++i) {
        char dir[128];
        snprintf(dir, sizeof(dir), "demo_data/broker-%d", i + 1);
        BrokerConfig cfg = broker_default_config(i + 1, "127.0.0.1", 0, "127.0.0.1", zk_port, dir);
        brokers[i] = broker_create(&cfg);
        if (!brokers[i] || broker_start(brokers[i]) != 0) {
            fprintf(stderr, "Failed to start broker %d\n", i + 1);
            return 1;
        }
        printf("Broker %d listening on port %u (controller=%s)\n",
               broker_id(brokers[i]), (unsigned)broker_port(brokers[i]),
               broker_is_controller(brokers[i]) ? "yes" : "no");
    }

    SimpleKafkaClient *client = kafka_client_create("127.0.0.1", broker_port(brokers[0]));
    kafka_client_initialize(client);
    kafka_client_create_topic(client, "orders", 3, 2);

    SimpleKafkaProducer *prod = kafka_producer_create("127.0.0.1", broker_port(brokers[0]), "orders");
    kafka_producer_initialize(prod);
    for (int i = 0; i < 6; ++i) {
        char msg[64];
        snprintf(msg, sizeof(msg), "order-%d", i);
        int64_t off = kafka_producer_send(prod, msg);
        printf("Produced '%s' -> offset %lld\n", msg, (long long)off);
    }

    for (int p = 0; p < 3; ++p) {
        SimpleKafkaConsumer *cons = kafka_consumer_create("127.0.0.1", broker_port(brokers[0]), "orders", p);
        kafka_consumer_initialize(cons);
        FetchResult res = kafka_consumer_poll(cons, 65536);
        for (uint32_t m = 0; m < res.message_count; ++m) {
            printf("Consumed partition %d offset %lld: %.*s\n",
                   p, (long long)res.messages[m].offset,
                   (int)res.messages[m].length, (const char *)res.messages[m].data);
        }
        freeFetchResult(&res);
        kafka_consumer_destroy(cons);
    }

    kafka_producer_destroy(prod);
    kafka_client_destroy(client);
    for (int i = 0; i < 3; ++i) broker_destroy(brokers[i]);
    zk_server_destroy(zk);
    sk_remove_tree("demo_data");
    printf("Demo completed cleanly.\n");
    return 0;
}

int main(int argc, char *argv[]) {
    setbuf(stdout, NULL);
    setbuf(stderr, NULL);
    if (sk_net_init() != 0) {
        fprintf(stderr, "Network initialization failed\n");
        return 1;
    }

    int is_server = 0;
    uint16_t port = 9092;
    uint16_t zk_port = 2181;
    const char *topic = "live-stream";
    int partitions = 3;
    const char *data_dir = "server_data";
    uint64_t retention_ms = 0;
    uint64_t retention_bytes = 0;

    for (int i = 1; i < argc; ++i) {
        if (strcmp(argv[i], "--server") == 0) is_server = 1;
        else if (strcmp(argv[i], "--port") == 0 && i + 1 < argc) port = (uint16_t)atoi(argv[++i]);
        else if (strcmp(argv[i], "--zk-port") == 0 && i + 1 < argc) zk_port = (uint16_t)atoi(argv[++i]);
        else if (strcmp(argv[i], "--topic") == 0 && i + 1 < argc) topic = argv[++i];
        else if (strcmp(argv[i], "--partitions") == 0 && i + 1 < argc) partitions = atoi(argv[++i]);
        else if (strcmp(argv[i], "--data-dir") == 0 && i + 1 < argc) data_dir = argv[++i];
        else if (strcmp(argv[i], "--retention-ms") == 0 && i + 1 < argc) retention_ms = strtoull(argv[++i], NULL, 10);
        else if (strcmp(argv[i], "--retention-bytes") == 0 && i + 1 < argc) retention_bytes = strtoull(argv[++i], NULL, 10);
        else if (strcmp(argv[i], "--help") == 0 || strcmp(argv[i], "-h") == 0) {
            printf("SidKafka C Engine\n"
                   "  %s --server [--port 9092] [--zk-port 2181] [--topic live-stream] [--partitions 3] [--data-dir server_data] [--retention-ms 0] [--retention-bytes 0]\n"
                   "  %s --demo\n",
                   argv[0], argv[0]);
            sk_net_cleanup();
            return 0;
        }
    }

    int rc = is_server ? run_server(port, zk_port, topic, partitions, data_dir, retention_ms, retention_bytes)
                       : run_demo();
    sk_net_cleanup();
    return rc;
}
