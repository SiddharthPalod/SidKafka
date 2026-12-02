#include "broker.h"
#include "client.h"
#include "metrics.h"
#include "zookeeper.h"

#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define SIDKAFKA_VERSION "0.1.0"

static volatile int g_keep_running = 1;

static void on_sigint(int sig) {
    (void)sig;
    g_keep_running = 0;
}

#ifdef _WIN32
static BOOL WINAPI console_ctrl_handler(DWORD ctrl_type) {
    switch (ctrl_type) {
        case CTRL_C_EVENT:
        case CTRL_BREAK_EVENT:
        case CTRL_CLOSE_EVENT:
        case CTRL_SHUTDOWN_EVENT:
            g_keep_running = 0;
            return TRUE;
        default:
            return FALSE;
    }
}
#endif

static void install_signal_handlers(void) {
#ifdef _WIN32
    SetConsoleCtrlHandler(console_ctrl_handler, TRUE);
    signal(SIGINT, on_sigint);
    signal(SIGTERM, on_sigint);
#else
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_sigint;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
#endif
}

static const char *env_or_default(const char *name, const char *def) {
    const char *v = getenv(name);
    return (v && v[0] != '\0') ? v : def;
}

static int run_healthcheck(const char *addr) {
    char host[128] = "127.0.0.1";
    uint16_t port = 9092;
    if (addr && addr[0] != '\0') {
        const char *colon = strrchr(addr, ':');
        if (colon && colon > addr) {
            size_t hlen = (size_t)(colon - addr);
            if (hlen >= sizeof(host)) hlen = sizeof(host) - 1;
            memcpy(host, addr, hlen);
            host[hlen] = '\0';
            port = (uint16_t)atoi(colon + 1);
        } else {
            snprintf(host, sizeof(host), "%s", addr);
        }
    }
    sk_socket_t s = sk_tcp_connect(host, port, 2000);
    if (s == SK_INVALID_SOCKET) {
        fprintf(stderr, "unhealthy: cannot connect to %s:%u\n", host, (unsigned)port);
        return 1;
    }
    sk_socket_close(s);
    printf("healthy\n");
    return 0;
}

static int run_server(const char *bind_host, const char *adv_host, uint16_t port, uint16_t zk_port,
                      const char *mode_str, const char *token, const char *topic, int partitions,
                      const char *data_dir, uint64_t retention_ms, uint64_t retention_bytes) {
    install_signal_handlers();

    int use_kraft = (mode_str && strcmp(mode_str, "zk") == 0) ? 0 : 1;
    const char *effective_adv = (adv_host && adv_host[0])
                                    ? adv_host
                                    : (strcmp(bind_host, "0.0.0.0") == 0 ? "127.0.0.1" : bind_host);

    printf("Starting SidKafka Server (mode=%s, bind=%s:%u, advertise=%s:%u, data=%s)...\n",
           use_kraft ? "kraft" : "zk", bind_host, (unsigned)port, effective_adv, (unsigned)port, data_dir);

    sk_mkdir_p(data_dir);
    ZkServer *zk = NULL;
    BrokerConfig cfg;

    if (use_kraft) {
        KRaftPeer self_peer;
        memset(&self_peer, 0, sizeof(self_peer));
        self_peer.id = 1;
        snprintf(self_peer.host, sizeof(self_peer.host), "%s", effective_adv);
        self_peer.port = port;
        cfg = broker_kraft_config(1, bind_host, port, &self_peer, 1, data_dir);
    } else {
        zk = zk_server_create(bind_host, zk_port);
        if (!zk) {
            fprintf(stderr, "Failed to create ZooKeeper\n");
            return 1;
        }
        char zk_wal[512];
        snprintf(zk_wal, sizeof(zk_wal), "%s/zk.wal", data_dir);
        zk_server_set_wal(zk, zk_wal);
        if (zk_server_start(zk) != 0) {
            fprintf(stderr, "Failed to start ZooKeeper on %s:%u\n", bind_host, (unsigned)zk_port);
            zk_server_destroy(zk);
            return 1;
        }
        cfg = broker_default_config(1, bind_host, port, effective_adv, zk_server_port(zk), data_dir);
    }

    snprintf(cfg.advertise_host, sizeof(cfg.advertise_host), "%s", effective_adv);
    if (token && token[0]) {
        snprintf(cfg.auth_token, sizeof(cfg.auth_token), "%s", token);
    }
    cfg.partition_config.retention_ms = retention_ms;
    cfg.partition_config.retention_bytes = retention_bytes;

    SimpleKafkaBroker *broker = broker_create(&cfg);
    if (!broker || broker_start(broker) != 0) {
        fprintf(stderr, "Failed to start Kafka broker on %s:%u\n", bind_host, (unsigned)port);
        if (zk) zk_server_destroy(zk);
        return 1;
    }

    /* Wait briefly for single-node KRaft controller election, then create default topic if needed */
    if (use_kraft) {
        for (int w = 0; w < 40 && !broker_is_controller(broker); ++w) {
            sk_sleep_ms(50);
        }
    }
    if (!token || !token[0]) {
        SimpleKafkaClient *admin = kafka_client_create(effective_adv, broker_port(broker));
        if (admin && kafka_client_initialize(admin) == 0) {
            if (kafka_client_create_topic(admin, topic, partitions, 1) == 0) {
                printf("Created topic '%s' with %d partitions.\n", topic, partitions);
            }
        }
        kafka_client_destroy(admin);
    }

    printf("SidKafka is LIVE on %s:%u (mode=%s%s). Press Ctrl+C to stop.\n",
           bind_host, (unsigned)broker_port(broker), use_kraft ? "kraft" : "zk",
           (token && token[0]) ? ", auth=enabled" : "");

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
    if (zk) zk_server_destroy(zk);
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
    int start_idx = 1;
    char default_data_dir[512];
    const char *home = getenv("HOME");
#ifdef _WIN32
    if (!home || !home[0]) home = getenv("USERPROFILE");
#endif
    if (home && home[0]) {
        snprintf(default_data_dir, sizeof(default_data_dir), "%s/.sidkafka/data", home);
    } else {
        snprintf(default_data_dir, sizeof(default_data_dir), "server_data");
    }

    if (argc > 1) {
        if (strcmp(argv[1], "version") == 0 || strcmp(argv[1], "--version") == 0 || strcmp(argv[1], "-v") == 0) {
            printf("sidkafka %s\n", SIDKAFKA_VERSION);
            sk_net_cleanup();
            return 0;
        } else if (strcmp(argv[1], "healthcheck") == 0) {
            const char *addr = "127.0.0.1:9092";
            for (int i = 2; i < argc; ++i) {
                if (strcmp(argv[i], "--addr") == 0 && i + 1 < argc) addr = argv[++i];
            }
            int hrc = run_healthcheck(addr);
            sk_net_cleanup();
            return hrc;
        } else if (strcmp(argv[1], "start") == 0) {
            is_server = 1;
            start_idx = 2;
        }
    }

    const char *bind_host = env_or_default("SIDKAFKA_BIND", "0.0.0.0");
    const char *adv_host = env_or_default("SIDKAFKA_ADVERTISE_HOST", "");
    const char *mode_str = env_or_default("SIDKAFKA_MODE", "kraft");
    const char *token = env_or_default("SIDKAFKA_TOKEN", "");
    uint16_t port = (uint16_t)atoi(env_or_default("SIDKAFKA_PORT", "9092"));
    uint16_t zk_port = (uint16_t)atoi(env_or_default("SIDKAFKA_ZK_PORT", "2181"));
    const char *topic = env_or_default("SIDKAFKA_TOPIC", "live-stream");
    int partitions = atoi(env_or_default("SIDKAFKA_PARTITIONS", "3"));
    const char *data_dir = env_or_default("SIDKAFKA_DATA_DIR", is_server ? default_data_dir : "server_data");
    uint64_t retention_ms = 0;
    uint64_t retention_bytes = 0;

    for (int i = start_idx; i < argc; ++i) {
        if (strcmp(argv[i], "--server") == 0) is_server = 1;
        else if (strcmp(argv[i], "--bind") == 0 && i + 1 < argc) bind_host = argv[++i];
        else if (strcmp(argv[i], "--advertise-host") == 0 && i + 1 < argc) adv_host = argv[++i];
        else if (strcmp(argv[i], "--mode") == 0 && i + 1 < argc) mode_str = argv[++i];
        else if (strcmp(argv[i], "--token") == 0 && i + 1 < argc) token = argv[++i];
        else if (strcmp(argv[i], "--port") == 0 && i + 1 < argc) port = (uint16_t)atoi(argv[++i]);
        else if (strcmp(argv[i], "--zk-port") == 0 && i + 1 < argc) zk_port = (uint16_t)atoi(argv[++i]);
        else if (strcmp(argv[i], "--topic") == 0 && i + 1 < argc) topic = argv[++i];
        else if (strcmp(argv[i], "--partitions") == 0 && i + 1 < argc) partitions = atoi(argv[++i]);
        else if (strcmp(argv[i], "--data-dir") == 0 && i + 1 < argc) data_dir = argv[++i];
        else if (strcmp(argv[i], "--retention-ms") == 0 && i + 1 < argc) retention_ms = strtoull(argv[++i], NULL, 10);
        else if (strcmp(argv[i], "--retention-bytes") == 0 && i + 1 < argc) retention_bytes = strtoull(argv[++i], NULL, 10);
        else if (strcmp(argv[i], "--help") == 0 || strcmp(argv[i], "-h") == 0) {
            printf("SidKafka C Engine v%s\n"
                   "  %s start [--bind 0.0.0.0] [--advertise-host 127.0.0.1] [--port 9092] [--mode kraft|zk] [--token <secret>] [--data-dir <path>]\n"
                   "  %s healthcheck [--addr 127.0.0.1:9092]\n"
                   "  %s version\n"
                   "  %s --demo\n",
                   SIDKAFKA_VERSION, argv[0], argv[0], argv[0], argv[0]);
            sk_net_cleanup();
            return 0;
        }
    }

    int rc = is_server ? run_server(bind_host, adv_host, port, zk_port, mode_str, token, topic, partitions, data_dir, retention_ms, retention_bytes)
                       : run_demo();
    sk_net_cleanup();
    return rc;
}
