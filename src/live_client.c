#include "client.h"
#include "platform.h"

#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static volatile int g_running = 1;
static sk_mutex_t g_print_lock;
static volatile long g_total_received = 0;

static void on_sigint(int sig) {
    (void)sig;
    g_running = 0;
}

typedef struct {
    int partition;
} ConsPrintCtx;

static void on_message(const uint8_t *data, uint32_t length, int64_t offset, void *ctx) {
    ConsPrintCtx *c = (ConsPrintCtx *)ctx;
    sk_mutex_lock(&g_print_lock);
    printf("[RECV p=%d off=%lld] %.*s\n", c->partition, (long long)offset, (int)length, (const char *)data);
    g_total_received++;
    sk_mutex_unlock(&g_print_lock);
}

typedef struct {
    const char *host;
    uint16_t port;
    const char *topic;
    int count;
    int interval_ms;
    int sent;
} AsyncProdArgs;

static void make_gibberish(uint32_t *rng, char *out, size_t len) {
    static const char alphabet[] = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789!@#%&*";
    size_t alpha_len = sizeof(alphabet) - 1;
    for (size_t i = 0; i < len; ++i) {
        uint32_t x = *rng;
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        *rng = x;
        out[i] = alphabet[x % alpha_len];
    }
    out[len] = '\0';
}

static void *async_producer_thread(void *arg) {
    AsyncProdArgs *a = (AsyncProdArgs *)arg;
    SimpleKafkaProducer *prod = kafka_producer_create(a->host, a->port, a->topic);
    if (!prod || kafka_producer_initialize(prod) != 0) {
        fprintf(stderr, "Async producer failed to initialize\n");
        kafka_producer_destroy(prod);
        g_running = 0;
        return NULL;
    }

    uint32_t rng = (uint32_t)(sk_now_us() ^ 0x9E3779B9U);
    int seq = 0;
    while (g_running && (a->count <= 0 || seq < a->count)) {
        char gibb[36];
        make_gibberish(&rng, gibb, 28 + (rng % 8));
        char msg[96];
        snprintf(msg, sizeof(msg), "seq=%d|%s", seq, gibb);

        int64_t off = kafka_producer_send(prod, msg);
        sk_mutex_lock(&g_print_lock);
        if (off >= 0) {
            printf("[SEND seq=%d off=%lld] %s\n", seq, (long long)off, msg);
            a->sent++;
        } else {
            printf("[SEND seq=%d FAILED]\n", seq);
        }
        sk_mutex_unlock(&g_print_lock);

        seq++;
        if (a->interval_ms > 0 && g_running && (a->count <= 0 || seq < a->count)) {
            sk_sleep_ms((uint32_t)a->interval_ms);
        }
    }

    kafka_producer_destroy(prod);
    return NULL;
}

int main(int argc, char *argv[]) {
    setbuf(stdout, NULL);
    setbuf(stderr, NULL);
    signal(SIGINT, on_sigint);
    signal(SIGTERM, on_sigint);

    if (sk_net_init() != 0) {
        fprintf(stderr, "Network initialization failed\n");
        return 1;
    }
    sk_mutex_init(&g_print_lock);

    const char *host = "127.0.0.1";
    uint16_t port = 9092;
    const char *topic = "live-stream";
    int count = 0; /* 0 = stream forever until Ctrl+C */
    int interval_ms = 150;
    int produce_only = 0;
    int consume_only = 0;
    int show_metadata = 0;
    int64_t from_offset = 0;

    for (int i = 1; i < argc; ++i) {
        if (strcmp(argv[i], "--host") == 0 && i + 1 < argc) host = argv[++i];
        else if (strcmp(argv[i], "--port") == 0 && i + 1 < argc) port = (uint16_t)atoi(argv[++i]);
        else if (strcmp(argv[i], "--topic") == 0 && i + 1 < argc) topic = argv[++i];
        else if (strcmp(argv[i], "--count") == 0 && i + 1 < argc) count = atoi(argv[++i]);
        else if (strcmp(argv[i], "--interval-ms") == 0 && i + 1 < argc) interval_ms = atoi(argv[++i]);
        else if (strcmp(argv[i], "--produce-only") == 0) produce_only = 1;
        else if (strcmp(argv[i], "--consume-only") == 0) consume_only = 1;
        else if (strcmp(argv[i], "--metadata") == 0) show_metadata = 1;
        else if (strcmp(argv[i], "--from-offset") == 0 && i + 1 < argc) from_offset = strtoll(argv[++i], NULL, 10);
        else if (strcmp(argv[i], "--help") == 0 || strcmp(argv[i], "-h") == 0) {
            printf("Usage: %s [--host 127.0.0.1] [--port 9092] [--topic live-stream] [--count 0] [--interval-ms 150] [--produce-only | --consume-only | --metadata] [--from-offset 0]\n",
                   argv[0]);
            sk_mutex_destroy(&g_print_lock);
            sk_net_cleanup();
            return 0;
        }
    }

    SimpleKafkaClient *meta = kafka_client_create(host, port);
    if (!meta || kafka_client_initialize(meta) != 0) {
        fprintf(stderr, "Could not connect to SidKafka at %s:%u (start server with: kafka --server)\n",
                host, (unsigned)port);
        kafka_client_destroy(meta);
        sk_mutex_destroy(&g_print_lock);
        sk_net_cleanup();
        return 1;
    }

    if (show_metadata) {
        kafka_client_print_metadata(meta);
        kafka_client_destroy(meta);
        sk_mutex_destroy(&g_print_lock);
        sk_net_cleanup();
        return 0;
    }

    int parts = kafka_client_partition_count(meta, topic);
    if (parts <= 0) {
        printf("Topic '%s' not found; creating it with 3 partitions...\n", topic);
        if (kafka_client_create_topic(meta, topic, 3, 1) != 0) {
            fprintf(stderr, "Failed to create topic '%s'\n", topic);
            kafka_client_destroy(meta);
            sk_mutex_destroy(&g_print_lock);
            sk_net_cleanup();
            return 1;
        }
        parts = kafka_client_partition_count(meta, topic);
    }
    kafka_client_destroy(meta);

    printf("Connected to SidKafka %s:%u | topic='%s' (%d partitions) | count=%s\n",
           host, (unsigned)port, topic, parts, count > 0 ? "bounded" : "infinite (Ctrl+C to stop)");

    SimpleKafkaConsumer **consumers = NULL;
    ConsPrintCtx *ctxs = NULL;
    if (!produce_only) {
        consumers = (SimpleKafkaConsumer **)calloc((size_t)parts, sizeof(*consumers));
        ctxs = (ConsPrintCtx *)calloc((size_t)parts, sizeof(*ctxs));
        for (int p = 0; p < parts; ++p) {
            ctxs[p].partition = p;
            consumers[p] = kafka_consumer_create(host, port, topic, p);
            kafka_consumer_initialize(consumers[p]);
            if (from_offset > 0) kafka_consumer_seek(consumers[p], from_offset);
            kafka_consumer_start(consumers[p], on_message, &ctxs[p]);
        }
    }

    AsyncProdArgs pargs = {host, port, topic, count, interval_ms, 0};
    if (!consume_only) {
        sk_thread_t prod_thread;
        sk_thread_create(&prod_thread, async_producer_thread, &pargs);
        sk_thread_join(prod_thread);
        if (!produce_only && count > 0) {
            for (int w = 0; w < 40 && g_total_received < pargs.sent; ++w) sk_sleep_ms(25);
        }
    } else {
        if (count > 0) {
            for (int w = 0; w < 200 && g_total_received < count; ++w) sk_sleep_ms(25);
        } else {
            while (g_running) sk_sleep_ms(100);
        }
    }

    if (!produce_only) {
        for (int p = 0; p < parts; ++p) {
            kafka_consumer_stop(consumers[p]);
            kafka_consumer_destroy(consumers[p]);
        }
        free(consumers);
        free(ctxs);
    }

    printf("Live client finished: sent=%d, received=%ld\n", pargs.sent, g_total_received);
    sk_mutex_destroy(&g_print_lock);
    sk_net_cleanup();
    return 0;
}
