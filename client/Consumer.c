#include "client.h"

#include <stdlib.h>
#include <string.h>

#define CONSUMER_DEFAULT_MAX_BYTES (1024 * 1024)
#define CONSUMER_POLL_INTERVAL_MS 50

struct SimpleKafkaConsumer {
    SimpleKafkaClient *client;
    char topic[128];
    int32_t partition;
    int64_t current_offset;
    volatile int running;
    int thread_started;
    sk_thread_t thread;
    SkMessageHandler handler;
    void *handler_ctx;
};

SimpleKafkaConsumer *kafka_consumer_create(const char *bootstrap_host, uint16_t bootstrap_port,
                                           const char *topic, int32_t partition) {
    if (!topic || !topic[0]) return NULL;
    SimpleKafkaConsumer *c = (SimpleKafkaConsumer *)calloc(1, sizeof(*c));
    if (!c) return NULL;
    c->client = kafka_client_create(bootstrap_host, bootstrap_port);
    if (!c->client) {
        free(c);
        return NULL;
    }
    strncpy(c->topic, topic, sizeof(c->topic) - 1);
    c->partition = partition;
    return c;
}

void kafka_consumer_destroy(SimpleKafkaConsumer *c) {
    if (!c) return;
    kafka_consumer_stop(c);
    kafka_client_destroy(c->client);
    free(c);
}

int kafka_consumer_initialize(SimpleKafkaConsumer *c) {
    return c ? kafka_client_initialize(c->client) : -1;
}

FetchResult kafka_consumer_poll(SimpleKafkaConsumer *c, int32_t max_bytes) {
    FetchResult empty;
    memset(&empty, 0, sizeof(empty));
    empty.error_code = -1;
    if (!c) return empty;
    int32_t limit = max_bytes > 0 ? max_bytes : CONSUMER_DEFAULT_MAX_BYTES;
    FetchResult res = kafka_client_fetch(c->client, c->topic, c->partition, c->current_offset, limit);
    if (res.error_code == 0 && res.message_count > 0) {
        c->current_offset = res.messages[res.message_count - 1].offset + 1;
    }
    return res;
}

void kafka_consumer_seek(SimpleKafkaConsumer *c, int64_t offset) {
    if (c && offset >= 0) c->current_offset = offset;
}

int64_t kafka_consumer_current_offset(const SimpleKafkaConsumer *c) {
    return c ? c->current_offset : -1;
}

static void *consumer_loop(void *arg) {
    SimpleKafkaConsumer *c = (SimpleKafkaConsumer *)arg;
    while (c->running) {
        FetchResult res = kafka_consumer_poll(c, CONSUMER_DEFAULT_MAX_BYTES);
        if (res.error_code == 0 && res.message_count > 0) {
            for (uint32_t i = 0; i < res.message_count; ++i) {
                if (c->handler) {
                    c->handler(res.messages[i].data, res.messages[i].length, res.messages[i].offset, c->handler_ctx);
                }
            }
        } else {
            sk_sleep_ms(CONSUMER_POLL_INTERVAL_MS);
        }
        freeFetchResult(&res);
    }
    return NULL;
}

int kafka_consumer_start(SimpleKafkaConsumer *c, SkMessageHandler handler, void *ctx) {
    if (!c || !handler || c->running) return -1;
    c->handler = handler;
    c->handler_ctx = ctx;
    c->running = 1;
    if (sk_thread_create(&c->thread, consumer_loop, c) != 0) {
        c->running = 0;
        return -1;
    }
    c->thread_started = 1;
    return 0;
}

void kafka_consumer_stop(SimpleKafkaConsumer *c) {
    if (!c || !c->thread_started) return;
    c->running = 0;
    sk_thread_join(c->thread);
    c->thread_started = 0;
}
