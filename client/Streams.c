#include "streams.h"

#include <stdlib.h>
#include <string.h>

#define STREAM_MAP_BUF_CAP 65536

struct SkStream {
    char host[128];
    uint16_t port;
    char app_id[128];
    char input_topic[128];
    char output_topic[128];

    SkStreamFilterFn filter_fn;
    void *filter_ctx;
    SkStreamMapFn map_fn;
    void *map_ctx;
    SkStreamForEachFn foreach_fn;
    void *foreach_ctx;

    SimpleKafkaGroupConsumer *consumer;
    SimpleKafkaClient *producer;
    sk_thread_t thread;
    volatile int running;
    int started;
    volatile uint64_t processed;
};

SkStream *sk_stream_create(const char *bootstrap_host, uint16_t bootstrap_port,
                           const char *app_id, const char *input_topic) {
    if (!app_id || !input_topic) return NULL;
    SkStream *s = (SkStream *)calloc(1, sizeof(*s));
    if (!s) return NULL;
    strncpy(s->host, (bootstrap_host && bootstrap_host[0]) ? bootstrap_host : "127.0.0.1", sizeof(s->host) - 1);
    s->port = bootstrap_port;
    strncpy(s->app_id, app_id, sizeof(s->app_id) - 1);
    strncpy(s->input_topic, input_topic, sizeof(s->input_topic) - 1);
    return s;
}

void sk_stream_destroy(SkStream *s) {
    if (!s) return;
    sk_stream_stop(s);
    kafka_group_consumer_destroy(s->consumer);
    kafka_client_destroy(s->producer);
    free(s);
}

void sk_stream_filter(SkStream *s, SkStreamFilterFn pred, void *ctx) {
    if (!s) return;
    s->filter_fn = pred;
    s->filter_ctx = ctx;
}

void sk_stream_map(SkStream *s, SkStreamMapFn mapper, void *ctx) {
    if (!s) return;
    s->map_fn = mapper;
    s->map_ctx = ctx;
}

void sk_stream_for_each(SkStream *s, SkStreamForEachFn fn, void *ctx) {
    if (!s) return;
    s->foreach_fn = fn;
    s->foreach_ctx = ctx;
}

void sk_stream_to(SkStream *s, const char *output_topic) {
    if (!s || !output_topic) return;
    strncpy(s->output_topic, output_topic, sizeof(s->output_topic) - 1);
}

static void *stream_worker_loop(void *arg) {
    SkStream *s = (SkStream *)arg;
    uint8_t *map_buf = (uint8_t *)malloc(STREAM_MAP_BUF_CAP);
    int out_parts = 1;
    uint32_t rr = 0;

    if (s->output_topic[0] && s->producer) {
        int p = kafka_client_partition_count(s->producer, s->output_topic);
        if (p > 0) out_parts = p;
    }

    while (s->running) {
        FetchResult fr = kafka_group_consumer_poll(s->consumer, 1024 * 1024);
        if (fr.error_code == 0 && fr.message_count > 0) {
            for (uint32_t i = 0; i < fr.message_count; ++i) {
                const uint8_t *cur_data = fr.messages[i].data;
                uint32_t cur_len = fr.messages[i].length;

                if (s->filter_fn && !s->filter_fn(cur_data, cur_len, s->filter_ctx)) {
                    continue;
                }
                if (s->map_fn && map_buf) {
                    uint32_t mapped_len = 0;
                    if (s->map_fn(cur_data, cur_len, map_buf, STREAM_MAP_BUF_CAP, &mapped_len, s->map_ctx) == 0) {
                        cur_data = map_buf;
                        cur_len = mapped_len;
                    }
                }
                if (s->foreach_fn) {
                    s->foreach_fn(cur_data, cur_len, fr.messages[i].offset, s->foreach_ctx);
                }
                if (s->output_topic[0] && s->producer) {
                    int32_t target_part = (int32_t)(rr++ % (uint32_t)out_parts);
                    kafka_client_send(s->producer, s->output_topic, target_part, cur_data, cur_len);
                }
                s->processed++;
            }
            kafka_group_consumer_commit(s->consumer);
        } else {
            sk_sleep_ms(25);
        }
        freeFetchResult(&fr);
    }

    free(map_buf);
    return NULL;
}

int sk_stream_start(SkStream *s) {
    if (!s || s->started) return -1;
    s->consumer = kafka_group_consumer_create(s->host, s->port, s->app_id, s->app_id, s->input_topic);
    if (!s->consumer || kafka_group_consumer_join(s->consumer) != 0) return -1;

    if (s->output_topic[0]) {
        s->producer = kafka_client_create(s->host, s->port);
        if (!s->producer || kafka_client_initialize(s->producer) != 0) return -1;
    }

    s->running = 1;
    s->started = 1;
    if (sk_thread_create(&s->thread, stream_worker_loop, s) != 0) {
        s->running = 0;
        s->started = 0;
        return -1;
    }
    return 0;
}

void sk_stream_stop(SkStream *s) {
    if (!s || !s->started) return;
    s->running = 0;
    sk_thread_join(s->thread);
    s->started = 0;
}

uint64_t sk_stream_processed_count(const SkStream *s) {
    return s ? s->processed : 0;
}
