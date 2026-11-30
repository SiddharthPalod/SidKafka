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

/* Consumer Group API */
struct SimpleKafkaGroupConsumer {
    SimpleKafkaClient *client;
    char group_id[128];
    char member_id[128];
    char topic[128];
    int32_t *partitions;
    int64_t *next_offsets;
    size_t partition_count;
    int joined;
};

SimpleKafkaGroupConsumer *kafka_group_consumer_create(const char *bootstrap_host, uint16_t bootstrap_port,
                                                      const char *group_id, const char *member_id,
                                                      const char *topic) {
    if (!group_id || !member_id || !topic) return NULL;
    SimpleKafkaGroupConsumer *gc = (SimpleKafkaGroupConsumer *)calloc(1, sizeof(*gc));
    if (!gc) return NULL;
    gc->client = kafka_client_create(bootstrap_host, bootstrap_port);
    if (!gc->client) {
        free(gc);
        return NULL;
    }
    strncpy(gc->group_id, group_id, sizeof(gc->group_id) - 1);
    strncpy(gc->member_id, member_id, sizeof(gc->member_id) - 1);
    strncpy(gc->topic, topic, sizeof(gc->topic) - 1);
    return gc;
}

void kafka_group_consumer_destroy(SimpleKafkaGroupConsumer *gc) {
    if (!gc) return;
    if (gc->joined) {
        kafka_client_leave_group(gc->client, gc->group_id, gc->member_id);
    }
    free(gc->partitions);
    free(gc->next_offsets);
    kafka_client_destroy(gc->client);
    free(gc);
}

int kafka_group_consumer_join(SimpleKafkaGroupConsumer *gc) {
    if (!gc) return -1;
    kafka_client_initialize(gc->client);
    JoinGroupResult jr = kafka_client_join_group(gc->client, gc->group_id, gc->member_id, gc->topic);
    if (jr.error_code != 0) {
        freeJoinGroupResult(&jr);
        return -1;
    }
    free(gc->partitions);
    free(gc->next_offsets);
    gc->partitions = jr.partitions;
    gc->partition_count = jr.partition_count;
    jr.partitions = NULL;
    freeJoinGroupResult(&jr);

    gc->next_offsets = gc->partition_count ? (int64_t *)calloc(gc->partition_count, sizeof(int64_t)) : NULL;
    for (size_t i = 0; i < gc->partition_count; ++i) {
        int64_t committed = kafka_client_fetch_offset(gc->client, gc->group_id, gc->topic, gc->partitions[i]);
        gc->next_offsets[i] = (committed >= 0) ? (committed + 1) : 0;
    }
    gc->joined = 1;
    return 0;
}

FetchResult kafka_group_consumer_poll(SimpleKafkaGroupConsumer *gc, int32_t max_bytes) {
    FetchResult combined;
    memset(&combined, 0, sizeof(combined));
    if (!gc || !gc->joined) {
        combined.error_code = -1;
        return combined;
    }
    int32_t limit = max_bytes > 0 ? max_bytes : CONSUMER_DEFAULT_MAX_BYTES;
    uint32_t cap = 0;

    for (size_t i = 0; i < gc->partition_count; ++i) {
        FetchResult part_res = kafka_client_fetch(gc->client, gc->topic, gc->partitions[i],
                                                  gc->next_offsets[i], limit);
        if (part_res.error_code == 0 && part_res.message_count > 0) {
            gc->next_offsets[i] = part_res.messages[part_res.message_count - 1].offset + 1;
            if (combined.message_count + part_res.message_count > cap) {
                uint32_t ncap = combined.message_count + part_res.message_count;
                FetchMessage *arr = (FetchMessage *)realloc(combined.messages, (size_t)ncap * sizeof(*arr));
                if (arr) {
                    combined.messages = arr;
                    cap = ncap;
                }
            }
            if (combined.message_count + part_res.message_count <= cap) {
                for (uint32_t m = 0; m < part_res.message_count; ++m) {
                    combined.messages[combined.message_count++] = part_res.messages[m];
                    part_res.messages[m].data = NULL; /* transfer ownership */
                }
            }
        }
        freeFetchResult(&part_res);
    }
    return combined;
}

int kafka_group_consumer_commit(SimpleKafkaGroupConsumer *gc) {
    if (!gc || !gc->joined) return -1;
    int rc = 0;
    for (size_t i = 0; i < gc->partition_count; ++i) {
        if (gc->next_offsets[i] > 0) {
            if (kafka_client_commit_offset(gc->client, gc->group_id, gc->topic,
                                           gc->partitions[i], gc->next_offsets[i] - 1) != 0) {
                rc = -1;
            }
        }
    }
    return rc;
}

size_t kafka_group_consumer_assigned_count(const SimpleKafkaGroupConsumer *gc) {
    return gc ? gc->partition_count : 0;
}

const int32_t *kafka_group_consumer_assigned_partitions(const SimpleKafkaGroupConsumer *gc) {
    return gc ? gc->partitions : NULL;
}
