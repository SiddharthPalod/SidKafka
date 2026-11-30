#ifndef SIDKAFKA_STREAMS_H
#define SIDKAFKA_STREAMS_H

#include "client.h"
#include <stdint.h>

typedef int (*SkStreamFilterFn)(const uint8_t *data, uint32_t len, void *ctx);
typedef int (*SkStreamMapFn)(const uint8_t *in_data, uint32_t in_len,
                             uint8_t *out_buf, uint32_t out_cap, uint32_t *out_len, void *ctx);
typedef void (*SkStreamForEachFn)(const uint8_t *data, uint32_t len, int64_t offset, void *ctx);

typedef struct SkStream SkStream;

SkStream *sk_stream_create(const char *bootstrap_host, uint16_t bootstrap_port,
                           const char *app_id, const char *input_topic);
void sk_stream_destroy(SkStream *s);

void sk_stream_filter(SkStream *s, SkStreamFilterFn pred, void *ctx);
void sk_stream_map(SkStream *s, SkStreamMapFn mapper, void *ctx);
void sk_stream_for_each(SkStream *s, SkStreamForEachFn fn, void *ctx);
void sk_stream_to(SkStream *s, const char *output_topic);

int sk_stream_start(SkStream *s);
void sk_stream_stop(SkStream *s);
uint64_t sk_stream_processed_count(const SkStream *s);

#endif /* SIDKAFKA_STREAMS_H */
