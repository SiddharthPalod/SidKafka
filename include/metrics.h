#ifndef SIDKAFKA_METRICS_H
#define SIDKAFKA_METRICS_H

#include "platform.h"
#include <stdint.h>

#define SK_LAT_BUCKETS 24

typedef struct {
    uint64_t start_time_us;
    uint64_t total_requests;
    uint64_t produce_requests;
    uint64_t fetch_requests;
    uint64_t metadata_requests;
    uint64_t create_topic_requests;
    uint64_t replicate_requests;
    uint64_t error_responses;
    uint64_t bytes_produced;
    uint64_t bytes_fetched;
    uint64_t messages_produced;
    uint64_t messages_fetched;
    uint64_t latency_sum_us;
    uint64_t latency_min_us;
    uint64_t latency_max_us;
    uint64_t latency_buckets[SK_LAT_BUCKETS]; /* power-of-2 us buckets: [0..1), [1..2), [2..4), ... */
} BrokerMetricsSnapshot;

typedef struct {
    sk_mutex_t lock;
    BrokerMetricsSnapshot data;
} BrokerMetrics;

void metrics_init(BrokerMetrics *m);
void metrics_destroy(BrokerMetrics *m);
void metrics_record_request(BrokerMetrics *m, uint8_t msg_type, uint64_t latency_us,
                            uint64_t bytes_in, uint64_t bytes_out,
                            uint64_t msgs_in, uint64_t msgs_out, int is_error);
BrokerMetricsSnapshot metrics_snapshot(BrokerMetrics *m);

uint64_t metrics_percentile_us(const BrokerMetricsSnapshot *s, double pct);
double metrics_rps(const BrokerMetricsSnapshot *s, uint64_t elapsed_us);
void metrics_print_report(const BrokerMetricsSnapshot *s, uint64_t elapsed_us);

#endif /* SIDKAFKA_METRICS_H */
