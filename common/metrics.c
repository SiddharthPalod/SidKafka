#include "metrics.h"
#include "protocol.h"

#include <stdio.h>
#include <string.h>

static int latency_bucket(uint64_t us) {
    int b = 0;
    while (b < SK_LAT_BUCKETS - 1 && us > 0) {
        us >>= 1;
        b++;
    }
    return b;
}

void metrics_init(BrokerMetrics *m) {
    if (!m) return;
    sk_mutex_init(&m->lock);
    memset(&m->data, 0, sizeof(m->data));
    m->data.start_time_us = sk_now_us();
    m->data.latency_min_us = UINT64_MAX;
}

void metrics_destroy(BrokerMetrics *m) {
    if (!m) return;
    sk_mutex_destroy(&m->lock);
}

void metrics_record_request(BrokerMetrics *m, uint8_t msg_type, uint64_t latency_us,
                            uint64_t bytes_in, uint64_t bytes_out,
                            uint64_t msgs_in, uint64_t msgs_out, int is_error) {
    if (!m) return;
    int b = latency_bucket(latency_us);

    sk_mutex_lock(&m->lock);
    m->data.total_requests++;
    switch (msg_type) {
        case SK_MSG_PRODUCE: m->data.produce_requests++; break;
        case SK_MSG_FETCH: m->data.fetch_requests++; break;
        case SK_MSG_METADATA: m->data.metadata_requests++; break;
        case SK_MSG_CREATE_TOPIC: m->data.create_topic_requests++; break;
        case SK_MSG_REPLICATE: m->data.replicate_requests++; break;
        default: break;
    }
    if (is_error) m->data.error_responses++;
    m->data.bytes_produced += bytes_in;
    m->data.bytes_fetched += bytes_out;
    m->data.messages_produced += msgs_in;
    m->data.messages_fetched += msgs_out;
    m->data.latency_sum_us += latency_us;
    if (latency_us < m->data.latency_min_us) m->data.latency_min_us = latency_us;
    if (latency_us > m->data.latency_max_us) m->data.latency_max_us = latency_us;
    m->data.latency_buckets[b]++;
    sk_mutex_unlock(&m->lock);
}

BrokerMetricsSnapshot metrics_snapshot(BrokerMetrics *m) {
    BrokerMetricsSnapshot snap;
    memset(&snap, 0, sizeof(snap));
    if (!m) return snap;
    sk_mutex_lock(&m->lock);
    snap = m->data;
    sk_mutex_unlock(&m->lock);
    if (snap.latency_min_us == UINT64_MAX) snap.latency_min_us = 0;
    return snap;
}

uint64_t metrics_percentile_us(const BrokerMetricsSnapshot *s, double pct) {
    if (!s || s->total_requests == 0) return 0;
    uint64_t target = (uint64_t)((double)s->total_requests * (pct / 100.0));
    if (target == 0) target = 1;
    uint64_t cum = 0;
    for (int b = 0; b < SK_LAT_BUCKETS; ++b) {
        cum += s->latency_buckets[b];
        if (cum >= target) {
            return b == 0 ? 1ULL : (1ULL << (b - 1));
        }
    }
    return s->latency_max_us;
}

double metrics_rps(const BrokerMetricsSnapshot *s, uint64_t elapsed_us) {
    if (!s || elapsed_us == 0) return 0.0;
    return ((double)s->total_requests * 1000000.0) / (double)elapsed_us;
}

void metrics_print_report(const BrokerMetricsSnapshot *s, uint64_t elapsed_us) {
    if (!s) return;
    double sec = (double)elapsed_us / 1000000.0;
    double avg_us = s->total_requests ? (double)s->latency_sum_us / (double)s->total_requests : 0.0;
    printf("Broker Metrics (elapsed %.3f s):\n", sec);
    printf("  Total Requests : %llu (%.1f req/s)\n",
           (unsigned long long)s->total_requests, metrics_rps(s, elapsed_us));
    printf("  Breakdown      : produce=%llu, fetch=%llu, metadata=%llu, create_topic=%llu, replicate=%llu, errors=%llu\n",
           (unsigned long long)s->produce_requests,
           (unsigned long long)s->fetch_requests,
           (unsigned long long)s->metadata_requests,
           (unsigned long long)s->create_topic_requests,
           (unsigned long long)s->replicate_requests,
           (unsigned long long)s->error_responses);
    printf("  Throughput     : produced=%llu msgs (%.2f MB), fetched=%llu msgs (%.2f MB)\n",
           (unsigned long long)s->messages_produced, (double)s->bytes_produced / (1024.0 * 1024.0),
           (unsigned long long)s->messages_fetched, (double)s->bytes_fetched / (1024.0 * 1024.0));
    printf("  Latency (us)   : min=%llu, avg=%.1f, p50~=%llu, p95~=%llu, p99~=%llu, max=%llu\n",
           (unsigned long long)s->latency_min_us, avg_us,
           (unsigned long long)metrics_percentile_us(s, 50.0),
           (unsigned long long)metrics_percentile_us(s, 95.0),
           (unsigned long long)metrics_percentile_us(s, 99.0),
           (unsigned long long)s->latency_max_us);
}
