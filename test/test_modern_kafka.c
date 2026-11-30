#include "broker.h"
#include "client.h"
#include "partition.h"
#include "streams.h"
#include "tiered_storage.h"
#include "test_framework.h"

#include <stdio.h>
#include <string.h>

static int count_kraft_controllers(SimpleKafkaBroker **brokers, int n) {
    int c = 0;
    for (int i = 0; i < n; ++i) {
        if (brokers[i] && broker_is_running(brokers[i]) && broker_is_controller(brokers[i])) c++;
    }
    return c;
}

static int find_kraft_controller_idx(SimpleKafkaBroker **brokers, int n) {
    for (int i = 0; i < n; ++i) {
        if (brokers[i] && broker_is_running(brokers[i]) && broker_is_controller(brokers[i])) return i;
    }
    return -1;
}

static void test_tiered_storage_offload_and_transparent_read(void) {
    const char *hot_dir = "test_tier_hot";
    const char *cold_dir = "test_tier_cold";
    sk_remove_tree(hot_dir);
    sk_remove_tree(cold_dir);

    TieredStorage *ts = tiered_storage_create(cold_dir);
    ASSERT_TRUE(ts != NULL);

    PartitionConfig cfg = partition_default_config();
    cfg.max_segment_bytes = 200;
    cfg.index_interval_bytes = 64;
    cfg.fsync_on_append = 0;
    cfg.tiered_storage = ts;
    cfg.local_retention_segments = 2;
    snprintf(cfg.tier_namespace, sizeof(cfg.tier_namespace), "orders-0");

    Partition *p = partition_create(0, 1, NULL, 0, hot_dir, &cfg);
    ASSERT_TRUE(p != NULL);

    for (int i = 0; i < 40; ++i) {
        char msg[48];
        int n = snprintf(msg, sizeof(msg), "tiered-msg-%03d", i);
        ASSERT_EQ(partition_append(p, (const uint8_t *)msg, (uint32_t)n), i);
    }

    size_t total_segs = partition_segment_count(p);
    size_t tiered_segs = partition_tiered_segment_count(p);
    ASSERT_TRUE(total_segs >= 4);
    ASSERT_EQ(tiered_segs, total_segs - 2);

    /* Confirm segment 0 was removed from hot disk and exists in cold object store */
    char hot_seg0[512], cold_seg0[512];
    snprintf(hot_seg0, sizeof(hot_seg0), "%s/%020llu.log", hot_dir, 0ULL);
    tiered_storage_format_path(ts, "orders-0", "00000000000000000000.log", cold_seg0, sizeof(cold_seg0));
    FILE *hf = fopen(hot_seg0, "rb");
    ASSERT_TRUE(hf == NULL);
    FILE *cf = fopen(cold_seg0, "rb");
    ASSERT_TRUE(cf != NULL);
    fclose(cf);

    /* Transparent replay across both tiered and local segments */
    FetchMessage *msgs = NULL;
    uint32_t count = 0;
    ASSERT_EQ(partition_read(p, 0, 1024 * 1024, &msgs, &count), 0);
    ASSERT_EQ(count, 40);
    for (uint32_t i = 0; i < count; ++i) {
        char expected[48];
        int n = snprintf(expected, sizeof(expected), "tiered-msg-%03u", i);
        ASSERT_EQ(msgs[i].offset, (int64_t)i);
        ASSERT_EQ(msgs[i].length, (uint32_t)n);
        ASSERT_EQ(memcmp(msgs[i].data, expected, (size_t)n), 0);
    }
    partition_free_messages(msgs, count);

    partition_destroy(p);
    tiered_storage_destroy(ts);
    sk_remove_tree(hot_dir);
    sk_remove_tree(cold_dir);
}

static void test_kraft_cluster_without_zookeeper(void) {
    const char *data_root = "test_kraft_data";
    sk_remove_tree(data_root);

    SimpleKafkaBroker *brokers[3] = {NULL, NULL, NULL};
    KRaftPeer peers[3];

    /* Bind ephemeral ports first so all brokers know the full Raft quorum */
    for (int i = 0; i < 3; ++i) {
        char dir[128];
        snprintf(dir, sizeof(dir), "%s/broker-%d", data_root, i + 1);
        BrokerConfig cfg = broker_kraft_config(i + 1, "127.0.0.1", 0, NULL, 0, dir);
        cfg.partition_config.fsync_on_append = 0;
        brokers[i] = broker_create(&cfg);
        ASSERT_TRUE(brokers[i] != NULL);
        ASSERT_EQ(broker_bind(brokers[i]), 0);
        peers[i].id = i + 1;
        snprintf(peers[i].host, sizeof(peers[i].host), "127.0.0.1");
        peers[i].port = broker_port(brokers[i]);
    }

    for (int i = 0; i < 3; ++i) {
        broker_set_kraft_peers(brokers[i], peers, 3);
        ASSERT_EQ(broker_start(brokers[i]), 0);
    }

    /* Wait for KRaft Raft election (no ZooKeeper!) and initial leader heartbeat */
    for (int t = 0; t < 80 && count_kraft_controllers(brokers, 3) != 1; ++t) {
        sk_sleep_ms(25);
    }
    ASSERT_EQ(count_kraft_controllers(brokers, 3), 1);
    sk_sleep_ms(100);

    int ctrl_idx = find_kraft_controller_idx(brokers, 3);
    int follower_idx = (ctrl_idx + 1) % 3;

    /* Create topic via follower broker (forwards to KRaft leader & replicates metadata via Raft) */
    SimpleKafkaClient *client = kafka_client_create("127.0.0.1", broker_port(brokers[follower_idx]));
    ASSERT_EQ(kafka_client_initialize(client), 0);
    ASSERT_EQ(kafka_client_create_topic(client, "kraft-events", 3, 2), 0);
    ASSERT_EQ(kafka_client_partition_count(client, "kraft-events"), 3);

    int64_t off = kafka_client_send(client, "kraft-events", 0, (const uint8_t *)"raft-msg-0", 10);
    ASSERT_EQ(off, 0);

    FetchResult fr = kafka_client_fetch(client, "kraft-events", 0, 0, 65536);
    ASSERT_EQ(fr.error_code, 0);
    ASSERT_EQ(fr.message_count, 1);
    ASSERT_EQ(memcmp(fr.messages[0].data, "raft-msg-0", 10), 0);
    freeFetchResult(&fr);

    BrokerMetricsSnapshot m = broker_get_metrics(brokers[ctrl_idx]);
    ASSERT_TRUE(m.total_requests > 0);

    /* Kill current KRaft leader and verify surviving quorum elects a new leader */
    broker_stop(brokers[ctrl_idx]);
    for (int t = 0; t < 80 && count_kraft_controllers(brokers, 3) != 1; ++t) {
        sk_sleep_ms(25);
    }
    ASSERT_EQ(count_kraft_controllers(brokers, 3), 1);
    int new_ctrl_idx = find_kraft_controller_idx(brokers, 3);
    ASSERT_TRUE(new_ctrl_idx != -1 && new_ctrl_idx != ctrl_idx);

    /* Surviving quorum can still commit new topic metadata via Raft */
    SimpleKafkaClient *c2 = kafka_client_create("127.0.0.1", broker_port(brokers[new_ctrl_idx]));
    ASSERT_EQ(kafka_client_initialize(c2), 0);
    ASSERT_EQ(kafka_client_create_topic(c2, "after-failover", 2, 1), 0);
    ASSERT_EQ(kafka_client_partition_count(c2, "after-failover"), 2);

    kafka_client_destroy(c2);
    kafka_client_destroy(client);
    for (int i = 0; i < 3; ++i) broker_destroy(brokers[i]);
    sk_remove_tree(data_root);
}

static void test_consumer_groups_rebalance_and_offset_commit(void) {
    const char *data_root = "test_cg_data";
    sk_remove_tree(data_root);

    BrokerConfig cfg = broker_kraft_config(1, "127.0.0.1", 0, NULL, 0, data_root);
    cfg.partition_config.fsync_on_append = 0;
    SimpleKafkaBroker *b = broker_create(&cfg);
    ASSERT_EQ(broker_bind(b), 0);
    KRaftPeer self = {1, "127.0.0.1", broker_port(b)};
    broker_set_kraft_peers(b, &self, 1);
    ASSERT_EQ(broker_start(b), 0);
    while (!broker_is_controller(b)) sk_sleep_ms(10);
    uint16_t port = broker_port(b);

    SimpleKafkaClient *admin = kafka_client_create("127.0.0.1", port);
    ASSERT_EQ(kafka_client_initialize(admin), 0);
    ASSERT_EQ(kafka_client_create_topic(admin, "cg-topic", 4, 1), 0);

    SimpleKafkaGroupConsumer *gc1 = kafka_group_consumer_create("127.0.0.1", port, "cg-1", "member-a", "cg-topic");
    ASSERT_EQ(kafka_group_consumer_join(gc1), 0);
    ASSERT_EQ(kafka_group_consumer_assigned_count(gc1), 4);

    SimpleKafkaGroupConsumer *gc2 = kafka_group_consumer_create("127.0.0.1", port, "cg-1", "member-b", "cg-topic");
    ASSERT_EQ(kafka_group_consumer_join(gc2), 0);
    ASSERT_EQ(kafka_group_consumer_join(gc1), 0);
    ASSERT_EQ(kafka_group_consumer_assigned_count(gc1), 2);
    ASSERT_EQ(kafka_group_consumer_assigned_count(gc2), 2);

    for (int p = 0; p < 4; ++p) {
        char msg[16];
        snprintf(msg, sizeof(msg), "cg-%d", p);
        ASSERT_EQ(kafka_client_send(admin, "cg-topic", p, (const uint8_t *)msg, (uint32_t)strlen(msg)), 0);
    }

    FetchResult r1 = kafka_group_consumer_poll(gc1, 65536);
    FetchResult r2 = kafka_group_consumer_poll(gc2, 65536);
    ASSERT_EQ(r1.message_count + r2.message_count, 4);
    ASSERT_EQ(kafka_group_consumer_commit(gc1), 0);
    ASSERT_EQ(kafka_group_consumer_commit(gc2), 0);
    freeFetchResult(&r1);
    freeFetchResult(&r2);

    kafka_group_consumer_destroy(gc1);
    kafka_group_consumer_destroy(gc2);

    /* New member in same group should resume from committed offset 1 (no replay of old msgs) */
    ASSERT_EQ(kafka_client_send(admin, "cg-topic", 0, (const uint8_t *)"cg-0-new", 8), 1);
    SimpleKafkaGroupConsumer *gc3 = kafka_group_consumer_create("127.0.0.1", port, "cg-1", "member-c", "cg-topic");
    ASSERT_EQ(kafka_group_consumer_join(gc3), 0);
    FetchResult r3 = kafka_group_consumer_poll(gc3, 65536);
    ASSERT_EQ(r3.message_count, 1);
    ASSERT_EQ(r3.messages[0].offset, 1);
    freeFetchResult(&r3);

    kafka_group_consumer_destroy(gc3);
    kafka_client_destroy(admin);
    broker_destroy(b);
    sk_remove_tree(data_root);
}

static int filter_vip(const uint8_t *data, uint32_t len, void *ctx) {
    (void)ctx;
    return len >= 4 && memcmp(data, "VIP:", 4) == 0;
}

static int map_prefix(const uint8_t *in_data, uint32_t in_len,
                      uint8_t *out_buf, uint32_t out_cap, uint32_t *out_len, void *ctx) {
    (void)ctx;
    const char *pfx = "PROCESSED|";
    size_t plen = strlen(pfx);
    if (plen + in_len > out_cap) return -1;
    memcpy(out_buf, pfx, plen);
    memcpy(out_buf + plen, in_data, in_len);
    *out_len = (uint32_t)(plen + in_len);
    return 0;
}

static void test_streams_filter_map_to_pipeline(void) {
    const char *data_root = "test_streams_data";
    sk_remove_tree(data_root);

    BrokerConfig cfg = broker_kraft_config(1, "127.0.0.1", 0, NULL, 0, data_root);
    cfg.partition_config.fsync_on_append = 0;
    SimpleKafkaBroker *b = broker_create(&cfg);
    ASSERT_EQ(broker_bind(b), 0);
    KRaftPeer self = {1, "127.0.0.1", broker_port(b)};
    broker_set_kraft_peers(b, &self, 1);
    ASSERT_EQ(broker_start(b), 0);
    while (!broker_is_controller(b)) sk_sleep_ms(10);
    uint16_t port = broker_port(b);

    SimpleKafkaClient *admin = kafka_client_create("127.0.0.1", port);
    ASSERT_EQ(kafka_client_initialize(admin), 0);
    ASSERT_EQ(kafka_client_create_topic(admin, "raw-orders", 2, 1), 0);
    ASSERT_EQ(kafka_client_create_topic(admin, "vip-orders", 2, 1), 0);

    SkStream *stream = sk_stream_create("127.0.0.1", port, "vip-app", "raw-orders");
    sk_stream_filter(stream, filter_vip, NULL);
    sk_stream_map(stream, map_prefix, NULL);
    sk_stream_to(stream, "vip-orders");
    ASSERT_EQ(sk_stream_start(stream), 0);

    ASSERT_EQ(kafka_client_send(admin, "raw-orders", 0, (const uint8_t *)"REG:1", 5), 0);
    ASSERT_EQ(kafka_client_send(admin, "raw-orders", 0, (const uint8_t *)"VIP:apple", 9), 1);
    ASSERT_EQ(kafka_client_send(admin, "raw-orders", 1, (const uint8_t *)"REG:2", 5), 0);
    ASSERT_EQ(kafka_client_send(admin, "raw-orders", 1, (const uint8_t *)"VIP:banana", 10), 1);

    for (int t = 0; t < 80 && sk_stream_processed_count(stream) < 2; ++t) sk_sleep_ms(25);
    ASSERT_EQ(sk_stream_processed_count(stream), 2);

    FetchResult f0 = kafka_client_fetch(admin, "vip-orders", 0, 0, 65536);
    FetchResult f1 = kafka_client_fetch(admin, "vip-orders", 1, 0, 65536);
    ASSERT_EQ(f0.message_count + f1.message_count, 2);
    freeFetchResult(&f0);
    freeFetchResult(&f1);

    sk_stream_destroy(stream);
    kafka_client_destroy(admin);
    broker_destroy(b);
    sk_remove_tree(data_root);
}

static void test_kraft_wal_recovery(void) {
    const char *wal_path = "test_kraft_recovery.wal";
    remove(wal_path);

    KRaftPeer self = {1, "127.0.0.1", 0};
    KRaftNode *k1 = kraft_create(1, &self, 1, NULL, NULL, NULL);
    ASSERT_EQ(kraft_set_wal(k1, wal_path), 0);
    ASSERT_EQ(kraft_start(k1), 0);
    for (int t = 0; t < 40 && kraft_role(k1) != KRAFT_LEADER; ++t) sk_sleep_ms(20);
    ASSERT_EQ(kraft_role(k1), KRAFT_LEADER);
    ASSERT_EQ(kraft_propose(k1, "TOPIC_CREATE|orders|3", 1000), 0);
    ASSERT_EQ(kraft_propose(k1, "PART_STATE|orders|0|leader=1;replicas=1", 1000), 0);
    uint64_t saved_term = kraft_current_term(k1);
    kraft_destroy(k1);

    KRaftNode *k2 = kraft_create(1, &self, 1, NULL, NULL, NULL);
    ASSERT_EQ(kraft_set_wal(k2, wal_path), 0);
    ASSERT_EQ(kraft_current_term(k2), saved_term);
    kraft_destroy(k2);
    remove(wal_path);
}

int main(void) {
    sk_net_init();
    RUN_TEST(test_tiered_storage_offload_and_transparent_read);
    RUN_TEST(test_kraft_cluster_without_zookeeper);
    RUN_TEST(test_consumer_groups_rebalance_and_offset_commit);
    RUN_TEST(test_streams_filter_map_to_pipeline);
    RUN_TEST(test_kraft_wal_recovery);
    sk_net_cleanup();
    TEST_SUMMARY();
}
