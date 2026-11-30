#include "broker.h"
#include "client.h"
#include "partition.h"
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

int main(void) {
    sk_net_init();
    RUN_TEST(test_tiered_storage_offload_and_transparent_read);
    RUN_TEST(test_kraft_cluster_without_zookeeper);
    sk_net_cleanup();
    TEST_SUMMARY();
}
