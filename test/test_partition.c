#include "partition.h"
#include "test_framework.h"

#include <stdio.h>
#include <string.h>

static void test_append_read_and_sparse_index(void) {
    const char *dir = "test_part_dir_1";
    sk_remove_tree(dir);

    PartitionConfig cfg = partition_default_config();
    cfg.max_segment_bytes = 256;       /* Force multiple segments */
    cfg.index_interval_bytes = 64;     /* Force multiple index entries per segment */
    cfg.fsync_on_append = 0;

    Partition *p = partition_create(0, 1, NULL, 0, dir, &cfg);
    ASSERT_TRUE(p != NULL);

    for (int i = 0; i < 40; ++i) {
        char msg[48];
        int n = snprintf(msg, sizeof(msg), "message-payload-%03d", i);
        int64_t off = partition_append(p, (const uint8_t *)msg, (uint32_t)n);
        ASSERT_EQ(off, i);
    }

    ASSERT_EQ(partition_next_offset(p), 40);
    ASSERT_TRUE(partition_segment_count(p) > 3);

    /* Read from middle offset crossing segment boundaries */
    FetchMessage *msgs = NULL;
    uint32_t count = 0;
    ASSERT_EQ(partition_read(p, 17, 1024 * 1024, &msgs, &count), 0);
    ASSERT_EQ(count, 23);
    for (uint32_t i = 0; i < count; ++i) {
        char expected[48];
        int n = snprintf(expected, sizeof(expected), "message-payload-%03u", 17 + i);
        ASSERT_EQ(msgs[i].offset, (int64_t)(17 + i));
        ASSERT_EQ(msgs[i].length, (uint32_t)n);
        ASSERT_EQ(memcmp(msgs[i].data, expected, (size_t)n), 0);
    }
    partition_free_messages(msgs, count);

    /* Read with max_bytes limit */
    ASSERT_EQ(partition_read(p, 0, 50, &msgs, &count), 0);
    ASSERT_TRUE(count >= 1 && count <= 3);
    partition_free_messages(msgs, count);

    partition_destroy(p);
    sk_remove_tree(dir);
}

static void test_recovery_and_torn_tail(void) {
    const char *dir = "test_part_dir_2";
    sk_remove_tree(dir);

    PartitionConfig cfg = partition_default_config();
    cfg.max_segment_bytes = 200;
    cfg.index_interval_bytes = 32;
    cfg.fsync_on_append = 0;

    Partition *p = partition_create(0, 1, NULL, 0, dir, &cfg);
    ASSERT_TRUE(p != NULL);
    for (int i = 0; i < 15; ++i) {
        char msg[32];
        int n = snprintf(msg, sizeof(msg), "rec-%02d", i);
        ASSERT_EQ(partition_append(p, (const uint8_t *)msg, (uint32_t)n), i);
    }
    size_t segs = partition_segment_count(p);
    char last_log[512];
    snprintf(last_log, sizeof(last_log), "%s", p->segments[segs - 1].log_path);
    partition_destroy(p);

    /* Simulate a torn write at the end of the active log segment */
    FILE *f = fopen(last_log, "ab");
    ASSERT_TRUE(f != NULL);
    const char garbage[] = "TORN_WRITE_BYTES";
    fwrite(garbage, 1, sizeof(garbage), f);
    fclose(f);

    /* Reopen partition and verify recovery */
    Partition *reopened = partition_create(0, 1, NULL, 0, dir, &cfg);
    ASSERT_TRUE(reopened != NULL);
    ASSERT_EQ(partition_next_offset(reopened), 15);
    ASSERT_EQ(partition_segment_count(reopened), segs);

    FetchMessage *msgs = NULL;
    uint32_t count = 0;
    ASSERT_EQ(partition_read(reopened, 0, 1024 * 1024, &msgs, &count), 0);
    ASSERT_EQ(count, 15);
    partition_free_messages(msgs, count);

    /* Appending after recovery continues cleanly at offset 15 */
    ASSERT_EQ(partition_append(reopened, (const uint8_t *)"after-crash", 11), 15);

    partition_destroy(reopened);
    sk_remove_tree(dir);
}

static void test_replication_idempotency(void) {
    const char *dir = "test_part_dir_3";
    sk_remove_tree(dir);
    PartitionConfig cfg = partition_default_config();
    cfg.fsync_on_append = 0;

    Partition *p = partition_create(0, 1, NULL, 0, dir, &cfg);
    ASSERT_TRUE(p != NULL);
    ASSERT_EQ(partition_append_at(p, 0, (const uint8_t *)"r0", 2), 0);
    ASSERT_EQ(partition_append_at(p, 1, (const uint8_t *)"r1", 2), 1);
    /* Duplicate offset 0 must be idempotent */
    ASSERT_EQ(partition_append_at(p, 0, (const uint8_t *)"r0", 2), 0);
    ASSERT_EQ(partition_next_offset(p), 2);

    partition_destroy(p);
    sk_remove_tree(dir);
}

static void test_partition_retention_ttl_and_size(void) {
    /* 1. Size-based retention: keep total bytes <= retention_bytes (plus active segment) */
    const char *dir1 = "test_ret_size_dir";
    sk_remove_tree(dir1);
    PartitionConfig cfg = partition_default_config();
    cfg.max_segment_bytes = 200;
    cfg.retention_bytes = 400;
    cfg.fsync_on_append = 0;

    Partition *p = partition_create(0, 1, NULL, 0, dir1, &cfg);
    ASSERT_TRUE(p != NULL);
    for (int i = 0; i < 30; ++i) {
        char msg[40];
        int n = snprintf(msg, sizeof(msg), "size-ret-%03d", i);
        ASSERT_EQ(partition_append(p, (const uint8_t *)msg, (uint32_t)n), i);
    }
    ASSERT_TRUE(partition_base_offset(p) > 0);
    ASSERT_TRUE(partition_total_bytes(p) <= 600);

    FetchMessage *msgs = NULL;
    uint32_t cnt = 0;
    uint64_t base = partition_base_offset(p);
    ASSERT_EQ(partition_read(p, base, 65536, &msgs, &cnt), 0);
    ASSERT_EQ(cnt, (uint32_t)(30 - base));
    partition_free_messages(msgs, cnt);
    partition_destroy(p);
    sk_remove_tree(dir1);

    /* 2. Time-based TTL retention: expired retired segments deleted, active segment preserved */
    const char *dir2 = "test_ret_ttl_dir";
    sk_remove_tree(dir2);
    PartitionConfig tcfg = partition_default_config();
    tcfg.max_segment_bytes = 150;
    tcfg.retention_ms = 80;
    tcfg.fsync_on_append = 0;

    Partition *tp = partition_create(0, 1, NULL, 0, dir2, &tcfg);
    ASSERT_TRUE(tp != NULL);
    for (int i = 0; i < 12; ++i) {
        char msg[32];
        int n = snprintf(msg, sizeof(msg), "ttl-old-%02d", i);
        ASSERT_EQ(partition_append(tp, (const uint8_t *)msg, (uint32_t)n), i);
    }
    size_t segs_before = partition_segment_count(tp);
    ASSERT_TRUE(segs_before >= 3);

    sk_sleep_ms(120);
    int deleted = partition_enforce_retention(tp);
    ASSERT_EQ(deleted, (int)(segs_before - 1));
    ASSERT_EQ(partition_segment_count(tp), 1);

    partition_destroy(tp);
    sk_remove_tree(dir2);
}

int main(void) {
    RUN_TEST(test_append_read_and_sparse_index);
    RUN_TEST(test_recovery_and_torn_tail);
    RUN_TEST(test_replication_idempotency);
    RUN_TEST(test_partition_retention_ttl_and_size);
    TEST_SUMMARY();
}
