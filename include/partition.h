#ifndef SIDKAFKA_PARTITION_H
#define SIDKAFKA_PARTITION_H

#include "platform.h"
#include "protocol.h"
#include "tiered_storage.h"
#include <stddef.h>
#include <stdint.h>

#define SK_DEFAULT_SEGMENT_BYTES (1024U * 1024U)
#define SK_DEFAULT_INDEX_INTERVAL_BYTES 4096U

typedef struct {
    uint64_t base_offset;
    uint64_t log_bytes;
    uint64_t index_bytes;
    uint64_t last_indexed_pos;
    uint64_t last_append_ms;
    int tiered;
    char log_path[512];
    char index_path[512];
} PartitionSegment;

typedef struct {
    uint32_t max_segment_bytes;
    uint32_t index_interval_bytes;
    int fsync_on_append;
    uint64_t retention_ms;    /* 0 = unlimited time retention */
    uint64_t retention_bytes; /* 0 = unlimited size retention */
    TieredStorage *tiered_storage;
    uint32_t local_retention_segments; /* 0 = keep all local */
    char tier_namespace[256];
} PartitionConfig;

typedef struct {
    int32_t id;
    int32_t leader;
    int32_t *followers;
    size_t follower_count;
    char base_dir[512];
    uint64_t next_offset;
    PartitionConfig config;
    sk_rwlock_t lock;
    FILE *active_log;
    FILE *active_index;
    PartitionSegment *segments;
    size_t segment_count;
    size_t segment_capacity;
} Partition;

PartitionConfig partition_default_config(void);
Partition *partition_create(int32_t id, int32_t leader, const int32_t *followers, size_t follower_count,
                            const char *base_dir, const PartitionConfig *cfg);
void partition_destroy(Partition *p);

int partition_set_replication(Partition *p, int32_t leader, const int32_t *followers, size_t follower_count);
int64_t partition_append(Partition *p, const uint8_t *data, uint32_t len);
int64_t partition_append_at(Partition *p, uint64_t expected_offset, const uint8_t *data, uint32_t len);
uint32_t partition_append_batch(Partition *p, const uint8_t *const *ptrs, const uint32_t *lens,
                                uint32_t count, int64_t *out_first_offset);
uint32_t partition_append_batch_at(Partition *p, const uint64_t *offs, const uint8_t *const *ptrs,
                                   const uint32_t *lens, uint32_t count);

/* Caller must free returned messages via partition_free_messages(). */
int partition_read(Partition *p, uint64_t offset, uint32_t max_bytes,
                   FetchMessage **out_msgs, uint32_t *out_count);
/* Zero-copy sendfile() fetch directly from .log segment files to socket. */
int partition_sendfile_fetch(Partition *p, uint64_t offset, uint32_t max_bytes, sk_socket_t sock);
void partition_free_messages(FetchMessage *msgs, uint32_t count);

int partition_enforce_retention(Partition *p);
uint64_t partition_next_offset(Partition *p);
uint64_t partition_base_offset(Partition *p);
uint64_t partition_total_bytes(Partition *p);
size_t partition_segment_count(Partition *p);
size_t partition_tiered_segment_count(Partition *p);

#endif /* SIDKAFKA_PARTITION_H */
