#include "partition_internal.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

PartitionConfig partition_default_config(void) {
    PartitionConfig cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.max_segment_bytes = SK_DEFAULT_SEGMENT_BYTES;
    cfg.index_interval_bytes = SK_DEFAULT_INDEX_INTERVAL_BYTES;
    cfg.fsync_on_append = 1;
    return cfg;
}

Partition *partition_create(int32_t id, int32_t leader, const int32_t *followers, size_t follower_count,
                            const char *base_dir, const PartitionConfig *cfg) {
    if (!base_dir || !base_dir[0]) return NULL;
    Partition *p = (Partition *)calloc(1, sizeof(*p));
    if (!p) return NULL;
    p->id = id;
    p->leader = leader;
    strncpy(p->base_dir, base_dir, sizeof(p->base_dir) - 1);
    p->config = cfg ? *cfg : partition_default_config();
    if (p->config.max_segment_bytes == 0) p->config.max_segment_bytes = SK_DEFAULT_SEGMENT_BYTES;
    if (p->config.index_interval_bytes == 0) p->config.index_interval_bytes = SK_DEFAULT_INDEX_INTERVAL_BYTES;
    sk_rwlock_init(&p->lock);

    if (follower_count > 0 && followers) {
        p->followers = (int32_t *)malloc(follower_count * sizeof(int32_t));
        if (!p->followers) { partition_destroy(p); return NULL; }
        memcpy(p->followers, followers, follower_count * sizeof(int32_t));
        p->follower_count = follower_count;
    }
    if (part_initialize_partition(p) != 0) { partition_destroy(p); return NULL; }
    return p;
}

void partition_destroy(Partition *p) {
    if (!p) return;
    part_close_active_handles(p);
    free(p->followers);
    free(p->segments);
    sk_rwlock_destroy(&p->lock);
    free(p);
}

int partition_set_replication(Partition *p, int32_t leader, const int32_t *followers, size_t follower_count) {
    if (!p) return -1;
    sk_rwlock_wrlock(&p->lock);
    int32_t *new_f = NULL;
    if (follower_count > 0 && followers) {
        new_f = (int32_t *)malloc(follower_count * sizeof(int32_t));
        if (!new_f) { sk_rwlock_wrunlock(&p->lock); return -1; }
        memcpy(new_f, followers, follower_count * sizeof(int32_t));
    }
    free(p->followers);
    p->followers = new_f;
    p->follower_count = new_f ? follower_count : 0;
    p->leader = leader;
    sk_rwlock_wrunlock(&p->lock);
    return 0;
}

static int append_noflush_locked(Partition *p, uint64_t offset, const uint8_t *data, uint32_t len, int *out_idx_dirty) {
    PartitionSegment *active = &p->segments[p->segment_count - 1];
    uint64_t rec_size = LOG_REC_HDR_SIZE + (uint64_t)len;
    if (active->log_bytes > 0 && active->log_bytes + rec_size > p->config.max_segment_bytes) {
        if (part_create_new_segment(p, offset) != 0) return -1;
        active = &p->segments[p->segment_count - 1];
    }

    uint64_t rec_pos = active->log_bytes;
    uint8_t hdr[LOG_REC_HDR_SIZE];
    part_put_be64(hdr, offset);
    part_put_be32(hdr + 8, len);
    part_put_be32(hdr + 12, sk_crc32(data ? data : (const uint8_t *)"", len));

    if (fwrite(hdr, 1, LOG_REC_HDR_SIZE, p->active_log) != LOG_REC_HDR_SIZE) return -1;
    if (len > 0 && fwrite(data, 1, len, p->active_log) != len) return -1;

    active->log_bytes += rec_size;
    active->last_append_ms = sk_now_ms();

    if (active->index_bytes == 0 || (rec_pos - active->last_indexed_pos) >= p->config.index_interval_bytes) {
        uint8_t idx_entry[INDEX_ENTRY_SIZE];
        part_put_be64(idx_entry, offset);
        part_put_be64(idx_entry + 8, rec_pos);
        if (fwrite(idx_entry, 1, INDEX_ENTRY_SIZE, p->active_index) == INDEX_ENTRY_SIZE) {
            active->index_bytes += INDEX_ENTRY_SIZE;
            active->last_indexed_pos = rec_pos;
            if (out_idx_dirty) *out_idx_dirty = 1;
        }
    }
    p->next_offset = offset + 1;
    return 0;
}

static void flush_partition_locked(Partition *p, int idx_dirty) {
    if (p->config.fsync_on_append) {
        sk_fsync_file(p->active_log);
        if (idx_dirty) sk_fsync_file(p->active_index);
    } else {
        fflush(p->active_log);
        if (idx_dirty) fflush(p->active_index);
    }
}

static int append_locked(Partition *p, uint64_t offset, const uint8_t *data, uint32_t len) {
    int idx_dirty = 0;
    if (append_noflush_locked(p, offset, data, len, &idx_dirty) != 0) return -1;
    flush_partition_locked(p, idx_dirty);
    return 0;
}

int64_t partition_append(Partition *p, const uint8_t *data, uint32_t len) {
    if (!p || (!data && len > 0)) return -1;
    sk_rwlock_wrlock(&p->lock);
    uint64_t off = p->next_offset;
    int rc = append_locked(p, off, data, len);
    sk_rwlock_wrunlock(&p->lock);
    return rc == 0 ? (int64_t)off : -1;
}

int64_t partition_append_at(Partition *p, uint64_t expected_offset, const uint8_t *data, uint32_t len) {
    if (!p || (!data && len > 0)) return -1;
    sk_rwlock_wrlock(&p->lock);
    if (expected_offset < p->next_offset) { sk_rwlock_wrunlock(&p->lock); return (int64_t)expected_offset; }
    int rc = append_locked(p, expected_offset, data, len);
    sk_rwlock_wrunlock(&p->lock);
    return rc == 0 ? (int64_t)expected_offset : -1;
}

uint32_t partition_append_batch(Partition *p, const uint8_t *const *ptrs, const uint32_t *lens,
                                uint32_t count, int64_t *out_first_offset) {
    if (out_first_offset) *out_first_offset = -1;
    if (!p || !ptrs || !lens || count == 0) return 0;
    sk_rwlock_wrlock(&p->lock);
    uint64_t first = p->next_offset;
    uint32_t done = 0;
    int idx_dirty = 0;
    for (uint32_t i = 0; i < count; ++i) {
        if ((!ptrs[i] && lens[i] > 0) ||
            append_noflush_locked(p, p->next_offset, ptrs[i], lens[i], &idx_dirty) != 0) {
            break;
        }
        done++;
    }
    if (done > 0) {
        flush_partition_locked(p, idx_dirty);
        if (out_first_offset) *out_first_offset = (int64_t)first;
    }
    sk_rwlock_wrunlock(&p->lock);
    return done;
}

uint32_t partition_append_batch_at(Partition *p, const uint64_t *offs, const uint8_t *const *ptrs,
                                   const uint32_t *lens, uint32_t count) {
    if (!p || !offs || !ptrs || !lens || count == 0) return 0;
    sk_rwlock_wrlock(&p->lock);
    uint32_t done = 0;
    int idx_dirty = 0;
    for (uint32_t i = 0; i < count; ++i) {
        if (offs[i] < p->next_offset) { done++; continue; }
        if ((!ptrs[i] && lens[i] > 0) ||
            append_noflush_locked(p, offs[i], ptrs[i], lens[i], &idx_dirty) != 0) {
            break;
        }
        done++;
    }
    if (done > 0) flush_partition_locked(p, idx_dirty);
    sk_rwlock_wrunlock(&p->lock);
    return done;
}

int partition_enforce_retention(Partition *p) {
    if (!p) return 0;
    sk_rwlock_wrlock(&p->lock);
    int deleted = part_enforce_retention_locked(p);
    sk_rwlock_wrunlock(&p->lock);
    return deleted;
}

uint64_t partition_next_offset(Partition *p) {
    if (!p) return 0;
    sk_rwlock_rdlock(&p->lock);
    uint64_t off = p->next_offset;
    sk_rwlock_rdunlock(&p->lock);
    return off;
}

uint64_t partition_base_offset(Partition *p) {
    if (!p) return 0;
    sk_rwlock_rdlock(&p->lock);
    uint64_t base = p->segment_count > 0 ? p->segments[0].base_offset : 0;
    sk_rwlock_rdunlock(&p->lock);
    return base;
}

uint64_t partition_total_bytes(Partition *p) {
    if (!p) return 0;
    sk_rwlock_rdlock(&p->lock);
    uint64_t total = 0;
    for (size_t i = 0; i < p->segment_count; ++i) total += p->segments[i].log_bytes;
    sk_rwlock_rdunlock(&p->lock);
    return total;
}

size_t partition_segment_count(Partition *p) {
    if (!p) return 0;
    sk_rwlock_rdlock(&p->lock);
    size_t c = p->segment_count;
    sk_rwlock_rdunlock(&p->lock);
    return c;
}

size_t partition_tiered_segment_count(Partition *p) {
    if (!p) return 0;
    sk_rwlock_rdlock(&p->lock);
    size_t c = 0;
    for (size_t i = 0; i < p->segment_count; ++i) { if (p->segments[i].tiered) c++; }
    sk_rwlock_rdunlock(&p->lock);
    return c;
}
