#include "partition.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* On-disk log record header: [8B offset][4B length][4B crc32] = 16 bytes */
#define LOG_REC_HDR_SIZE 16U
/* On-disk sparse index entry: [8B offset][8B file_position] = 16 bytes */
#define INDEX_ENTRY_SIZE 16U

static void put_be32(uint8_t *p, uint32_t v) {
    p[0] = (uint8_t)(v >> 24);
    p[1] = (uint8_t)(v >> 16);
    p[2] = (uint8_t)(v >> 8);
    p[3] = (uint8_t)v;
}

static void put_be64(uint8_t *p, uint64_t v) {
    for (int i = 7; i >= 0; --i) {
        p[i] = (uint8_t)v;
        v >>= 8;
    }
}

static uint32_t get_be32(const uint8_t *p) {
    return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) | ((uint32_t)p[2] << 8) | p[3];
}

static uint64_t get_be64(const uint8_t *p) {
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) v = (v << 8) | p[i];
    return v;
}

PartitionConfig partition_default_config(void) {
    PartitionConfig cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.max_segment_bytes = SK_DEFAULT_SEGMENT_BYTES;
    cfg.index_interval_bytes = SK_DEFAULT_INDEX_INTERVAL_BYTES;
    cfg.fsync_on_append = 1;
    return cfg;
}

static void format_segment_paths(const char *base_dir, uint64_t base_offset,
                                 char *log_path, size_t log_cap,
                                 char *idx_path, size_t idx_cap) {
    snprintf(log_path, log_cap, "%s/%020llu.log", base_dir, (unsigned long long)base_offset);
    snprintf(idx_path, idx_cap, "%s/%020llu.index", base_dir, (unsigned long long)base_offset);
}

static int cmp_segment_by_offset(const void *a, const void *b) {
    const PartitionSegment *sa = (const PartitionSegment *)a;
    const PartitionSegment *sb = (const PartitionSegment *)b;
    if (sa->base_offset < sb->base_offset) return -1;
    if (sa->base_offset > sb->base_offset) return 1;
    return 0;
}

typedef struct {
    Partition *p;
} DirScanCtx;

static int parse_log_filename(const char *name, uint64_t *out_base) {
    size_t len = strlen(name);
    if (len != 24 || strcmp(name + 20, ".log") != 0) return 0;
    uint64_t val = 0;
    for (size_t i = 0; i < 20; ++i) {
        if (name[i] < '0' || name[i] > '9') return 0;
        val = val * 10 + (uint64_t)(name[i] - '0');
    }
    *out_base = val;
    return 1;
}

static int add_segment_entry(Partition *p, uint64_t base_offset) {
    if (p->segment_count == p->segment_capacity) {
        size_t new_cap = p->segment_capacity ? p->segment_capacity * 2 : 8;
        PartitionSegment *arr = (PartitionSegment *)realloc(p->segments, new_cap * sizeof(*arr));
        if (!arr) return -1;
        p->segments = arr;
        p->segment_capacity = new_cap;
    }
    PartitionSegment *seg = &p->segments[p->segment_count++];
    memset(seg, 0, sizeof(*seg));
    seg->base_offset = base_offset;
    seg->last_append_ms = sk_now_ms();
    format_segment_paths(p->base_dir, base_offset,
                         seg->log_path, sizeof(seg->log_path),
                         seg->index_path, sizeof(seg->index_path));
    return 0;
}

static void on_dir_entry(const char *name, void *ctx) {
    DirScanCtx *sc = (DirScanCtx *)ctx;
    uint64_t base = 0;
    if (parse_log_filename(name, &base)) {
        add_segment_entry(sc->p, base);
    }
}

static int close_active_handles(Partition *p) {
    if (p->active_log) {
        fflush(p->active_log);
        sk_fsync_file(p->active_log);
        fclose(p->active_log);
        p->active_log = NULL;
    }
    if (p->active_index) {
        fflush(p->active_index);
        sk_fsync_file(p->active_index);
        fclose(p->active_index);
        p->active_index = NULL;
    }
    return 0;
}

static int open_active_segment(Partition *p, PartitionSegment *seg) {
    close_active_handles(p);
    p->active_log = fopen(seg->log_path, "ab+");
    if (!p->active_log) return -1;
    p->active_index = fopen(seg->index_path, "ab+");
    if (!p->active_index) {
        fclose(p->active_log);
        p->active_log = NULL;
        return -1;
    }
    sk_file_size(p->active_log, &seg->log_bytes);
    sk_file_size(p->active_index, &seg->index_bytes);
    return 0;
}

static void offload_cold_segments_locked(Partition *p) {
    if (!p->config.tiered_storage || p->config.local_retention_segments == 0) return;
    if (p->segment_count <= p->config.local_retention_segments) return;

    const char *ns = p->config.tier_namespace[0] ? p->config.tier_namespace : "default";
    size_t keep_from = p->segment_count - p->config.local_retention_segments;

    for (size_t i = 0; i < keep_from; ++i) {
        PartitionSegment *seg = &p->segments[i];
        if (seg->tiered) continue;

        char log_name[64], idx_name[64];
        snprintf(log_name, sizeof(log_name), "%020llu.log", (unsigned long long)seg->base_offset);
        snprintf(idx_name, sizeof(idx_name), "%020llu.index", (unsigned long long)seg->base_offset);

        if (tiered_storage_put_file(p->config.tiered_storage, ns, log_name, seg->log_path) == 0 &&
            tiered_storage_put_file(p->config.tiered_storage, ns, idx_name, seg->index_path) == 0) {
            char local_log[512], local_idx[512];
            strncpy(local_log, seg->log_path, sizeof(local_log) - 1);
            local_log[sizeof(local_log) - 1] = '\0';
            strncpy(local_idx, seg->index_path, sizeof(local_idx) - 1);
            local_idx[sizeof(local_idx) - 1] = '\0';

            tiered_storage_format_path(p->config.tiered_storage, ns, log_name, seg->log_path, sizeof(seg->log_path));
            tiered_storage_format_path(p->config.tiered_storage, ns, idx_name, seg->index_path, sizeof(seg->index_path));
            seg->tiered = 1;
            remove(local_log);
            remove(local_idx);
        }
    }
}

static int enforce_retention_locked(Partition *p) {
    if (!p || p->segment_count <= 1) return 0;
    if (p->config.retention_ms == 0 && p->config.retention_bytes == 0) return 0;

    uint64_t now_ms = sk_now_ms();
    uint64_t total_bytes = 0;
    for (size_t i = 0; i < p->segment_count; ++i) {
        total_bytes += p->segments[i].log_bytes;
    }

    int deleted = 0;
    while (p->segment_count > 1) {
        PartitionSegment *oldest = &p->segments[0];
        int expired_ttl = (p->config.retention_ms > 0 &&
                           (now_ms - oldest->last_append_ms) >= p->config.retention_ms);
        int over_size = (p->config.retention_bytes > 0 && total_bytes > p->config.retention_bytes);
        if (!expired_ttl && !over_size) break;

        remove(oldest->log_path);
        remove(oldest->index_path);
        total_bytes -= oldest->log_bytes;
        memmove(&p->segments[0], &p->segments[1], (p->segment_count - 1) * sizeof(PartitionSegment));
        p->segment_count--;
        deleted++;
    }
    return deleted;
}

static int create_new_segment(Partition *p, uint64_t base_offset) {
    if (add_segment_entry(p, base_offset) != 0) return -1;
    PartitionSegment *seg = &p->segments[p->segment_count - 1];
    int rc = open_active_segment(p, seg);
    if (rc == 0) {
        enforce_retention_locked(p);
        offload_cold_segments_locked(p);
    }
    return rc;
}

/* Scans a segment's log file to recover exact next_offset and valid byte length. */
static uint64_t scan_segment_records(const PartitionSegment *seg, uint64_t *out_valid_bytes) {
    FILE *f = fopen(seg->log_path, "rb");
    if (!f) {
        if (out_valid_bytes) *out_valid_bytes = 0;
        return seg->base_offset;
    }
    uint64_t file_len = 0;
    if (sk_file_size(f, &file_len) != 0) {
        fclose(f);
        if (out_valid_bytes) *out_valid_bytes = 0;
        return seg->base_offset;
    }

    uint64_t pos = 0;
    uint64_t next_off = seg->base_offset;
    uint8_t hdr[LOG_REC_HDR_SIZE];

    while (pos + LOG_REC_HDR_SIZE <= file_len) {
        if (sk_pread_file(f, pos, hdr, LOG_REC_HDR_SIZE) != 0) break;
        uint64_t rec_off = get_be64(hdr);
        uint32_t rec_len = get_be32(hdr + 8);
        uint32_t rec_crc = get_be32(hdr + 12);
        if (pos + LOG_REC_HDR_SIZE + rec_len > file_len) break;

        if (rec_len > 0) {
            uint8_t *payload = (uint8_t *)malloc(rec_len);
            if (!payload) break;
            if (sk_pread_file(f, pos + LOG_REC_HDR_SIZE, payload, rec_len) != 0) {
                free(payload);
                break;
            }
            uint32_t actual_crc = sk_crc32(payload, rec_len);
            free(payload);
            if (actual_crc != rec_crc) break;
        } else if (sk_crc32("", 0) != rec_crc) {
            break;
        }

        pos += LOG_REC_HDR_SIZE + rec_len;
        next_off = rec_off + 1;
    }

    fclose(f);
    if (out_valid_bytes) *out_valid_bytes = pos;
    return next_off;
}

static int initialize_partition(Partition *p) {
    if (sk_mkdir_p(p->base_dir) != 0) return -1;

    DirScanCtx ctx = {p};
    sk_list_dir(p->base_dir, on_dir_entry, &ctx);

    if (p->segment_count == 0) {
        p->next_offset = 0;
        return create_new_segment(p, 0);
    }

    qsort(p->segments, p->segment_count, sizeof(PartitionSegment), cmp_segment_by_offset);

    for (size_t i = 0; i < p->segment_count; ++i) {
        FILE *lf = fopen(p->segments[i].log_path, "rb");
        if (lf) {
            sk_file_size(lf, &p->segments[i].log_bytes);
            fclose(lf);
        }
        FILE *ix = fopen(p->segments[i].index_path, "rb");
        if (ix) {
            sk_file_size(ix, &p->segments[i].index_bytes);
            fclose(ix);
        }
    }

    PartitionSegment *last = &p->segments[p->segment_count - 1];
    uint64_t valid_bytes = 0;
    p->next_offset = scan_segment_records(last, &valid_bytes);
    last->log_bytes = valid_bytes;
    return open_active_segment(p, last);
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
        if (!p->followers) {
            partition_destroy(p);
            return NULL;
        }
        memcpy(p->followers, followers, follower_count * sizeof(int32_t));
        p->follower_count = follower_count;
    }

    if (initialize_partition(p) != 0) {
        partition_destroy(p);
        return NULL;
    }
    return p;
}

void partition_destroy(Partition *p) {
    if (!p) return;
    close_active_handles(p);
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
        if (!new_f) {
            sk_rwlock_wrunlock(&p->lock);
            return -1;
        }
        memcpy(new_f, followers, follower_count * sizeof(int32_t));
    }
    free(p->followers);
    p->followers = new_f;
    p->follower_count = new_f ? follower_count : 0;
    p->leader = leader;
    sk_rwlock_wrunlock(&p->lock);
    return 0;
}

static int append_locked(Partition *p, uint64_t offset, const uint8_t *data, uint32_t len) {
    PartitionSegment *active = &p->segments[p->segment_count - 1];
    uint64_t rec_size = LOG_REC_HDR_SIZE + (uint64_t)len;

    if (active->log_bytes > 0 && active->log_bytes + rec_size > p->config.max_segment_bytes) {
        if (create_new_segment(p, offset) != 0) return -1;
        active = &p->segments[p->segment_count - 1];
    }

    uint64_t rec_pos = active->log_bytes;
    uint8_t hdr[LOG_REC_HDR_SIZE];
    put_be64(hdr, offset);
    put_be32(hdr + 8, len);
    put_be32(hdr + 12, sk_crc32(data ? data : (const uint8_t *)"", len));

    if (fwrite(hdr, 1, LOG_REC_HDR_SIZE, p->active_log) != LOG_REC_HDR_SIZE) return -1;
    if (len > 0 && fwrite(data, 1, len, p->active_log) != len) return -1;
    if (p->config.fsync_on_append) sk_fsync_file(p->active_log);
    else fflush(p->active_log);

    active->log_bytes += rec_size;
    active->last_append_ms = sk_now_ms();

    /* Sparse index: always index first record of segment or every index_interval_bytes. */
    if (active->index_bytes == 0 || (rec_pos - active->last_indexed_pos) >= p->config.index_interval_bytes) {
        uint8_t idx_entry[INDEX_ENTRY_SIZE];
        put_be64(idx_entry, offset);
        put_be64(idx_entry + 8, rec_pos);
        if (fwrite(idx_entry, 1, INDEX_ENTRY_SIZE, p->active_index) == INDEX_ENTRY_SIZE) {
            if (p->config.fsync_on_append) sk_fsync_file(p->active_index);
            else fflush(p->active_index);
            active->index_bytes += INDEX_ENTRY_SIZE;
            active->last_indexed_pos = rec_pos;
        }
    }

    p->next_offset = offset + 1;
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
    if (expected_offset < p->next_offset) {
        /* Idempotent: already replicated */
        sk_rwlock_wrunlock(&p->lock);
        return (int64_t)expected_offset;
    }
    int rc = append_locked(p, expected_offset, data, len);
    sk_rwlock_wrunlock(&p->lock);
    return rc == 0 ? (int64_t)expected_offset : -1;
}

/* O(log S) binary search for segment containing target_offset. */
static size_t find_segment_index(const Partition *p, uint64_t target_offset) {
    size_t lo = 0;
    size_t hi = p->segment_count;
    while (lo + 1 < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (p->segments[mid].base_offset <= target_offset) {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    return lo;
}

/* O(log I) binary search in sparse .index file for closest file position <= target_offset. */
static uint64_t find_position_in_index(const PartitionSegment *seg, uint64_t target_offset) {
    if (seg->index_bytes < INDEX_ENTRY_SIZE) return 0;
    FILE *ix = fopen(seg->index_path, "rb");
    if (!ix) return 0;

    uint64_t count = seg->index_bytes / INDEX_ENTRY_SIZE;
    uint64_t lo = 0, hi = count;
    uint64_t best_pos = 0;

    while (lo < hi) {
        uint64_t mid = lo + (hi - lo) / 2;
        uint8_t entry[INDEX_ENTRY_SIZE];
        if (sk_pread_file(ix, mid * INDEX_ENTRY_SIZE, entry, INDEX_ENTRY_SIZE) != 0) break;
        uint64_t idx_off = get_be64(entry);
        uint64_t idx_pos = get_be64(entry + 8);
        if (idx_off <= target_offset) {
            best_pos = idx_pos;
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }

    fclose(ix);
    return best_pos;
}

int partition_read(Partition *p, uint64_t offset, uint32_t max_bytes,
                   FetchMessage **out_msgs, uint32_t *out_count) {
    if (!p || !out_msgs || !out_count) return -1;
    *out_msgs = NULL;
    *out_count = 0;

    sk_rwlock_rdlock(&p->lock);
    if (p->segment_count == 0 || offset >= p->next_offset) {
        sk_rwlock_rdunlock(&p->lock);
        return 0;
    }

    size_t seg_idx = find_segment_index(p, offset);
    uint32_t bytes_read = 0;
    uint32_t count = 0;
    uint32_t cap = 0;
    FetchMessage *msgs = NULL;

    for (size_t s = seg_idx; s < p->segment_count; ++s) {
        const PartitionSegment *seg = &p->segments[s];
        uint64_t start_pos = (s == seg_idx) ? find_position_in_index(seg, offset) : 0;

        FILE *lf = fopen(seg->log_path, "rb");
        if (!lf) break;

        uint64_t pos = start_pos;
        uint8_t hdr[LOG_REC_HDR_SIZE];

        while (pos + LOG_REC_HDR_SIZE <= seg->log_bytes) {
            if (sk_pread_file(lf, pos, hdr, LOG_REC_HDR_SIZE) != 0) break;
            uint64_t rec_off = get_be64(hdr);
            uint32_t rec_len = get_be32(hdr + 8);
            uint32_t rec_crc = get_be32(hdr + 12);

            if (pos + LOG_REC_HDR_SIZE + rec_len > seg->log_bytes) break;
            pos += LOG_REC_HDR_SIZE;

            if (rec_off < offset) {
                pos += rec_len;
                continue;
            }

            if (max_bytes > 0 && count > 0 && bytes_read + rec_len > max_bytes) {
                fclose(lf);
                goto done;
            }

            uint8_t *buf = rec_len > 0 ? (uint8_t *)malloc(rec_len) : NULL;
            if (rec_len > 0 && !buf) {
                fclose(lf);
                partition_free_messages(msgs, count);
                sk_rwlock_rdunlock(&p->lock);
                return -1;
            }
            if (rec_len > 0 && sk_pread_file(lf, pos, buf, rec_len) != 0) {
                free(buf);
                fclose(lf);
                break;
            }
            if (sk_crc32(buf ? buf : (const uint8_t *)"", rec_len) != rec_crc) {
                free(buf);
                fclose(lf);
                break;
            }
            pos += rec_len;

            if (count == cap) {
                uint32_t new_cap = cap ? cap * 2 : 16;
                FetchMessage *tmp = (FetchMessage *)realloc(msgs, new_cap * sizeof(*tmp));
                if (!tmp) {
                    free(buf);
                    fclose(lf);
                    partition_free_messages(msgs, count);
                    sk_rwlock_rdunlock(&p->lock);
                    return -1;
                }
                msgs = tmp;
                cap = new_cap;
            }
            msgs[count].offset = (int64_t)rec_off;
            msgs[count].data = buf;
            msgs[count].length = rec_len;
            count++;
            bytes_read += rec_len;

            if (max_bytes > 0 && bytes_read >= max_bytes) {
                fclose(lf);
                goto done;
            }
        }
        fclose(lf);
    }

done:
    sk_rwlock_rdunlock(&p->lock);
    *out_msgs = msgs;
    *out_count = count;
    return 0;
}

typedef struct {
    size_t seg_idx;
    uint64_t rec_offset;
    uint64_t payload_pos;
    uint32_t length;
} FetchSlice;

int partition_sendfile_fetch(Partition *p, uint64_t offset, uint32_t max_bytes, sk_socket_t sock) {
    if (!p) return -1;

    sk_rwlock_rdlock(&p->lock);
    if (p->segment_count == 0 || offset >= p->next_offset) {
        sk_rwlock_rdunlock(&p->lock);
        ProtocolBuffer empty = encodeFetchResponse(NULL, 0, 0, "");
        int rc = proto_send_frame(sock, &empty);
        freeProtocolBuffer(&empty);
        return rc;
    }

    size_t seg_idx = find_segment_index(p, offset);
    uint32_t bytes_planned = 0;
    uint32_t count = 0;
    uint32_t cap = 32;
    FetchSlice stack_slices[32];
    FetchSlice *slices = stack_slices;
    int heap_slices = 0;

    for (size_t s = seg_idx; s < p->segment_count; ++s) {
        const PartitionSegment *seg = &p->segments[s];
        uint64_t pos = (s == seg_idx) ? find_position_in_index(seg, offset) : 0;
        FILE *lf = fopen(seg->log_path, "rb");
        if (!lf) break;

        uint8_t hdr[LOG_REC_HDR_SIZE];
        while (pos + LOG_REC_HDR_SIZE <= seg->log_bytes) {
            if (sk_pread_file(lf, pos, hdr, LOG_REC_HDR_SIZE) != 0) break;
            uint64_t rec_off = get_be64(hdr);
            uint32_t rec_len = get_be32(hdr + 8);
            if (pos + LOG_REC_HDR_SIZE + rec_len > seg->log_bytes) break;
            uint64_t payload_pos = pos + LOG_REC_HDR_SIZE;
            pos = payload_pos + rec_len;

            if (rec_off < offset) continue;
            if (max_bytes > 0 && count > 0 && bytes_planned + rec_len > max_bytes) {
                fclose(lf);
                goto send_slices;
            }

            if (count == cap) {
                uint32_t ncap = cap * 2;
                FetchSlice *arr = (FetchSlice *)malloc((size_t)ncap * sizeof(*arr));
                if (!arr) {
                    fclose(lf);
                    if (heap_slices) free(slices);
                    sk_rwlock_rdunlock(&p->lock);
                    return -1;
                }
                memcpy(arr, slices, count * sizeof(*arr));
                if (heap_slices) free(slices);
                slices = arr;
                heap_slices = 1;
                cap = ncap;
            }
            slices[count].seg_idx = s;
            slices[count].rec_offset = rec_off;
            slices[count].payload_pos = payload_pos;
            slices[count].length = rec_len;
            count++;
            bytes_planned += rec_len;

            if (max_bytes > 0 && bytes_planned >= max_bytes) {
                fclose(lf);
                goto send_slices;
            }
        }
        fclose(lf);
    }

send_slices:;
    uint64_t frame_len = 1ULL + 4ULL + 2ULL + 4ULL;
    for (uint32_t i = 0; i < count; ++i) frame_len += 12ULL + slices[i].length;
    if (frame_len > SK_PROTO_MAX_FRAME) {
        if (heap_slices) free(slices);
        sk_rwlock_rdunlock(&p->lock);
        return -1;
    }

    uint8_t resp_hdr[15];
    put_be32(resp_hdr, (uint32_t)frame_len);
    resp_hdr[4] = SK_MSG_FETCH_RESPONSE;
    put_be32(resp_hdr + 5, 0); /* error_code = 0 */
    resp_hdr[9] = 0;
    resp_hdr[10] = 0; /* error_message = "" */
    put_be32(resp_hdr + 11, count);
    if (sk_send_all(sock, resp_hdr, sizeof(resp_hdr)) != 0) {
        if (heap_slices) free(slices);
        sk_rwlock_rdunlock(&p->lock);
        return -1;
    }

    FILE *cur_file = NULL;
    size_t cur_seg = SIZE_MAX;
    int rc = 0;
    for (uint32_t i = 0; i < count; ++i) {
        if (slices[i].seg_idx != cur_seg) {
            if (cur_file) fclose(cur_file);
            cur_seg = slices[i].seg_idx;
            cur_file = fopen(p->segments[cur_seg].log_path, "rb");
            if (!cur_file) {
                rc = -1;
                break;
            }
        }
        uint8_t rec_meta[12];
        put_be64(rec_meta, slices[i].rec_offset);
        put_be32(rec_meta + 8, slices[i].length);
        if (sk_send_all(sock, rec_meta, sizeof(rec_meta)) != 0 ||
            (slices[i].length > 0 &&
             sk_sendfile(sock, cur_file, slices[i].payload_pos, slices[i].length) != 0)) {
            rc = -1;
            break;
        }
    }
    if (cur_file) fclose(cur_file);
    if (heap_slices) free(slices);
    sk_rwlock_rdunlock(&p->lock);
    return rc;
}

void partition_free_messages(FetchMessage *msgs, uint32_t count) {
    if (!msgs) return;
    for (uint32_t i = 0; i < count; ++i) free(msgs[i].data);
    free(msgs);
}

int partition_enforce_retention(Partition *p) {
    if (!p) return 0;
    sk_rwlock_wrlock(&p->lock);
    int deleted = enforce_retention_locked(p);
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
    for (size_t i = 0; i < p->segment_count; ++i) {
        if (p->segments[i].tiered) c++;
    }
    sk_rwlock_rdunlock(&p->lock);
    return c;
}
