#include "partition_internal.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void format_segment_paths(const char *base_dir, uint64_t base_offset,
                                 char *log_path, size_t log_cap,
                                 char *idx_path, size_t idx_cap) {
    snprintf(log_path, log_cap, "%s/%020llu.log", base_dir, (unsigned long long)base_offset);
    snprintf(idx_path, idx_cap, "%s/%020llu.index", base_dir, (unsigned long long)base_offset);
}

static int cmp_segment_by_offset(const void *a, const void *b) {
    const PartitionSegment *sa = (const PartitionSegment *)a;
    const PartitionSegment *sb = (const PartitionSegment *)b;
    return (sa->base_offset > sb->base_offset) - (sa->base_offset < sb->base_offset);
}

static int parse_log_filename(const char *name, uint64_t *out_base) {
    if (strlen(name) != 24 || strcmp(name + 20, ".log") != 0) return 0;
    uint64_t val = 0;
    for (size_t i = 0; i < 20; ++i) {
        if (name[i] < '0' || name[i] > '9') return 0;
        val = val * 10 + (uint64_t)(name[i] - '0');
    }
    *out_base = val;
    return 1;
}

static void on_dir_entry(const char *name, void *ctx) {
    Partition *p = (Partition *)ctx;
    uint64_t base = 0;
    if (!parse_log_filename(name, &base)) return;
    if (p->segment_count == p->segment_capacity) {
        size_t new_cap = p->segment_capacity ? p->segment_capacity * 2 : 8;
        PartitionSegment *arr = (PartitionSegment *)realloc(p->segments, new_cap * sizeof(*arr));
        if (!arr) return;
        p->segments = arr;
        p->segment_capacity = new_cap;
    }
    PartitionSegment *seg = &p->segments[p->segment_count++];
    memset(seg, 0, sizeof(*seg));
    seg->base_offset = base;
    seg->last_append_ms = sk_now_ms();
    format_segment_paths(p->base_dir, base, seg->log_path, sizeof(seg->log_path), seg->index_path, sizeof(seg->index_path));
}

int part_close_active_handles(Partition *p) {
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

int part_open_active_segment(Partition *p, PartitionSegment *seg) {
    part_close_active_handles(p);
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
            strncpy(local_log, seg->log_path, sizeof(local_log) - 1); local_log[sizeof(local_log) - 1] = '\0';
            strncpy(local_idx, seg->index_path, sizeof(local_idx) - 1); local_idx[sizeof(local_idx) - 1] = '\0';
            tiered_storage_format_path(p->config.tiered_storage, ns, log_name, seg->log_path, sizeof(seg->log_path));
            tiered_storage_format_path(p->config.tiered_storage, ns, idx_name, seg->index_path, sizeof(seg->index_path));
            seg->tiered = 1;
            remove(local_log);
            remove(local_idx);
        }
    }
}

int part_enforce_retention_locked(Partition *p) {
    if (!p || p->segment_count <= 1) return 0;
    if (p->config.retention_ms == 0 && p->config.retention_bytes == 0) return 0;

    uint64_t now_ms = sk_now_ms(), total_bytes = 0;
    for (size_t i = 0; i < p->segment_count; ++i) total_bytes += p->segments[i].log_bytes;

    int deleted = 0;
    while (p->segment_count > 1) {
        PartitionSegment *oldest = &p->segments[0];
        int expired_ttl = (p->config.retention_ms > 0 && (now_ms - oldest->last_append_ms) >= p->config.retention_ms);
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

int part_create_new_segment(Partition *p, uint64_t base_offset) {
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
    format_segment_paths(p->base_dir, base_offset, seg->log_path, sizeof(seg->log_path), seg->index_path, sizeof(seg->index_path));

    int rc = part_open_active_segment(p, seg);
    if (rc == 0) {
        part_enforce_retention_locked(p);
        offload_cold_segments_locked(p);
    }
    return rc;
}

static uint64_t scan_segment_records(const PartitionSegment *seg, uint64_t *out_valid_bytes) {
    FILE *f = fopen(seg->log_path, "rb");
    uint64_t file_len = 0, pos = 0, next_off = seg->base_offset;
    if (!f || sk_file_size(f, &file_len) != 0) {
        if (f) fclose(f);
        if (out_valid_bytes) *out_valid_bytes = 0;
        return seg->base_offset;
    }
    uint8_t hdr[LOG_REC_HDR_SIZE];
    while (pos + LOG_REC_HDR_SIZE <= file_len) {
        if (sk_pread_file(f, pos, hdr, LOG_REC_HDR_SIZE) != 0) break;
        uint64_t rec_off = part_get_be64(hdr);
        uint32_t rec_len = part_get_be32(hdr + 8);
        uint32_t rec_crc = part_get_be32(hdr + 12);
        if (pos + LOG_REC_HDR_SIZE + rec_len > file_len) break;
        if (rec_len > 0) {
            uint8_t *payload = (uint8_t *)malloc(rec_len);
            if (!payload || sk_pread_file(f, pos + LOG_REC_HDR_SIZE, payload, rec_len) != 0) { free(payload); break; }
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

int part_initialize_partition(Partition *p) {
    if (sk_mkdir_p(p->base_dir) != 0) return -1;
    sk_list_dir(p->base_dir, on_dir_entry, p);
    if (p->segment_count == 0) {
        p->next_offset = 0;
        return part_create_new_segment(p, 0);
    }
    qsort(p->segments, p->segment_count, sizeof(PartitionSegment), cmp_segment_by_offset);
    for (size_t i = 0; i < p->segment_count; ++i) {
        FILE *lf = fopen(p->segments[i].log_path, "rb");
        if (lf) { sk_file_size(lf, &p->segments[i].log_bytes); fclose(lf); }
        FILE *ix = fopen(p->segments[i].index_path, "rb");
        if (ix) { sk_file_size(ix, &p->segments[i].index_bytes); fclose(ix); }
    }
    PartitionSegment *last = &p->segments[p->segment_count - 1];
    uint64_t valid_bytes = 0;
    p->next_offset = scan_segment_records(last, &valid_bytes);
    last->log_bytes = valid_bytes;
    return part_open_active_segment(p, last);
}
