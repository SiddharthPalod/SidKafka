#include "partition_internal.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static size_t find_segment_index(const Partition *p, uint64_t target_offset) {
    size_t lo = 0, hi = p->segment_count;
    while (lo + 1 < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (p->segments[mid].base_offset <= target_offset) lo = mid;
        else hi = mid;
    }
    return lo;
}

static uint64_t find_position_in_index(const PartitionSegment *seg, uint64_t target_offset) {
    if (seg->index_bytes < INDEX_ENTRY_SIZE) return 0;
    FILE *ix = fopen(seg->index_path, "rb");
    if (!ix) return 0;
    uint64_t count = seg->index_bytes / INDEX_ENTRY_SIZE, lo = 0, hi = count, best_pos = 0;
    while (lo < hi) {
        uint64_t mid = lo + (hi - lo) / 2;
        uint8_t entry[INDEX_ENTRY_SIZE];
        if (sk_pread_file(ix, mid * INDEX_ENTRY_SIZE, entry, INDEX_ENTRY_SIZE) != 0) break;
        if (part_get_be64(entry) <= target_offset) {
            best_pos = part_get_be64(entry + 8);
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
    if (p->segment_count == 0 || offset >= p->next_offset) { sk_rwlock_rdunlock(&p->lock); return 0; }

    size_t seg_idx = find_segment_index(p, offset);
    uint32_t bytes_read = 0, count = 0, cap = 0;
    FetchMessage *msgs = NULL;

    for (size_t s = seg_idx; s < p->segment_count; ++s) {
        const PartitionSegment *seg = &p->segments[s];
        uint64_t pos = (s == seg_idx) ? find_position_in_index(seg, offset) : 0;
        FILE *lf = fopen(seg->log_path, "rb");
        if (!lf) break;

        uint8_t hdr[LOG_REC_HDR_SIZE];
        while (pos + LOG_REC_HDR_SIZE <= seg->log_bytes) {
            if (sk_pread_file(lf, pos, hdr, LOG_REC_HDR_SIZE) != 0) break;
            uint64_t rec_off = part_get_be64(hdr);
            uint32_t rec_len = part_get_be32(hdr + 8);
            uint32_t rec_crc = part_get_be32(hdr + 12);
            if (pos + LOG_REC_HDR_SIZE + rec_len > seg->log_bytes) break;
            pos += LOG_REC_HDR_SIZE;
            if (rec_off < offset) { pos += rec_len; continue; }
            if (max_bytes > 0 && count > 0 && bytes_read + rec_len > max_bytes) { fclose(lf); goto done; }

            uint8_t *buf = rec_len > 0 ? (uint8_t *)malloc(rec_len) : NULL;
            if (rec_len > 0 && !buf) {
                fclose(lf); partition_free_messages(msgs, count); sk_rwlock_rdunlock(&p->lock); return -1;
            }
            if ((rec_len > 0 && sk_pread_file(lf, pos, buf, rec_len) != 0) ||
                sk_crc32(buf ? buf : (const uint8_t *)"", rec_len) != rec_crc) {
                free(buf); fclose(lf); break;
            }
            pos += rec_len;
            if (count == cap) {
                uint32_t new_cap = cap ? cap * 2 : 16;
                FetchMessage *tmp = (FetchMessage *)realloc(msgs, new_cap * sizeof(*tmp));
                if (!tmp) {
                    free(buf); fclose(lf); partition_free_messages(msgs, count); sk_rwlock_rdunlock(&p->lock); return -1;
                }
                msgs = tmp; cap = new_cap;
            }
            msgs[count++] = (FetchMessage){ (int64_t)rec_off, buf, rec_len };
            bytes_read += rec_len;
            if (max_bytes > 0 && bytes_read >= max_bytes) { fclose(lf); goto done; }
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
        ProtocolBuffer empty;
        if (encodeFetchResponse(&empty, NULL, 0, 0, "") != 0) return -1;
        int rc = proto_send_frame(sock, &empty);
        freeProtocolBuffer(&empty);
        return rc;
    }

    size_t seg_idx = find_segment_index(p, offset);
    uint32_t bytes_planned = 0, count = 0, cap = 32;
    FetchSlice stack_slices[32], *slices = stack_slices;
    int heap_slices = 0;

    for (size_t s = seg_idx; s < p->segment_count; ++s) {
        const PartitionSegment *seg = &p->segments[s];
        uint64_t pos = (s == seg_idx) ? find_position_in_index(seg, offset) : 0;
        FILE *lf = fopen(seg->log_path, "rb");
        if (!lf) break;

        uint8_t hdr[LOG_REC_HDR_SIZE];
        while (pos + LOG_REC_HDR_SIZE <= seg->log_bytes) {
            if (sk_pread_file(lf, pos, hdr, LOG_REC_HDR_SIZE) != 0) break;
            uint64_t rec_off = part_get_be64(hdr);
            uint32_t rec_len = part_get_be32(hdr + 8);
            if (pos + LOG_REC_HDR_SIZE + rec_len > seg->log_bytes) break;
            uint64_t payload_pos = pos + LOG_REC_HDR_SIZE;
            pos = payload_pos + rec_len;
            if (rec_off < offset) continue;
            if (max_bytes > 0 && count > 0 && bytes_planned + rec_len > max_bytes) { fclose(lf); goto send_slices; }

            if (count == cap) {
                uint32_t ncap = cap * 2;
                FetchSlice *arr = (FetchSlice *)malloc((size_t)ncap * sizeof(*arr));
                if (!arr) {
                    fclose(lf); if (heap_slices) free(slices); sk_rwlock_rdunlock(&p->lock); return -1;
                }
                memcpy(arr, slices, count * sizeof(*arr));
                if (heap_slices) free(slices);
                slices = arr; heap_slices = 1; cap = ncap;
            }
            slices[count++] = (FetchSlice){ s, rec_off, payload_pos, rec_len };
            bytes_planned += rec_len;
            if (max_bytes > 0 && bytes_planned >= max_bytes) { fclose(lf); goto send_slices; }
        }
        fclose(lf);
    }

send_slices:;
    uint64_t frame_len = 1ULL + 4ULL + 2ULL + 4ULL;
    for (uint32_t i = 0; i < count; ++i) frame_len += 12ULL + slices[i].length;
    if (frame_len > SK_PROTO_MAX_FRAME) {
        if (heap_slices) free(slices); sk_rwlock_rdunlock(&p->lock); return -1;
    }

    uint8_t resp_hdr[15] = {0};
    part_put_be32(resp_hdr, (uint32_t)frame_len);
    resp_hdr[4] = SK_MSG_FETCH_RESPONSE;
    part_put_be32(resp_hdr + 11, count);
    if (sk_send_all(sock, resp_hdr, sizeof(resp_hdr)) != 0) {
        if (heap_slices) free(slices); sk_rwlock_rdunlock(&p->lock); return -1;
    }

    FILE *cur_file = NULL;
    size_t cur_seg = SIZE_MAX;
    int rc = 0;
    for (uint32_t i = 0; i < count; ++i) {
        if (slices[i].seg_idx != cur_seg) {
            if (cur_file) fclose(cur_file);
            cur_seg = slices[i].seg_idx;
            cur_file = fopen(p->segments[cur_seg].log_path, "rb");
            if (!cur_file) { rc = -1; break; }
        }
        uint8_t rec_meta[12];
        part_put_be64(rec_meta, slices[i].rec_offset);
        part_put_be32(rec_meta + 8, slices[i].length);
        if (sk_send_all(sock, rec_meta, sizeof(rec_meta)) != 0 ||
            (slices[i].length > 0 && sk_sendfile(sock, cur_file, slices[i].payload_pos, slices[i].length) != 0)) {
            rc = -1; break;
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
