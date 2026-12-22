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

int partition_sendfile_fetch(Partition *p, uint64_t offset, uint32_t max_bytes, sk_socket_t sock) {
    if (!p) return -1;
    sk_rwlock_rdlock(&p->lock);
    if (p->segment_count == 0 || offset >= p->next_offset) {
        sk_rwlock_rdunlock(&p->lock);
        uint8_t empty_resp[15] = {0};
        part_put_be32(empty_resp, 11);
        empty_resp[4] = SK_MSG_FETCH_RESPONSE;
        return sk_send_all(sock, empty_resp, sizeof(empty_resp));
    }

    size_t seg_idx = find_segment_index(p, offset);
    uint32_t resp_cap = (max_bytes > 0 && max_bytes <= (4U * 1024U * 1024U)) ? (max_bytes + 8192U) : (128U * 1024U);
    if (resp_cap < 16384U) resp_cap = 16384U;
    uint8_t *resp = (uint8_t *)malloc(resp_cap);
    if (!resp) { sk_rwlock_rdunlock(&p->lock); return -1; }

    /* Reserve 15 bytes: [4B frame_len][1B op][4B err=0][2B msg_len=0][4B count] */
    memset(resp, 0, 15);
    resp[4] = SK_MSG_FETCH_RESPONSE;
    uint32_t resp_pos = 15, count = 0, bytes_planned = 0;

    for (size_t s = seg_idx; s < p->segment_count; ++s) {
        const PartitionSegment *seg = &p->segments[s];
        uint64_t pos = (s == seg_idx) ? find_position_in_index(seg, offset) : 0;
        if (pos >= seg->log_bytes) continue;

        FILE *lf = fopen(seg->log_path, "rb");
        if (!lf) continue;
        uint64_t avail = seg->log_bytes - pos;
        uint64_t to_read = avail;
        if (max_bytes > 0) {
            uint64_t budget = (uint64_t)(max_bytes - bytes_planned) + 8192ULL;
            if (to_read > budget) to_read = budget;
        }
        if (to_read > SK_PROTO_MAX_FRAME) to_read = SK_PROTO_MAX_FRAME;

        uint8_t *chunk = (uint8_t *)malloc((size_t)to_read);
        if (!chunk) { fclose(lf); break; }
        if (sk_pread_file(lf, pos, chunk, (size_t)to_read) != 0) {
            free(chunk); fclose(lf); break;
        }
        fclose(lf);

        size_t cpos = 0;
        while (cpos + LOG_REC_HDR_SIZE <= (size_t)to_read) {
            uint64_t rec_off = part_get_be64(chunk + cpos);
            uint32_t rec_len = part_get_be32(chunk + cpos + 8);
            if (cpos + LOG_REC_HDR_SIZE + rec_len > (size_t)to_read) break;
            const uint8_t *payload = chunk + cpos + LOG_REC_HDR_SIZE;
            cpos += LOG_REC_HDR_SIZE + rec_len;
            if (rec_off < offset) continue;
            if (max_bytes > 0 && count > 0 && bytes_planned + rec_len > max_bytes) {
                free(chunk); goto done_scan;
            }
            if ((uint64_t)resp_pos + 12ULL + rec_len > SK_PROTO_MAX_FRAME) {
                free(chunk); goto done_scan;
            }
            while (resp_pos + 12U + rec_len > resp_cap) {
                uint32_t ncap = resp_cap * 2U;
                if (ncap < resp_pos + 12U + rec_len) ncap = resp_pos + 12U + rec_len;
                uint8_t *tmp = (uint8_t *)realloc(resp, ncap);
                if (!tmp) { free(chunk); free(resp); sk_rwlock_rdunlock(&p->lock); return -1; }
                resp = tmp; resp_cap = ncap;
            }
            part_put_be64(resp + resp_pos, rec_off);
            part_put_be32(resp + resp_pos + 8, rec_len);
            if (rec_len > 0) memcpy(resp + resp_pos + 12, payload, rec_len);
            resp_pos += 12U + rec_len;
            bytes_planned += rec_len;
            count++;
            if (max_bytes > 0 && bytes_planned >= max_bytes) {
                free(chunk); goto done_scan;
            }
        }
        free(chunk);
    }

done_scan:
    sk_rwlock_rdunlock(&p->lock);
    part_put_be32(resp, resp_pos - 4U);
    part_put_be32(resp + 11, count);
    int rc = sk_send_all(sock, resp, resp_pos);
    free(resp);
    return rc;
}

void partition_free_messages(FetchMessage *msgs, uint32_t count) {
    if (!msgs) return;
    for (uint32_t i = 0; i < count; ++i) free(msgs[i].data);
    free(msgs);
}
