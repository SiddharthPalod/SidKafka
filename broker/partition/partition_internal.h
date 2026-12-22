#ifndef SIDKAFKA_PARTITION_INTERNAL_H
#define SIDKAFKA_PARTITION_INTERNAL_H

#include "partition.h"

#define LOG_REC_HDR_SIZE 16U
#define INDEX_ENTRY_SIZE 16U

static inline void part_put_be32(uint8_t *p, uint32_t v) {
    p[0] = (uint8_t)(v >> 24);
    p[1] = (uint8_t)(v >> 16);
    p[2] = (uint8_t)(v >> 8);
    p[3] = (uint8_t)v;
}

static inline void part_put_be64(uint8_t *p, uint64_t v) {
    for (int i = 7; i >= 0; --i) { p[i] = (uint8_t)v; v >>= 8; }
}

static inline uint32_t part_get_be32(const uint8_t *p) {
    return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) | ((uint32_t)p[2] << 8) | p[3];
}

static inline uint64_t part_get_be64(const uint8_t *p) {
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) v = (v << 8) | p[i];
    return v;
}

/* PartitionSegment.c */
int part_close_active_handles(Partition *p);
int part_open_active_segment(Partition *p, PartitionSegment *seg);
int part_enforce_retention_locked(Partition *p);
int part_create_new_segment(Partition *p, uint64_t base_offset);
int part_initialize_partition(Partition *p);

#endif /* SIDKAFKA_PARTITION_INTERNAL_H */
