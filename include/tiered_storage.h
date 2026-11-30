#ifndef SIDKAFKA_TIERED_STORAGE_H
#define SIDKAFKA_TIERED_STORAGE_H

#include "platform.h"
#include <stdint.h>

typedef struct {
    char root_dir[512];
} TieredStorage;

TieredStorage *tiered_storage_create(const char *root_dir);
void tiered_storage_destroy(TieredStorage *ts);

int tiered_storage_put_file(TieredStorage *ts, const char *ns, const char *filename, const char *local_path);
int tiered_storage_format_path(const TieredStorage *ts, const char *ns, const char *filename,
                               char *out_path, size_t cap);

#endif /* SIDKAFKA_TIERED_STORAGE_H */
