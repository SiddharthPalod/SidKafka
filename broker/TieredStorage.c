#include "tiered_storage.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

TieredStorage *tiered_storage_create(const char *root_dir) {
    if (!root_dir || !root_dir[0]) return NULL;
    if (sk_mkdir_p(root_dir) != 0) return NULL;
    TieredStorage *ts = (TieredStorage *)calloc(1, sizeof(*ts));
    if (!ts) return NULL;
    strncpy(ts->root_dir, root_dir, sizeof(ts->root_dir) - 1);
    return ts;
}

void tiered_storage_destroy(TieredStorage *ts) {
    free(ts);
}

int tiered_storage_format_path(const TieredStorage *ts, const char *ns, const char *filename,
                               char *out_path, size_t cap) {
    if (!ts || !ns || !filename || !out_path || cap == 0) return -1;
    int n = snprintf(out_path, cap, "%s/%s/%s", ts->root_dir, ns, filename);
    return (n > 0 && (size_t)n < cap) ? 0 : -1;
}

int tiered_storage_put_file(TieredStorage *ts, const char *ns, const char *filename, const char *local_path) {
    if (!ts || !ns || !filename || !local_path) return -1;

    char ns_dir[512];
    snprintf(ns_dir, sizeof(ns_dir), "%s/%s", ts->root_dir, ns);
    if (sk_mkdir_p(ns_dir) != 0) return -1;

    char dst_path[768];
    if (tiered_storage_format_path(ts, ns, filename, dst_path, sizeof(dst_path)) != 0) return -1;

    FILE *src = fopen(local_path, "rb");
    if (!src) return -1;
    FILE *dst = fopen(dst_path, "wb");
    if (!dst) {
        fclose(src);
        return -1;
    }

    uint8_t buf[8192];
    size_t n;
    int err = 0;
    while ((n = fread(buf, 1, sizeof(buf), src)) > 0) {
        if (fwrite(buf, 1, n, dst) != n) {
            err = 1;
            break;
        }
    }
    if (ferror(src)) err = 1;
    if (!err) sk_fsync_file(dst);
    fclose(dst);
    fclose(src);
    return err ? -1 : 0;
}
