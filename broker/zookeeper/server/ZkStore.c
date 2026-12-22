#include "zk_internal.h"

#include <stdlib.h>
#include <string.h>

uint64_t zk_fnv1a_hash(const char *s) {
    uint64_t h = 14695981039346656037ULL;
    while (*s) { h ^= (uint8_t)(*s++); h *= 1099511628211ULL; }
    return h;
}

int zk_znode_set_payload(ZNode *n, const char *data, size_t len) {
    free(n->heap_data);
    n->heap_data = NULL;
    if (len < ZK_SBO_DATA_CAP) {
        if (len > 0 && data) memcpy(n->inline_data, data, len);
        n->inline_data[len] = '\0';
        n->data_len = len;
        return 0;
    }
    n->heap_data = (char *)malloc(len + 1);
    if (!n->heap_data) return -1;
    if (data) memcpy(n->heap_data, data, len);
    n->heap_data[len] = '\0';
    n->data_len = len;
    return 0;
}

int zk_rcache_lookup(ZkServer *srv, const char *path, uint64_t h, char *out_buf, size_t *out_len) {
    if (!path || strlen(path) >= 128) return 0;
    ZkCacheStripe *st = &srv->rcache[h & (ZK_CACHE_STRIPES - 1)];
    int hit = 0;
    sk_rwlock_rdlock(&st->lock);
    for (int i = 0; i < ZK_CACHE_WAYS; ++i) {
        if (st->ways[i].valid && st->ways[i].hash == h && strcmp(st->ways[i].path, path) == 0) {
            *out_len = st->ways[i].len;
            if (st->ways[i].len > 0) memcpy(out_buf, st->ways[i].data, st->ways[i].len);
            hit = 1;
            break;
        }
    }
    sk_rwlock_rdunlock(&st->lock);
    return hit;
}

void zk_rcache_insert(ZkServer *srv, const char *path, uint64_t h, const char *data, size_t len) {
    size_t plen = path ? strlen(path) : 999;
    if (plen >= 128 || len >= ZK_SBO_DATA_CAP) return;
    ZkCacheStripe *st = &srv->rcache[h & (ZK_CACHE_STRIPES - 1)];
    sk_rwlock_wrlock(&st->lock);
    int slot = -1;
    for (int i = 0; i < ZK_CACHE_WAYS; ++i) {
        if (st->ways[i].valid && st->ways[i].hash == h && strcmp(st->ways[i].path, path) == 0) { slot = i; break; }
        if (!st->ways[i].valid && slot < 0) slot = i;
    }
    if (slot < 0) slot = (int)(st->rr++ % ZK_CACHE_WAYS);
    ZkCacheEntry *e = &st->ways[slot];
    e->valid = 1; e->hash = h;
    memcpy(e->path, path, plen + 1);
    if (len > 0 && data) memcpy(e->data, data, len);
    e->len = (uint16_t)len;
    sk_rwlock_wrunlock(&st->lock);
}

void zk_rcache_invalidate_path(ZkServer *srv, const char *path) {
    if (!path || strlen(path) >= 128) return;
    uint64_t h = zk_fnv1a_hash(path);
    ZkCacheStripe *st = &srv->rcache[h & (ZK_CACHE_STRIPES - 1)];
    sk_rwlock_wrlock(&st->lock);
    for (int i = 0; i < ZK_CACHE_WAYS; ++i) {
        if (st->ways[i].valid && st->ways[i].hash == h && strcmp(st->ways[i].path, path) == 0) st->ways[i].valid = 0;
    }
    sk_rwlock_wrunlock(&st->lock);
}

void zk_rcache_invalidate_all(ZkServer *srv) {
    for (int s = 0; s < ZK_CACHE_STRIPES; ++s) {
        sk_rwlock_wrlock(&srv->rcache[s].lock);
        for (int i = 0; i < ZK_CACHE_WAYS; ++i) srv->rcache[s].ways[i].valid = 0;
        sk_rwlock_wrunlock(&srv->rcache[s].lock);
    }
}

static int path_map_rehash(ZkServer *srv, size_t new_cap) {
    PathMapBucket *nb = (PathMapBucket *)calloc(new_cap, sizeof(*nb));
    if (!nb) return -1;
    for (size_t i = 0; i < srv->map_cap; ++i) {
        if (srv->map_buckets[i].state == 1) {
            size_t idx = (size_t)(srv->map_buckets[i].hash & (new_cap - 1));
            while (nb[idx].state == 1) idx = (idx + 1) & (new_cap - 1);
            nb[idx] = srv->map_buckets[i];
        }
    }
    free(srv->map_buckets);
    srv->map_buckets = nb;
    srv->map_cap = new_cap;
    srv->map_tombstones = 0;
    return 0;
}

static int path_map_put(ZkServer *srv, const char *key, ZNode *node) {
    if (srv->map_cap == 0) {
        if (path_map_rehash(srv, 1024) != 0) return -1;
    } else if ((srv->map_count + srv->map_tombstones + 1) * 10 >= srv->map_cap * 6) {
        size_t next_cap = (srv->map_count * 2 >= srv->map_cap) ? srv->map_cap * 2 : srv->map_cap;
        if (path_map_rehash(srv, next_cap) != 0) return -1;
    }
    uint64_t h = zk_fnv1a_hash(key);
    size_t idx = (size_t)(h & (srv->map_cap - 1)), first_tomb = SIZE_MAX;
    while (srv->map_buckets[idx].state != 0) {
        if (srv->map_buckets[idx].state == 1 && srv->map_buckets[idx].hash == h && strcmp(srv->map_buckets[idx].key, key) == 0) {
            srv->map_buckets[idx].node = node;
            return 0;
        }
        if (srv->map_buckets[idx].state == 2 && first_tomb == SIZE_MAX) first_tomb = idx;
        idx = (idx + 1) & (srv->map_cap - 1);
    }
    size_t target = (first_tomb != SIZE_MAX) ? first_tomb : idx;
    if (srv->map_buckets[target].state == 2) srv->map_tombstones--;
    srv->map_buckets[target] = (PathMapBucket){ h, key, node, 1 };
    srv->map_count++;
    return 0;
}

ZNode *zk_znode_find(const ZkServer *srv, const char *key) {
    if (!srv || !key || srv->map_cap == 0) return NULL;
    uint64_t h = zk_fnv1a_hash(key);
    size_t idx = (size_t)(h & (srv->map_cap - 1));
    while (srv->map_buckets[idx].state != 0) {
        if (srv->map_buckets[idx].state == 1 && srv->map_buckets[idx].hash == h && strcmp(srv->map_buckets[idx].key, key) == 0) {
            return srv->map_buckets[idx].node;
        }
        idx = (idx + 1) & (srv->map_cap - 1);
    }
    return NULL;
}

static void path_map_del(ZkServer *srv, const char *key) {
    if (!srv || !key || srv->map_cap == 0) return;
    uint64_t h = zk_fnv1a_hash(key);
    size_t idx = (size_t)(h & (srv->map_cap - 1));
    while (srv->map_buckets[idx].state != 0) {
        if (srv->map_buckets[idx].state == 1 && srv->map_buckets[idx].hash == h && strcmp(srv->map_buckets[idx].key, key) == 0) {
            srv->map_buckets[idx].state = 2;
            srv->map_buckets[idx].key = NULL;
            srv->map_buckets[idx].node = NULL;
            srv->map_count--;
            srv->map_tombstones++;
            return;
        }
        idx = (idx + 1) & (srv->map_cap - 1);
    }
}

static ZNode *znode_alloc(ZkServer *srv) {
    if (!srv->free_list) {
        ZNodeBlock *blk = (ZNodeBlock *)calloc(1, sizeof(*blk));
        if (!blk) return NULL;
        for (int i = 0; i < ZK_SLAB_BLOCK_SIZE - 1; ++i) blk->nodes[i].sibling = &blk->nodes[i + 1];
        blk->nodes[ZK_SLAB_BLOCK_SIZE - 1].sibling = srv->free_list;
        srv->free_list = &blk->nodes[0];
        blk->next = srv->slab_blocks;
        srv->slab_blocks = blk;
    }
    ZNode *n = srv->free_list;
    srv->free_list = n->sibling;
    memset(n, 0, sizeof(*n));
    return n;
}

static void ttl_list_add(ZkServer *srv, ZNode *n) {
    if (srv->ttl_count == srv->ttl_cap) {
        size_t cap = srv->ttl_cap ? srv->ttl_cap * 2 : 16;
        ZNode **arr = (ZNode **)realloc(srv->ttl_nodes, cap * sizeof(*arr));
        if (!arr) return;
        srv->ttl_nodes = arr;
        srv->ttl_cap = cap;
    }
    srv->ttl_nodes[srv->ttl_count++] = n;
}

static void ttl_list_remove(ZkServer *srv, const ZNode *n) {
    for (size_t i = 0; i < srv->ttl_count; ++i) {
        if (srv->ttl_nodes[i] == n) { srv->ttl_nodes[i] = srv->ttl_nodes[--srv->ttl_count]; return; }
    }
}

ZNode *zk_znode_create(ZkServer *srv, const char *name, const char *full_path,
                       const char *data, size_t data_len, ZkCreateMode mode,
                       uint64_t ttl_ms, sk_socket_t owner, ZNode *parent) {
    ZNode *n = znode_alloc(srv);
    if (!n) return NULL;
    strncpy(n->name, name, sizeof(n->name) - 1);
    size_t plen = strlen(full_path);
    n->full_path = (char *)malloc(plen + 1);
    if (!n->full_path || zk_znode_set_payload(n, data, data_len) != 0) {
        free(n->full_path); free(n->heap_data);
        n->sibling = srv->free_list; srv->free_list = n;
        return NULL;
    }
    memcpy(n->full_path, full_path, plen + 1);
    n->mode = mode; n->ttl_ms = ttl_ms;
    n->last_modified_ms = sk_now_ms();
    n->ephemeral_owner = owner;
    n->parent = parent;
    if (parent) { n->sibling = parent->child; parent->child = n; parent->had_children = 1; }
    path_map_put(srv, n->full_path, n);
    if (mode == ZK_MODE_TTL && ttl_ms > 0) ttl_list_add(srv, n);
    return n;
}

void zk_znode_free_tree(ZkServer *srv, ZNode *n) {
    if (!n) return;
    for (ZNode *c = n->child, *next; c; c = next) { next = c->sibling; zk_znode_free_tree(srv, c); }
    if (n->mode == ZK_MODE_TTL) ttl_list_remove(srv, n);
    path_map_del(srv, n->full_path);
    free(n->full_path); free(n->heap_data); free(n->watches);
    n->sibling = srv->free_list; srv->free_list = n;
}

void zk_unlink_from_parent(ZNode *parent, ZNode *target) {
    ZNode *prev = NULL, *curr = parent->child;
    while (curr && curr != target) { prev = curr; curr = curr->sibling; }
    if (curr) {
        if (prev) prev->sibling = curr->sibling; else parent->child = curr->sibling;
        curr->sibling = NULL;
    }
}

int zk_split_parent_leaf(const char *path, char *parent_out, size_t pcap, char *leaf_out, size_t lcap) {
    if (!path || path[0] != '/' || strcmp(path, "/") == 0) return -1;
    const char *slash = strrchr(path, '/');
    if (!slash || slash[1] == '\0') return -1;
    size_t plen = (size_t)(slash - path);
    if (plen == 0) snprintf(parent_out, pcap, "/");
    else { if (plen >= pcap) return -1; memcpy(parent_out, path, plen); parent_out[plen] = '\0'; }
    strncpy(leaf_out, slash + 1, lcap - 1);
    leaf_out[lcap - 1] = '\0';
    return 0;
}

ZNode *zk_create_path_locked(ZkServer *srv, const char *path, int notify_watches) {
    if (!path || path[0] != '/') return NULL;
    char buf[512], acc[512] = "";
    strncpy(buf, path, sizeof(buf) - 1);
    buf[sizeof(buf) - 1] = '\0';
    ZNode *curr = srv->root;
    char *p = buf + 1;
    while (*p && curr) {
        char *slash = strchr(p, '/');
        if (slash) *slash = '\0';
        if (*p) {
            strncat(acc, "/", sizeof(acc) - strlen(acc) - 1);
            strncat(acc, p, sizeof(acc) - strlen(acc) - 1);
            ZNode *child = zk_znode_find(srv, acc);
            if (!child) {
                child = zk_znode_create(srv, p, acc, "", 0, ZK_MODE_PERSISTENT, 0, SK_INVALID_SOCKET, curr);
                if (notify_watches) zk_trigger_watches(srv, curr, 1, ZK_EVT_CHILDREN_CHANGED, SK_INVALID_SOCKET);
            }
            curr = child;
        }
        if (!slash) break;
        p = slash + 1;
    }
    return curr;
}
