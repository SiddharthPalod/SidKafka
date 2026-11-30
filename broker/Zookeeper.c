#include "zookeeper.h"
#include "protocol.h"

#include <stdlib.h>
#include <string.h>

#define ZK_MAX_CLIENTS 128
#define ZK_WORKER_THREADS 8
#define ZK_SLAB_BLOCK_SIZE 256
#define ZK_SBO_DATA_CAP 64
#define ZK_CACHE_STRIPES 64
#define ZK_CACHE_WAYS 4

typedef struct {
    int valid;
    uint64_t hash;
    char path[128];
    char data[ZK_SBO_DATA_CAP];
    uint16_t len;
} ZkCacheEntry;

typedef struct {
    sk_rwlock_t lock;
    ZkCacheEntry ways[ZK_CACHE_WAYS];
    uint32_t rr;
} ZkCacheStripe;

typedef struct {
    sk_socket_t fd;
    int is_child_watch;
} ZkWatch;

typedef struct {
    sk_socket_t fd;
    char path[512];
    int recursive;
} ZkPersistentWatch;

typedef struct ZNode {
    char name[128];
    char *full_path;
    char inline_data[ZK_SBO_DATA_CAP];
    char *heap_data;
    size_t data_len;
    ZkCreateMode mode;
    uint64_t ttl_ms;
    uint64_t last_modified_ms;
    int had_children;
    sk_socket_t ephemeral_owner;
    ZkWatch *watches;
    size_t watch_count;
    size_t watch_cap;
    struct ZNode *parent;
    struct ZNode *child;
    struct ZNode *sibling;
} ZNode;

typedef struct ZNodeBlock {
    ZNode nodes[ZK_SLAB_BLOCK_SIZE];
    struct ZNodeBlock *next;
} ZNodeBlock;

typedef struct {
    uint64_t hash;
    const char *key;
    ZNode *node;
    uint8_t state; /* 0=empty, 1=occupied, 2=tombstone */
} PathMapBucket;

typedef struct {
    sk_socket_t fd;
    sk_mutex_t write_lock;
    int in_use;
} ZkClientConn;

struct ZkServer {
    char host[128];
    uint16_t port;
    sk_socket_t listen_fd;
    ZNode *root;

    /* Slab allocator */
    ZNodeBlock *slab_blocks;
    ZNode *free_list;

    /* O(1) FNV-1a path hash index */
    PathMapBucket *map_buckets;
    size_t map_cap;
    size_t map_count;
    size_t map_tombstones;

    /* Compact TTL tracking list */
    ZNode **ttl_nodes;
    size_t ttl_count;
    size_t ttl_cap;

    /* Persistent & recursive watches */
    ZkPersistentWatch *pwatches;
    size_t pwatch_count;
    size_t pwatch_cap;

    sk_rwlock_t rwlock;
    ZkCacheStripe rcache[ZK_CACHE_STRIPES];
    sk_mutex_t conn_lock;
    ZkClientConn conns[ZK_MAX_CLIENTS];

    sk_mutex_t q_lock;
    sk_cond_t q_cond;
    ZkClientConn *conn_queue[ZK_MAX_CLIENTS];
    size_t q_head;
    size_t q_tail;
    size_t q_count;

    sk_thread_t accept_thread;
    sk_thread_t ttl_thread;
    sk_thread_t workers[ZK_WORKER_THREADS];
    FILE *wal_file;
    uint64_t next_zxid;
    volatile int running;
    int started;
};

static inline const char *znode_cdata(const ZNode *n) {
    return n->heap_data ? n->heap_data : n->inline_data;
}

static int znode_set_payload(ZNode *n, const char *data, size_t len) {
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

static uint64_t fnv1a_hash(const char *s) {
    uint64_t h = 14695981039346656037ULL;
    while (*s) {
        h ^= (uint8_t)(*s++);
        h *= 1099511628211ULL;
    }
    return h;
}

static int rcache_lookup(ZkServer *srv, const char *path, uint64_t h, char *out_buf, size_t *out_len) {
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

static void rcache_insert(ZkServer *srv, const char *path, uint64_t h, const char *data, size_t len) {
    size_t plen = path ? strlen(path) : 999;
    if (plen >= 128 || len >= ZK_SBO_DATA_CAP) return;
    ZkCacheStripe *st = &srv->rcache[h & (ZK_CACHE_STRIPES - 1)];
    sk_rwlock_wrlock(&st->lock);
    int slot = -1;
    for (int i = 0; i < ZK_CACHE_WAYS; ++i) {
        if (st->ways[i].valid && st->ways[i].hash == h && strcmp(st->ways[i].path, path) == 0) {
            slot = i;
            break;
        }
        if (!st->ways[i].valid && slot < 0) slot = i;
    }
    if (slot < 0) slot = (int)(st->rr++ % ZK_CACHE_WAYS);
    ZkCacheEntry *e = &st->ways[slot];
    e->valid = 1;
    e->hash = h;
    memcpy(e->path, path, plen + 1);
    if (len > 0 && data) memcpy(e->data, data, len);
    e->len = (uint16_t)len;
    sk_rwlock_wrunlock(&st->lock);
}

static void rcache_invalidate_path(ZkServer *srv, const char *path) {
    if (!path || strlen(path) >= 128) return;
    uint64_t h = fnv1a_hash(path);
    ZkCacheStripe *st = &srv->rcache[h & (ZK_CACHE_STRIPES - 1)];
    sk_rwlock_wrlock(&st->lock);
    for (int i = 0; i < ZK_CACHE_WAYS; ++i) {
        if (st->ways[i].valid && st->ways[i].hash == h && strcmp(st->ways[i].path, path) == 0) {
            st->ways[i].valid = 0;
        }
    }
    sk_rwlock_wrunlock(&st->lock);
}

static void rcache_invalidate_all(ZkServer *srv) {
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
    uint64_t h = fnv1a_hash(key);
    size_t idx = (size_t)(h & (srv->map_cap - 1));
    size_t first_tomb = SIZE_MAX;
    while (srv->map_buckets[idx].state != 0) {
        if (srv->map_buckets[idx].state == 1 &&
            srv->map_buckets[idx].hash == h &&
            strcmp(srv->map_buckets[idx].key, key) == 0) {
            srv->map_buckets[idx].node = node;
            return 0;
        }
        if (srv->map_buckets[idx].state == 2 && first_tomb == SIZE_MAX) {
            first_tomb = idx;
        }
        idx = (idx + 1) & (srv->map_cap - 1);
    }
    size_t target = (first_tomb != SIZE_MAX) ? first_tomb : idx;
    if (srv->map_buckets[target].state == 2) srv->map_tombstones--;
    srv->map_buckets[target].hash = h;
    srv->map_buckets[target].key = key;
    srv->map_buckets[target].node = node;
    srv->map_buckets[target].state = 1;
    srv->map_count++;
    return 0;
}

static ZNode *path_map_get(const ZkServer *srv, const char *key) {
    if (!srv || !key || srv->map_cap == 0) return NULL;
    uint64_t h = fnv1a_hash(key);
    size_t idx = (size_t)(h & (srv->map_cap - 1));
    while (srv->map_buckets[idx].state != 0) {
        if (srv->map_buckets[idx].state == 1 &&
            srv->map_buckets[idx].hash == h &&
            strcmp(srv->map_buckets[idx].key, key) == 0) {
            return srv->map_buckets[idx].node;
        }
        idx = (idx + 1) & (srv->map_cap - 1);
    }
    return NULL;
}

static void path_map_del(ZkServer *srv, const char *key) {
    if (!srv || !key || srv->map_cap == 0) return;
    uint64_t h = fnv1a_hash(key);
    size_t idx = (size_t)(h & (srv->map_cap - 1));
    while (srv->map_buckets[idx].state != 0) {
        if (srv->map_buckets[idx].state == 1 &&
            srv->map_buckets[idx].hash == h &&
            strcmp(srv->map_buckets[idx].key, key) == 0) {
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
        for (int i = 0; i < ZK_SLAB_BLOCK_SIZE - 1; ++i) {
            blk->nodes[i].sibling = &blk->nodes[i + 1];
        }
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
        if (srv->ttl_nodes[i] == n) {
            srv->ttl_nodes[i] = srv->ttl_nodes[--srv->ttl_count];
            return;
        }
    }
}

static ZNode *znode_create(ZkServer *srv, const char *name, const char *full_path,
                           const char *data, size_t data_len,
                           ZkCreateMode mode, uint64_t ttl_ms,
                           sk_socket_t owner, ZNode *parent) {
    ZNode *n = znode_alloc(srv);
    if (!n) return NULL;
    strncpy(n->name, name, sizeof(n->name) - 1);
    size_t plen = strlen(full_path);
    n->full_path = (char *)malloc(plen + 1);
    if (!n->full_path || znode_set_payload(n, data, data_len) != 0) {
        free(n->full_path);
        free(n->heap_data);
        n->sibling = srv->free_list;
        srv->free_list = n;
        return NULL;
    }
    memcpy(n->full_path, full_path, plen + 1);
    n->mode = mode;
    n->ttl_ms = ttl_ms;
    n->last_modified_ms = sk_now_ms();
    n->ephemeral_owner = owner;
    n->parent = parent;
    if (parent) {
        n->sibling = parent->child;
        parent->child = n;
        parent->had_children = 1;
    }
    path_map_put(srv, n->full_path, n);
    if (mode == ZK_MODE_TTL && ttl_ms > 0) ttl_list_add(srv, n);
    return n;
}

static void znode_free_tree(ZkServer *srv, ZNode *n) {
    if (!n) return;
    ZNode *c = n->child;
    while (c) {
        ZNode *next = c->sibling;
        znode_free_tree(srv, c);
        c = next;
    }
    if (n->mode == ZK_MODE_TTL) ttl_list_remove(srv, n);
    path_map_del(srv, n->full_path);
    free(n->full_path);
    free(n->heap_data);
    free(n->watches);
    n->sibling = srv->free_list;
    srv->free_list = n;
}

static ZNode *znode_find(const ZkServer *srv, const char *path) {
    return path_map_get(srv, path);
}

static int znode_add_watch(ZNode *n, sk_socket_t fd, int is_child_watch) {
    if (!n) return -1;
    for (size_t i = 0; i < n->watch_count; ++i) {
        if (n->watches[i].fd == fd && n->watches[i].is_child_watch == is_child_watch) return 0;
    }
    if (n->watch_count == n->watch_cap) {
        size_t cap = n->watch_cap ? n->watch_cap * 2 : 4;
        ZkWatch *w = (ZkWatch *)realloc(n->watches, cap * sizeof(*w));
        if (!w) return -1;
        n->watches = w;
        n->watch_cap = cap;
    }
    n->watches[n->watch_count].fd = fd;
    n->watches[n->watch_count].is_child_watch = is_child_watch;
    n->watch_count++;
    return 0;
}

static int send_frame_to_fd(ZkServer *srv, sk_socket_t fd, const ProtocolBuffer *b) {
    ZkClientConn *target = NULL;
    sk_mutex_lock(&srv->conn_lock);
    for (int i = 0; i < ZK_MAX_CLIENTS; ++i) {
        if (srv->conns[i].in_use && srv->conns[i].fd == fd) {
            target = &srv->conns[i];
            break;
        }
    }
    sk_mutex_unlock(&srv->conn_lock);
    if (!target) return -1;
    sk_mutex_lock(&target->write_lock);
    int rc = proto_send_frame(fd, b);
    sk_mutex_unlock(&target->write_lock);
    return rc;
}

static void send_watch_event(ZkServer *srv, sk_socket_t fd, ZkEventType evt, const char *path) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    if (proto_put_u8(&b, ZK_OP_EVENT) &&
        proto_put_u8(&b, (uint8_t)evt) &&
        proto_put_string(&b, path ? path : "/")) {
        send_frame_to_fd(srv, fd, &b);
    }
    freeProtocolBuffer(&b);
}

static int is_path_match_or_descendant(const char *watch_path, const char *target_path, int recursive) {
    if (strcmp(watch_path, target_path) == 0) return 1;
    if (!recursive) return 0;
    if (strcmp(watch_path, "/") == 0) return 1;
    size_t wlen = strlen(watch_path);
    return strncmp(target_path, watch_path, wlen) == 0 && target_path[wlen] == '/';
}

static void notify_persistent_watches(ZkServer *srv, const char *target_path, ZkEventType evt) {
    if (!srv || !target_path) return;
    for (size_t i = 0; i < srv->pwatch_count; ++i) {
        const ZkPersistentWatch *pw = &srv->pwatches[i];
        if (is_path_match_or_descendant(pw->path, target_path, pw->recursive)) {
            send_watch_event(srv, pw->fd, evt, target_path);
        }
    }
}

static void trigger_watches(ZkServer *srv, ZNode *n, int is_child_watch, ZkEventType evt, sk_socket_t exclude_fd) {
    if (!n || n->watch_count == 0) return;
    size_t kept = 0;
    for (size_t i = 0; i < n->watch_count; ++i) {
        if (n->watches[i].is_child_watch == is_child_watch) {
            if (n->watches[i].fd != exclude_fd) {
                send_watch_event(srv, n->watches[i].fd, evt, n->full_path);
            }
        } else {
            n->watches[kept++] = n->watches[i];
        }
    }
    n->watch_count = kept;
}

static void remove_watches_for_fd(ZkServer *srv, ZNode *n, sk_socket_t fd) {
    if (srv && n == srv->root) {
        size_t pkept = 0;
        for (size_t i = 0; i < srv->pwatch_count; ++i) {
            if (srv->pwatches[i].fd != fd) srv->pwatches[pkept++] = srv->pwatches[i];
        }
        srv->pwatch_count = pkept;
    }
    if (!n) return;
    size_t kept = 0;
    for (size_t i = 0; i < n->watch_count; ++i) {
        if (n->watches[i].fd != fd) n->watches[kept++] = n->watches[i];
    }
    n->watch_count = kept;
    for (ZNode *c = n->child; c != NULL; c = c->sibling) {
        remove_watches_for_fd(NULL, c, fd);
    }
}

static void unlink_from_parent(ZNode *parent, ZNode *target) {
    ZNode *prev = NULL, *curr = parent->child;
    while (curr && curr != target) {
        prev = curr;
        curr = curr->sibling;
    }
    if (curr) {
        if (prev) prev->sibling = curr->sibling;
        else parent->child = curr->sibling;
        curr->sibling = NULL;
    }
}

static void maybe_cleanup_container(ZkServer *srv, ZNode *node) {
    while (node && node->parent && node->mode == ZK_MODE_CONTAINER &&
           node->had_children && node->child == NULL) {
        ZNode *parent = node->parent;
        char cpath[512];
        strncpy(cpath, node->full_path, sizeof(cpath) - 1);
        cpath[sizeof(cpath) - 1] = '\0';

        unlink_from_parent(parent, node);
        trigger_watches(srv, node, 0, ZK_EVT_NODE_DELETED, SK_INVALID_SOCKET);
        notify_persistent_watches(srv, cpath, ZK_EVT_NODE_DELETED);
        znode_free_tree(srv, node);
        trigger_watches(srv, parent, 1, ZK_EVT_CHILDREN_CHANGED, SK_INVALID_SOCKET);
        node = parent;
    }
}

static void cleanup_ephemeral_recursive(ZkServer *srv, ZNode *parent, sk_socket_t owner) {
    if (!parent) return;
    ZNode *prev = NULL;
    ZNode *curr = parent->child;
    int removed_child = 0;

    while (curr) {
        ZNode *next = curr->sibling;
        if (curr->ephemeral_owner == owner) {
            if (prev) prev->sibling = next;
            else parent->child = next;
            curr->sibling = NULL;
            char cpath[512];
            strncpy(cpath, curr->full_path, sizeof(cpath) - 1);
            cpath[sizeof(cpath) - 1] = '\0';
            trigger_watches(srv, curr, 0, ZK_EVT_NODE_DELETED, owner);
            notify_persistent_watches(srv, cpath, ZK_EVT_NODE_DELETED);
            znode_free_tree(srv, curr);
            removed_child = 1;
        } else {
            int was_container = (curr->mode == ZK_MODE_CONTAINER);
            cleanup_ephemeral_recursive(srv, curr, owner);
            if (was_container) {
                ZNode *scan = parent->child;
                int still_there = 0;
                while (scan) {
                    if (scan == curr) {
                        still_there = 1;
                        break;
                    }
                    scan = scan->sibling;
                }
                if (still_there) prev = curr;
            } else {
                prev = curr;
            }
        }
        curr = next;
    }
    if (removed_child) {
        trigger_watches(srv, parent, 1, ZK_EVT_CHILDREN_CHANGED, owner);
        maybe_cleanup_container(srv, parent);
    }
}

static void sweep_expired_ttl_nodes(ZkServer *srv, uint64_t now_ms) {
    size_t i = 0;
    while (i < srv->ttl_count) {
        ZNode *n = srv->ttl_nodes[i];
        if (n->ttl_ms > 0 && (now_ms - n->last_modified_ms) >= n->ttl_ms) {
            ZNode *parent = n->parent;
            char cpath[512];
            strncpy(cpath, n->full_path, sizeof(cpath) - 1);
            cpath[sizeof(cpath) - 1] = '\0';

            if (parent) unlink_from_parent(parent, n);
            trigger_watches(srv, n, 0, ZK_EVT_NODE_DELETED, SK_INVALID_SOCKET);
            notify_persistent_watches(srv, cpath, ZK_EVT_NODE_DELETED);
            znode_free_tree(srv, n);
            if (parent) {
                trigger_watches(srv, parent, 1, ZK_EVT_CHILDREN_CHANGED, SK_INVALID_SOCKET);
                maybe_cleanup_container(srv, parent);
            }
            /* Do not increment i: ttl_nodes[i] was swapped with last */
        } else {
            i++;
        }
    }
}

/* WAL format: [8B zxid][1B op][1B mode][8B ttl_ms][2B path_len][4B data_len][4B crc32][path][data] */
#define ZK_WAL_HDR_SIZE 28U

static void wal_put_u16(uint8_t *p, uint16_t v) { p[0] = (uint8_t)(v >> 8); p[1] = (uint8_t)v; }
static void wal_put_u32(uint8_t *p, uint32_t v) {
    p[0] = (uint8_t)(v >> 24); p[1] = (uint8_t)(v >> 16); p[2] = (uint8_t)(v >> 8); p[3] = (uint8_t)v;
}
static void wal_put_u64(uint8_t *p, uint64_t v) {
    for (int i = 7; i >= 0; --i) { p[i] = (uint8_t)v; v >>= 8; }
}
static uint16_t wal_get_u16(const uint8_t *p) { return (uint16_t)(((uint16_t)p[0] << 8) | p[1]); }
static uint32_t wal_get_u32(const uint8_t *p) {
    return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) | ((uint32_t)p[2] << 8) | p[3];
}
static uint64_t wal_get_u64(const uint8_t *p) {
    uint64_t v = 0; for (int i = 0; i < 8; ++i) v = (v << 8) | p[i]; return v;
}

static void zk_wal_append_locked(ZkServer *srv, uint8_t op, uint8_t mode, uint64_t ttl_ms,
                                 const char *path, const char *data, uint32_t dlen) {
    if (!srv->wal_file || !path) return;
    uint16_t plen = (uint16_t)strlen(path);
    size_t body_len = 1 + 1 + 8 + 2 + 4 + plen + dlen;
    uint8_t *buf = (uint8_t *)malloc(8 + 4 + body_len);
    if (!buf) return;

    uint64_t zxid = ++srv->next_zxid;
    wal_put_u64(buf, zxid);
    uint8_t *body = buf + 8;
    body[0] = op;
    body[1] = mode;
    wal_put_u64(body + 2, ttl_ms);
    wal_put_u16(body + 10, plen);
    wal_put_u32(body + 12, dlen);
    memcpy(body + 16, path, plen);
    if (dlen > 0 && data) memcpy(body + 16 + plen, data, dlen);

    uint32_t crc = sk_crc32(body, 16 + plen + dlen);
    /* Layout on disk: [8B zxid][1B op][1B mode][8B ttl_ms][2B plen][4B dlen][4B crc][path][data] */
    uint8_t hdr[ZK_WAL_HDR_SIZE];
    memcpy(hdr, buf, 24);
    wal_put_u32(hdr + 24, crc);
    fwrite(hdr, 1, ZK_WAL_HDR_SIZE, srv->wal_file);
    if (plen > 0) fwrite(path, 1, plen, srv->wal_file);
    if (dlen > 0 && data) fwrite(data, 1, dlen, srv->wal_file);
    fflush(srv->wal_file);
    free(buf);
}

static int split_parent_leaf(const char *path, char *parent_out, size_t pcap, char *leaf_out, size_t lcap) {
    if (!path || path[0] != '/' || strcmp(path, "/") == 0) return -1;
    const char *slash = strrchr(path, '/');
    if (!slash || slash[1] == '\0') return -1;
    size_t plen = (size_t)(slash - path);
    if (plen == 0) {
        snprintf(parent_out, pcap, "/");
    } else {
        if (plen >= pcap) return -1;
        memcpy(parent_out, path, plen);
        parent_out[plen] = '\0';
    }
    strncpy(leaf_out, slash + 1, lcap - 1);
    leaf_out[lcap - 1] = '\0';
    return 0;
}

static void send_zk_response(ZkClientConn *conn, uint32_t req_id, int32_t status,
                             const char *data, size_t data_len) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    if (proto_put_u8(&b, ZK_OP_RESPONSE) &&
        proto_put_u32(&b, req_id) &&
        proto_put_u32(&b, (uint32_t)status) &&
        proto_put_u32(&b, (uint32_t)data_len) &&
        proto_put_bytes(&b, data, data_len)) {
        sk_mutex_lock(&conn->write_lock);
        proto_send_frame(conn->fd, &b);
        sk_mutex_unlock(&conn->write_lock);
    }
    freeProtocolBuffer(&b);
}

static void handle_zk_frame(ZkServer *srv, ZkClientConn *conn, ProtocolBuffer *req) {
    uint8_t op = 0;
    uint32_t req_id = 0;
    char *path = NULL;
    if (!proto_get_u8(req, &op) || !proto_get_u32(req, &req_id) || !(path = proto_get_string(req))) {
        free(path);
        send_zk_response(conn, req_id, ZK_ERR_INVALID, NULL, 0);
        return;
    }

    if (op == ZK_OP_PING) {
        free(path);
        send_zk_response(conn, req_id, ZK_OK, NULL, 0);
        return;
    }

    /* Fast shared-read path for non-watching GET, EXISTS, CHILDREN */
    if (op == ZK_OP_GET || op == ZK_OP_EXISTS || op == ZK_OP_CHILDREN) {
        uint8_t watch = 0;
        proto_get_u8(req, &watch);
        if (!watch) {
            if (op == ZK_OP_GET) {
                char stack_copy[ZK_SBO_DATA_CAP];
                size_t len = 0;
                uint64_t h = fnv1a_hash(path);
                if (rcache_lookup(srv, path, h, stack_copy, &len)) {
                    free(path);
                    send_zk_response(conn, req_id, ZK_OK, stack_copy, len);
                    return;
                }
            }
            sk_rwlock_rdlock(&srv->rwlock);
            ZNode *n = znode_find(srv, path);
            if (!n) {
                sk_rwlock_rdunlock(&srv->rwlock);
                free(path);
                send_zk_response(conn, req_id, ZK_ERR_NO_NODE, NULL, 0);
                return;
            }
            if (op == ZK_OP_EXISTS) {
                sk_rwlock_rdunlock(&srv->rwlock);
                free(path);
                send_zk_response(conn, req_id, ZK_OK, NULL, 0);
                return;
            }
            if (op == ZK_OP_GET) {
                char stack_copy[ZK_SBO_DATA_CAP];
                char *heap_copy = NULL;
                const char *src = znode_cdata(n);
                size_t len = n->data_len;
                if (len < ZK_SBO_DATA_CAP) {
                    if (len > 0) memcpy(stack_copy, src, len);
                } else {
                    heap_copy = (char *)malloc(len);
                    if (heap_copy) memcpy(heap_copy, src, len);
                }
                sk_rwlock_rdunlock(&srv->rwlock);
                if (len < ZK_SBO_DATA_CAP) {
                    rcache_insert(srv, path, fnv1a_hash(path), stack_copy, len);
                }
                free(path);
                send_zk_response(conn, req_id, ZK_OK, heap_copy ? heap_copy : stack_copy, len);
                free(heap_copy);
                return;
            }
            if (op == ZK_OP_CHILDREN) {
                ProtocolBuffer list_buf;
                proto_buf_init(&list_buf);
                uint32_t cnt = 0;
                for (ZNode *c = n->child; c != NULL; c = c->sibling) cnt++;
                proto_put_u32(&list_buf, cnt);
                for (ZNode *c = n->child; c != NULL; c = c->sibling) {
                    proto_put_string(&list_buf, c->name);
                }
                sk_rwlock_rdunlock(&srv->rwlock);
                free(path);
                send_zk_response(conn, req_id, ZK_OK, (const char *)proto_buf_cdata(&list_buf), list_buf.length);
                freeProtocolBuffer(&list_buf);
                return;
            }
        }
        /* Rewind position by 1 byte so the write-lock path reads watch flag again */
        if (req->position > 0) req->position--;
    }

    sk_rwlock_wrlock(&srv->rwlock);

    if (op == ZK_OP_CREATE) {
        uint8_t mode_u = 0;
        uint32_t dlen = 0;
        uint64_t ttl_ms = 0;
        if (!proto_get_u8(req, &mode_u) || !proto_get_u32(req, &dlen) || dlen > req->length - req->position) {
            sk_rwlock_wrunlock(&srv->rwlock);
            free(path);
            send_zk_response(conn, req_id, ZK_ERR_INVALID, NULL, 0);
            return;
        }
        char *data = dlen ? (char *)malloc(dlen) : NULL;
        if (dlen && (!data || !proto_get_bytes(req, data, dlen))) {
            free(data);
            sk_rwlock_wrunlock(&srv->rwlock);
            free(path);
            send_zk_response(conn, req_id, ZK_ERR_INVALID, NULL, 0);
            return;
        }
        if (req->length - req->position >= 8) proto_get_u64(req, &ttl_ms);
        ZkCreateMode mode = (ZkCreateMode)mode_u;

        char parent_path[512], leaf[128];
        if (split_parent_leaf(path, parent_path, sizeof(parent_path), leaf, sizeof(leaf)) != 0) {
            free(data);
            sk_rwlock_wrunlock(&srv->rwlock);
            free(path);
            send_zk_response(conn, req_id, ZK_ERR_INVALID, NULL, 0);
            return;
        }
        ZNode *parent = znode_find(srv, parent_path);
        if (!parent) {
            free(data);
            sk_rwlock_wrunlock(&srv->rwlock);
            free(path);
            send_zk_response(conn, req_id, ZK_ERR_NO_PARENT, NULL, 0);
            return;
        }
        if (znode_find(srv, path) != NULL) {
            free(data);
            sk_rwlock_wrunlock(&srv->rwlock);
            free(path);
            send_zk_response(conn, req_id, ZK_ERR_EXISTS, NULL, 0);
            return;
        }
        ZNode *created = znode_create(srv, leaf, path, data, dlen, mode, ttl_ms,
                                      mode == ZK_MODE_EPHEMERAL ? conn->fd : SK_INVALID_SOCKET, parent);
        if (created && mode != ZK_MODE_EPHEMERAL) {
            zk_wal_append_locked(srv, ZK_OP_CREATE, (uint8_t)mode, ttl_ms, path, data, dlen);
        }
        free(data);
        if (!created) {
            sk_rwlock_wrunlock(&srv->rwlock);
            free(path);
            send_zk_response(conn, req_id, ZK_ERR_INVALID, NULL, 0);
            return;
        }
        trigger_watches(srv, parent, 1, ZK_EVT_CHILDREN_CHANGED, SK_INVALID_SOCKET);
        notify_persistent_watches(srv, path, ZK_EVT_NODE_CREATED);
        sk_rwlock_wrunlock(&srv->rwlock);
        free(path);
        send_zk_response(conn, req_id, ZK_OK, NULL, 0);
        return;
    }

    if (op == ZK_OP_CREATE_PATH) {
        if (path[0] != '/') {
            sk_rwlock_wrunlock(&srv->rwlock);
            free(path);
            send_zk_response(conn, req_id, ZK_ERR_INVALID, NULL, 0);
            return;
        }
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
                ZNode *child = znode_find(srv, acc);
                if (!child) {
                    child = znode_create(srv, p, acc, "", 0, ZK_MODE_PERSISTENT, 0, SK_INVALID_SOCKET, curr);
                    trigger_watches(srv, curr, 1, ZK_EVT_CHILDREN_CHANGED, SK_INVALID_SOCKET);
                }
                curr = child;
            }
            if (!slash) break;
            p = slash + 1;
        }
        if (curr) zk_wal_append_locked(srv, ZK_OP_CREATE_PATH, 0, 0, path, NULL, 0);
        sk_rwlock_wrunlock(&srv->rwlock);
        free(path);
        send_zk_response(conn, req_id, curr ? ZK_OK : ZK_ERR_INVALID, NULL, 0);
        return;
    }

    if (op == ZK_OP_EXISTS) {
        uint8_t watch = 0;
        proto_get_u8(req, &watch);
        ZNode *n = znode_find(srv, path);
        if (n && watch) znode_add_watch(n, conn->fd, 0);
        sk_rwlock_wrunlock(&srv->rwlock);
        free(path);
        send_zk_response(conn, req_id, n ? ZK_OK : ZK_ERR_NO_NODE, NULL, 0);
        return;
    }

    if (op == ZK_OP_GET) {
        uint8_t watch = 0;
        proto_get_u8(req, &watch);
        ZNode *n = znode_find(srv, path);
        if (!n) {
            sk_rwlock_wrunlock(&srv->rwlock);
            free(path);
            send_zk_response(conn, req_id, ZK_ERR_NO_NODE, NULL, 0);
            return;
        }
        if (watch) znode_add_watch(n, conn->fd, 0);
        size_t len = n->data_len;
        char *copy = len ? (char *)malloc(len) : NULL;
        if (len && copy) memcpy(copy, znode_cdata(n), len);
        sk_rwlock_wrunlock(&srv->rwlock);
        free(path);
        send_zk_response(conn, req_id, ZK_OK, copy, len);
        free(copy);
        return;
    }

    if (op == ZK_OP_SET) {
        uint32_t dlen = 0;
        if (!proto_get_u32(req, &dlen) || dlen > req->length - req->position) {
            sk_rwlock_wrunlock(&srv->rwlock);
            free(path);
            send_zk_response(conn, req_id, ZK_ERR_INVALID, NULL, 0);
            return;
        }
        ZNode *n = znode_find(srv, path);
        if (!n) {
            sk_rwlock_wrunlock(&srv->rwlock);
            free(path);
            send_zk_response(conn, req_id, ZK_ERR_NO_NODE, NULL, 0);
            return;
        }
        char *tmp = dlen ? (char *)malloc(dlen) : NULL;
        if (dlen && (!tmp || !proto_get_bytes(req, tmp, dlen))) {
            free(tmp);
            sk_rwlock_wrunlock(&srv->rwlock);
            free(path);
            send_zk_response(conn, req_id, ZK_ERR_INVALID, NULL, 0);
            return;
        }
        int set_rc = znode_set_payload(n, tmp, dlen);
        if (set_rc == 0) {
            zk_wal_append_locked(srv, ZK_OP_SET, 0, 0, path, tmp, dlen);
            rcache_invalidate_path(srv, path);
        }
        free(tmp);
        if (set_rc != 0) {
            sk_rwlock_wrunlock(&srv->rwlock);
            free(path);
            send_zk_response(conn, req_id, ZK_ERR_INVALID, NULL, 0);
            return;
        }
        n->last_modified_ms = sk_now_ms();
        trigger_watches(srv, n, 0, ZK_EVT_NODE_CHANGED, SK_INVALID_SOCKET);
        notify_persistent_watches(srv, path, ZK_EVT_NODE_CHANGED);
        sk_rwlock_wrunlock(&srv->rwlock);
        free(path);
        send_zk_response(conn, req_id, ZK_OK, NULL, 0);
        return;
    }

    if (op == ZK_OP_DELETE) {
        ZNode *curr = znode_find(srv, path);
        if (!curr || !curr->parent) {
            sk_rwlock_wrunlock(&srv->rwlock);
            free(path);
            send_zk_response(conn, req_id, ZK_ERR_NO_NODE, NULL, 0);
            return;
        }
        ZNode *parent = curr->parent;
        unlink_from_parent(parent, curr);
        trigger_watches(srv, curr, 0, ZK_EVT_NODE_DELETED, SK_INVALID_SOCKET);
        notify_persistent_watches(srv, path, ZK_EVT_NODE_DELETED);
        znode_free_tree(srv, curr);
        zk_wal_append_locked(srv, ZK_OP_DELETE, 0, 0, path, NULL, 0);
        rcache_invalidate_all(srv);
        trigger_watches(srv, parent, 1, ZK_EVT_CHILDREN_CHANGED, SK_INVALID_SOCKET);
        maybe_cleanup_container(srv, parent);
        sk_rwlock_wrunlock(&srv->rwlock);
        free(path);
        send_zk_response(conn, req_id, ZK_OK, NULL, 0);
        return;
    }

    if (op == ZK_OP_ADD_WATCH) {
        uint8_t mode_u = 0;
        proto_get_u8(req, &mode_u);
        int recursive = (mode_u == ZK_WATCH_PERSISTENT_RECURSIVE) ? 1 : 0;
        int found = 0;
        for (size_t i = 0; i < srv->pwatch_count; ++i) {
            if (srv->pwatches[i].fd == conn->fd && strcmp(srv->pwatches[i].path, path) == 0) {
                srv->pwatches[i].recursive = recursive;
                found = 1;
                break;
            }
        }
        if (!found) {
            if (srv->pwatch_count == srv->pwatch_cap) {
                size_t cap = srv->pwatch_cap ? srv->pwatch_cap * 2 : 8;
                ZkPersistentWatch *arr = (ZkPersistentWatch *)realloc(srv->pwatches, cap * sizeof(*arr));
                if (arr) {
                    srv->pwatches = arr;
                    srv->pwatch_cap = cap;
                }
            }
            if (srv->pwatch_count < srv->pwatch_cap) {
                ZkPersistentWatch *pw = &srv->pwatches[srv->pwatch_count++];
                pw->fd = conn->fd;
                strncpy(pw->path, path, sizeof(pw->path) - 1);
                pw->path[sizeof(pw->path) - 1] = '\0';
                pw->recursive = recursive;
            }
        }
        sk_rwlock_wrunlock(&srv->rwlock);
        free(path);
        send_zk_response(conn, req_id, ZK_OK, NULL, 0);
        return;
    }

    if (op == ZK_OP_REMOVE_WATCH) {
        size_t kept = 0;
        for (size_t i = 0; i < srv->pwatch_count; ++i) {
            if (!(srv->pwatches[i].fd == conn->fd && strcmp(srv->pwatches[i].path, path) == 0)) {
                srv->pwatches[kept++] = srv->pwatches[i];
            }
        }
        srv->pwatch_count = kept;
        sk_rwlock_wrunlock(&srv->rwlock);
        free(path);
        send_zk_response(conn, req_id, ZK_OK, NULL, 0);
        return;
    }

    if (op == ZK_OP_RECONFIG) {
        uint32_t dlen = 0;
        if (!proto_get_u32(req, &dlen) || dlen > req->length - req->position) {
            sk_rwlock_wrunlock(&srv->rwlock);
            free(path);
            send_zk_response(conn, req_id, ZK_ERR_INVALID, NULL, 0);
            return;
        }
        ZNode *cfg = znode_find(srv, "/zookeeper/config");
        if (!cfg) {
            sk_rwlock_wrunlock(&srv->rwlock);
            free(path);
            send_zk_response(conn, req_id, ZK_ERR_NO_NODE, NULL, 0);
            return;
        }
        char *tmp = dlen ? (char *)malloc(dlen) : NULL;
        if (dlen && (!tmp || !proto_get_bytes(req, tmp, dlen))) {
            free(tmp);
            sk_rwlock_wrunlock(&srv->rwlock);
            free(path);
            send_zk_response(conn, req_id, ZK_ERR_INVALID, NULL, 0);
            return;
        }
        znode_set_payload(cfg, tmp, dlen);
        zk_wal_append_locked(srv, ZK_OP_RECONFIG, 0, 0, "/zookeeper/config", tmp, dlen);
        rcache_invalidate_path(srv, "/zookeeper/config");
        free(tmp);
        cfg->last_modified_ms = sk_now_ms();
        trigger_watches(srv, cfg, 0, ZK_EVT_NODE_CHANGED, SK_INVALID_SOCKET);
        notify_persistent_watches(srv, "/zookeeper/config", ZK_EVT_NODE_CHANGED);
        sk_rwlock_wrunlock(&srv->rwlock);
        free(path);
        send_zk_response(conn, req_id, ZK_OK, NULL, 0);
        return;
    }

    if (op == ZK_OP_CHILDREN) {
        uint8_t watch = 0;
        proto_get_u8(req, &watch);
        ZNode *n = znode_find(srv, path);
        if (!n) {
            sk_rwlock_wrunlock(&srv->rwlock);
            free(path);
            send_zk_response(conn, req_id, ZK_ERR_NO_NODE, NULL, 0);
            return;
        }
        if (watch) znode_add_watch(n, conn->fd, 1);

        ProtocolBuffer list_buf;
        proto_buf_init(&list_buf);
        uint32_t cnt = 0;
        for (ZNode *c = n->child; c != NULL; c = c->sibling) cnt++;
        proto_put_u32(&list_buf, cnt);
        for (ZNode *c = n->child; c != NULL; c = c->sibling) {
            proto_put_string(&list_buf, c->name);
        }
        sk_rwlock_wrunlock(&srv->rwlock);
        free(path);
        send_zk_response(conn, req_id, ZK_OK, (const char *)proto_buf_cdata(&list_buf), list_buf.length);
        freeProtocolBuffer(&list_buf);
        return;
    }

    sk_rwlock_wrunlock(&srv->rwlock);
    free(path);
    send_zk_response(conn, req_id, ZK_ERR_INVALID, NULL, 0);
}

static void serve_zk_conn(ZkServer *srv, ZkClientConn *conn) {
    sk_socket_set_nodelay(conn->fd, 1);
    while (srv->running) {
        sk_pollfd_t pfd;
        pfd.fd = conn->fd;
        pfd.events = POLLIN;
        pfd.revents = 0;
        int r = sk_poll(&pfd, 1, 50);
        if (r < 0) break;
        if (r == 0) continue;

        ProtocolBuffer frame;
        if (proto_recv_frame(conn->fd, &frame) != 0) break;
        handle_zk_frame(srv, conn, &frame);
        freeProtocolBuffer(&frame);
    }

    sk_socket_t dead = conn->fd;
    sk_rwlock_wrlock(&srv->rwlock);
    remove_watches_for_fd(srv, srv->root, dead);
    cleanup_ephemeral_recursive(srv, srv->root, dead);
    rcache_invalidate_all(srv);
    sk_rwlock_wrunlock(&srv->rwlock);

    sk_mutex_lock(&srv->conn_lock);
    sk_socket_close(conn->fd);
    conn->fd = SK_INVALID_SOCKET;
    conn->in_use = 0;
    sk_mutex_unlock(&srv->conn_lock);
}

static void *zk_worker_loop(void *arg) {
    ZkServer *srv = (ZkServer *)arg;
    while (1) {
        sk_mutex_lock(&srv->q_lock);
        while (srv->q_count == 0 && srv->running) {
            sk_cond_wait(&srv->q_cond, &srv->q_lock);
        }
        if (!srv->running && srv->q_count == 0) {
            sk_mutex_unlock(&srv->q_lock);
            break;
        }
        ZkClientConn *conn = srv->conn_queue[srv->q_head];
        srv->q_head = (srv->q_head + 1) % ZK_MAX_CLIENTS;
        srv->q_count--;
        sk_mutex_unlock(&srv->q_lock);

        serve_zk_conn(srv, conn);
    }
    return NULL;
}

static void *zk_ttl_loop(void *arg) {
    ZkServer *srv = (ZkServer *)arg;
    while (srv->running) {
        sk_sleep_ms(25);
        if (!srv->running) break;
        if (srv->ttl_count > 0) {
            sk_rwlock_wrlock(&srv->rwlock);
            sweep_expired_ttl_nodes(srv, sk_now_ms());
            rcache_invalidate_all(srv);
            sk_rwlock_wrunlock(&srv->rwlock);
        }
    }
    return NULL;
}

static void *zk_accept_loop(void *arg) {
    ZkServer *srv = (ZkServer *)arg;
    while (srv->running) {
        sk_pollfd_t pfd;
        pfd.fd = srv->listen_fd;
        pfd.events = POLLIN;
        pfd.revents = 0;
        int r = sk_poll(&pfd, 1, 50);
        if (r <= 0) continue;

        sk_socket_t cfd = accept(srv->listen_fd, NULL, NULL);
        if (cfd == SK_INVALID_SOCKET) continue;

        ZkClientConn *slot = NULL;
        sk_mutex_lock(&srv->conn_lock);
        for (int i = 0; i < ZK_MAX_CLIENTS; ++i) {
            if (!srv->conns[i].in_use) {
                slot = &srv->conns[i];
                slot->in_use = 1;
                slot->fd = cfd;
                break;
            }
        }
        sk_mutex_unlock(&srv->conn_lock);

        if (!slot) {
            sk_socket_close(cfd);
            continue;
        }

        sk_mutex_lock(&srv->q_lock);
        if (srv->q_count < ZK_MAX_CLIENTS) {
            srv->conn_queue[srv->q_tail] = slot;
            srv->q_tail = (srv->q_tail + 1) % ZK_MAX_CLIENTS;
            srv->q_count++;
            sk_cond_signal(&srv->q_cond);
        } else {
            sk_mutex_lock(&srv->conn_lock);
            slot->in_use = 0;
            slot->fd = SK_INVALID_SOCKET;
            sk_mutex_unlock(&srv->conn_lock);
            sk_socket_close(cfd);
        }
        sk_mutex_unlock(&srv->q_lock);
    }
    return NULL;
}

ZkServer *zk_server_create(const char *host, uint16_t port) {
    ZkServer *srv = (ZkServer *)calloc(1, sizeof(*srv));
    if (!srv) return NULL;
    strncpy(srv->host, (host && host[0]) ? host : "127.0.0.1", sizeof(srv->host) - 1);
    srv->port = port;
    srv->listen_fd = SK_INVALID_SOCKET;
    sk_rwlock_init(&srv->rwlock);
    for (int s = 0; s < ZK_CACHE_STRIPES; ++s) sk_rwlock_init(&srv->rcache[s].lock);
    sk_mutex_init(&srv->conn_lock);
    sk_mutex_init(&srv->q_lock);
    sk_cond_init(&srv->q_cond);
    for (int i = 0; i < ZK_MAX_CLIENTS; ++i) {
        srv->conns[i].fd = SK_INVALID_SOCKET;
        sk_mutex_init(&srv->conns[i].write_lock);
    }
    srv->root = znode_create(srv, "/", "/", "", 0, ZK_MODE_PERSISTENT, 0, SK_INVALID_SOCKET, NULL);
    if (!srv->root) {
        zk_server_destroy(srv);
        return NULL;
    }
    ZNode *zk_sys = znode_create(srv, "zookeeper", "/zookeeper", "", 0, ZK_MODE_PERSISTENT, 0, SK_INVALID_SOCKET, srv->root);
    if (zk_sys) {
        char init_cfg[256];
        snprintf(init_cfg, sizeof(init_cfg), "server.1=%s:%u:participant", srv->host, (unsigned)port);
        znode_create(srv, "config", "/zookeeper/config", init_cfg, strlen(init_cfg),
                     ZK_MODE_PERSISTENT, 0, SK_INVALID_SOCKET, zk_sys);
    }
    return srv;
}

int zk_server_set_wal(ZkServer *srv, const char *wal_path) {
    if (!srv || !wal_path || !wal_path[0]) return -1;
    sk_rwlock_wrlock(&srv->rwlock);
    if (srv->wal_file) {
        fclose(srv->wal_file);
        srv->wal_file = NULL;
    }

    FILE *rf = fopen(wal_path, "rb");
    if (rf) {
        uint8_t hdr[ZK_WAL_HDR_SIZE];
        while (fread(hdr, 1, ZK_WAL_HDR_SIZE, rf) == ZK_WAL_HDR_SIZE) {
            uint64_t zxid = wal_get_u64(hdr);
            uint8_t op = hdr[8];
            uint8_t mode = hdr[9];
            uint64_t ttl_ms = wal_get_u64(hdr + 10);
            uint16_t plen = wal_get_u16(hdr + 18);
            uint32_t dlen = wal_get_u32(hdr + 20);
            uint32_t expected_crc = wal_get_u32(hdr + 24);
            if (plen == 0 || plen > 1024 || dlen > 1024 * 1024) break;

            uint8_t *verify = (uint8_t *)malloc(16 + plen + dlen);
            if (!verify) break;
            memcpy(verify, hdr + 8, 16);
            if (fread(verify + 16, 1, plen + dlen, rf) != (size_t)(plen + dlen)) {
                free(verify);
                break;
            }
            if (sk_crc32(verify, 16 + plen + dlen) != expected_crc) {
                free(verify);
                break;
            }

            char *path = (char *)malloc((size_t)plen + 1);
            if (!path) { free(verify); break; }
            memcpy(path, verify + 16, plen);
            path[plen] = '\0';
            const char *data = (const char *)(verify + 16 + plen);

            if (op == ZK_OP_CREATE) {
                char ppath[512], leaf[128];
                if (split_parent_leaf(path, ppath, sizeof(ppath), leaf, sizeof(leaf)) == 0) {
                    ZNode *parent = znode_find(srv, ppath);
                    if (parent && !znode_find(srv, path)) {
                        znode_create(srv, leaf, path, data, dlen, (ZkCreateMode)mode, ttl_ms, SK_INVALID_SOCKET, parent);
                    }
                }
            } else if (op == ZK_OP_CREATE_PATH) {
                char buf[512], acc[512] = "";
                strncpy(buf, path, sizeof(buf) - 1);
                buf[sizeof(buf) - 1] = '\0';
                ZNode *curr = srv->root;
                char *p = buf + 1;
                while (*p && curr) {
                    char *sl = strchr(p, '/');
                    if (sl) *sl = '\0';
                    if (*p) {
                        strncat(acc, "/", sizeof(acc) - strlen(acc) - 1);
                        strncat(acc, p, sizeof(acc) - strlen(acc) - 1);
                        ZNode *ch = znode_find(srv, acc);
                        if (!ch) ch = znode_create(srv, p, acc, "", 0, ZK_MODE_PERSISTENT, 0, SK_INVALID_SOCKET, curr);
                        curr = ch;
                    }
                    if (!sl) break;
                    p = sl + 1;
                }
            } else if (op == ZK_OP_SET) {
                ZNode *n = znode_find(srv, path);
                if (n) znode_set_payload(n, data, dlen);
            } else if (op == ZK_OP_DELETE) {
                ZNode *n = znode_find(srv, path);
                if (n && n->parent) {
                    unlink_from_parent(n->parent, n);
                    znode_free_tree(srv, n);
                }
            } else if (op == ZK_OP_RECONFIG) {
                ZNode *cfg = znode_find(srv, "/zookeeper/config");
                if (cfg) znode_set_payload(cfg, data, dlen);
            }
            if (zxid > srv->next_zxid) srv->next_zxid = zxid;
            free(path);
            free(verify);
        }
        fclose(rf);
    }

    srv->wal_file = fopen(wal_path, "ab");
    sk_rwlock_wrunlock(&srv->rwlock);
    return srv->wal_file ? 0 : -1;
}

int zk_server_start(ZkServer *srv) {
    if (!srv || srv->started) return -1;
    uint16_t actual_port = srv->port;
    srv->listen_fd = sk_tcp_listen(srv->host, srv->port, 64, &actual_port);
    if (srv->listen_fd == SK_INVALID_SOCKET) return -1;
    srv->port = actual_port;
    srv->running = 1;
    srv->started = 1;

    for (int i = 0; i < ZK_WORKER_THREADS; ++i) {
        sk_thread_create(&srv->workers[i], zk_worker_loop, srv);
    }
    sk_thread_create(&srv->ttl_thread, zk_ttl_loop, srv);
    if (sk_thread_create(&srv->accept_thread, zk_accept_loop, srv) != 0) {
        zk_server_stop(srv);
        return -1;
    }
    return 0;
}

void zk_server_stop(ZkServer *srv) {
    if (!srv || !srv->started) return;
    srv->running = 0;

    sk_mutex_lock(&srv->q_lock);
    sk_cond_broadcast(&srv->q_cond);
    sk_mutex_unlock(&srv->q_lock);

    sk_thread_join(srv->accept_thread);
    sk_thread_join(srv->ttl_thread);
    for (int i = 0; i < ZK_WORKER_THREADS; ++i) {
        sk_thread_join(srv->workers[i]);
    }

    if (srv->listen_fd != SK_INVALID_SOCKET) {
        sk_socket_close(srv->listen_fd);
        srv->listen_fd = SK_INVALID_SOCKET;
    }
    srv->started = 0;
}

void zk_server_destroy(ZkServer *srv) {
    if (!srv) return;
    zk_server_stop(srv);
    if (srv->wal_file) {
        fclose(srv->wal_file);
        srv->wal_file = NULL;
    }
    znode_free_tree(srv, srv->root);
    ZNodeBlock *blk = srv->slab_blocks;
    while (blk) {
        ZNodeBlock *next = blk->next;
        free(blk);
        blk = next;
    }
    free(srv->map_buckets);
    free(srv->ttl_nodes);
    free(srv->pwatches);
    for (int i = 0; i < ZK_MAX_CLIENTS; ++i) {
        if (srv->conns[i].fd != SK_INVALID_SOCKET) sk_socket_close(srv->conns[i].fd);
        sk_mutex_destroy(&srv->conns[i].write_lock);
    }
    sk_rwlock_destroy(&srv->rwlock);
    for (int s = 0; s < ZK_CACHE_STRIPES; ++s) sk_rwlock_destroy(&srv->rcache[s].lock);
    sk_mutex_destroy(&srv->conn_lock);
    sk_mutex_destroy(&srv->q_lock);
    sk_cond_destroy(&srv->q_cond);
    free(srv);
}

uint16_t zk_server_port(const ZkServer *srv) {
    return srv ? srv->port : 0;
}
