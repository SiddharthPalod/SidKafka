#ifndef SIDKAFKA_ZK_INTERNAL_H
#define SIDKAFKA_ZK_INTERNAL_H

#include "zookeeper.h"
#include "protocol.h"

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

    ZNodeBlock *slab_blocks;
    ZNode *free_list;

    PathMapBucket *map_buckets;
    size_t map_cap;
    size_t map_count;
    size_t map_tombstones;

    ZNode **ttl_nodes;
    size_t ttl_count;
    size_t ttl_cap;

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

static inline const char *zk_znode_cdata(const ZNode *n) {
    return n->heap_data ? n->heap_data : n->inline_data;
}

/* ZkStore.c */
uint64_t zk_fnv1a_hash(const char *s);
int zk_znode_set_payload(ZNode *n, const char *data, size_t len);
int zk_rcache_lookup(ZkServer *srv, const char *path, uint64_t h, char *out_buf, size_t *out_len);
void zk_rcache_insert(ZkServer *srv, const char *path, uint64_t h, const char *data, size_t len);
void zk_rcache_invalidate_path(ZkServer *srv, const char *path);
void zk_rcache_invalidate_all(ZkServer *srv);
ZNode *zk_znode_create(ZkServer *srv, const char *name, const char *full_path,
                       const char *data, size_t data_len, ZkCreateMode mode,
                       uint64_t ttl_ms, sk_socket_t owner, ZNode *parent);
void zk_znode_free_tree(ZkServer *srv, ZNode *n);
ZNode *zk_znode_find(const ZkServer *srv, const char *path);
void zk_unlink_from_parent(ZNode *parent, ZNode *target);
int zk_split_parent_leaf(const char *path, char *parent_out, size_t pcap, char *leaf_out, size_t lcap);
ZNode *zk_create_path_locked(ZkServer *srv, const char *path, int notify_watches);

/* ZkWatch.c */
int zk_znode_add_watch(ZNode *n, sk_socket_t fd, int is_child_watch);
void zk_notify_persistent_watches(ZkServer *srv, const char *target_path, ZkEventType evt);
void zk_trigger_watches(ZkServer *srv, ZNode *n, int is_child_watch, ZkEventType evt, sk_socket_t exclude_fd);
void zk_remove_watches_for_fd(ZkServer *srv, ZNode *n, sk_socket_t fd);
void zk_maybe_cleanup_container(ZkServer *srv, ZNode *node);
void zk_cleanup_ephemeral_recursive(ZkServer *srv, ZNode *parent, sk_socket_t owner);
void zk_sweep_expired_ttl_nodes(ZkServer *srv, uint64_t now_ms);

/* ZkWal.c */
void zk_wal_append_locked(ZkServer *srv, uint8_t op, uint8_t mode, uint64_t ttl_ms,
                          const char *path, const char *data, uint32_t dlen);

/* ZkRpc.c */
void zk_handle_frame(ZkServer *srv, ZkClientConn *conn, ProtocolBuffer *req);

#endif /* SIDKAFKA_ZK_INTERNAL_H */
