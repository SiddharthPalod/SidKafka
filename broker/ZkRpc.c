#include "zk_internal.h"

#include <stdlib.h>
#include <string.h>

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

static void encode_children_buf(ZNode *n, ProtocolBuffer *out) {
    proto_buf_init(out);
    uint32_t cnt = 0;
    for (ZNode *c = n->child; c != NULL; c = c->sibling) cnt++;
    proto_put_u32(out, cnt);
    for (ZNode *c = n->child; c != NULL; c = c->sibling) proto_put_string(out, c->name);
}

static int try_fast_read(ZkServer *srv, ZkClientConn *conn, uint8_t op, uint32_t req_id,
                         const char *path, ProtocolBuffer *req) {
    uint8_t watch = 0;
    proto_get_u8(req, &watch);
    if (watch) {
        if (req->position > 0) req->position--;
        return 0;
    }
    if (op == ZK_OP_GET) {
        char stack_copy[ZK_SBO_DATA_CAP];
        size_t len = 0;
        if (zk_rcache_lookup(srv, path, zk_fnv1a_hash(path), stack_copy, &len)) {
            send_zk_response(conn, req_id, ZK_OK, stack_copy, len);
            return 1;
        }
    }
    sk_rwlock_rdlock(&srv->rwlock);
    ZNode *n = zk_znode_find(srv, path);
    if (!n) {
        sk_rwlock_rdunlock(&srv->rwlock);
        send_zk_response(conn, req_id, ZK_ERR_NO_NODE, NULL, 0);
        return 1;
    }
    if (op == ZK_OP_EXISTS) {
        sk_rwlock_rdunlock(&srv->rwlock);
        send_zk_response(conn, req_id, ZK_OK, NULL, 0);
        return 1;
    }
    if (op == ZK_OP_GET) {
        char stack_copy[ZK_SBO_DATA_CAP], *heap_copy = NULL;
        const char *src = zk_znode_cdata(n);
        size_t len = n->data_len;
        if (len < ZK_SBO_DATA_CAP) { if (len > 0) memcpy(stack_copy, src, len); }
        else { heap_copy = (char *)malloc(len); if (heap_copy) memcpy(heap_copy, src, len); }
        sk_rwlock_rdunlock(&srv->rwlock);
        if (len < ZK_SBO_DATA_CAP) zk_rcache_insert(srv, path, zk_fnv1a_hash(path), stack_copy, len);
        send_zk_response(conn, req_id, ZK_OK, heap_copy ? heap_copy : stack_copy, len);
        free(heap_copy);
        return 1;
    }
    ProtocolBuffer list_buf;
    encode_children_buf(n, &list_buf);
    sk_rwlock_rdunlock(&srv->rwlock);
    send_zk_response(conn, req_id, ZK_OK, (const char *)proto_buf_cdata(&list_buf), list_buf.length);
    freeProtocolBuffer(&list_buf);
    return 1;
}

static int32_t handle_create(ZkServer *srv, ZkClientConn *conn, const char *path, ProtocolBuffer *req) {
    uint8_t mode_u = 0;
    uint32_t dlen = 0;
    uint64_t ttl_ms = 0;
    if (!proto_get_u8(req, &mode_u) || !proto_get_u32(req, &dlen) || dlen > req->length - req->position) return ZK_ERR_INVALID;
    char *data = dlen ? (char *)malloc(dlen) : NULL;
    if (dlen && (!data || !proto_get_bytes(req, data, dlen))) { free(data); return ZK_ERR_INVALID; }
    if (req->length - req->position >= 8) proto_get_u64(req, &ttl_ms);

    char parent_path[512], leaf[128];
    if (zk_split_parent_leaf(path, parent_path, sizeof(parent_path), leaf, sizeof(leaf)) != 0) {
        free(data); return ZK_ERR_INVALID;
    }
    ZNode *parent = zk_znode_find(srv, parent_path);
    if (!parent) { free(data); return ZK_ERR_NO_PARENT; }
    if (zk_znode_find(srv, path) != NULL) { free(data); return ZK_ERR_EXISTS; }

    ZkCreateMode mode = (ZkCreateMode)mode_u;
    ZNode *created = zk_znode_create(srv, leaf, path, data, dlen, mode, ttl_ms,
                                     mode == ZK_MODE_EPHEMERAL ? conn->fd : SK_INVALID_SOCKET, parent);
    if (created && mode != ZK_MODE_EPHEMERAL) zk_wal_append_locked(srv, ZK_OP_CREATE, mode_u, ttl_ms, path, data, dlen);
    free(data);
    if (!created) return ZK_ERR_INVALID;

    zk_trigger_watches(srv, parent, 1, ZK_EVT_CHILDREN_CHANGED, SK_INVALID_SOCKET);
    zk_notify_persistent_watches(srv, path, ZK_EVT_NODE_CREATED);
    return ZK_OK;
}

static int32_t handle_set(ZkServer *srv, const char *path, ProtocolBuffer *req, uint8_t wal_op) {
    uint32_t dlen = 0;
    if (!proto_get_u32(req, &dlen) || dlen > req->length - req->position) return ZK_ERR_INVALID;
    ZNode *n = zk_znode_find(srv, path);
    if (!n) return ZK_ERR_NO_NODE;

    char *tmp = dlen ? (char *)malloc(dlen) : NULL;
    if (dlen && (!tmp || !proto_get_bytes(req, tmp, dlen))) { free(tmp); return ZK_ERR_INVALID; }
    int rc = zk_znode_set_payload(n, tmp, dlen);
    if (rc == 0) {
        zk_wal_append_locked(srv, wal_op, 0, 0, path, tmp, dlen);
        zk_rcache_invalidate_path(srv, path);
    }
    free(tmp);
    if (rc != 0) return ZK_ERR_INVALID;

    n->last_modified_ms = sk_now_ms();
    zk_trigger_watches(srv, n, 0, ZK_EVT_NODE_CHANGED, SK_INVALID_SOCKET);
    zk_notify_persistent_watches(srv, path, ZK_EVT_NODE_CHANGED);
    return ZK_OK;
}

static int32_t handle_delete(ZkServer *srv, const char *path) {
    ZNode *curr = zk_znode_find(srv, path);
    if (!curr || !curr->parent) return ZK_ERR_NO_NODE;
    ZNode *parent = curr->parent;
    zk_unlink_from_parent(parent, curr);
    zk_trigger_watches(srv, curr, 0, ZK_EVT_NODE_DELETED, SK_INVALID_SOCKET);
    zk_notify_persistent_watches(srv, path, ZK_EVT_NODE_DELETED);
    zk_znode_free_tree(srv, curr);
    zk_wal_append_locked(srv, ZK_OP_DELETE, 0, 0, path, NULL, 0);
    zk_rcache_invalidate_all(srv);
    zk_trigger_watches(srv, parent, 1, ZK_EVT_CHILDREN_CHANGED, SK_INVALID_SOCKET);
    zk_maybe_cleanup_container(srv, parent);
    return ZK_OK;
}

static int32_t handle_add_watch(ZkServer *srv, ZkClientConn *conn, const char *path, ProtocolBuffer *req) {
    uint8_t mode_u = 0;
    proto_get_u8(req, &mode_u);
    int recursive = (mode_u == ZK_WATCH_PERSISTENT_RECURSIVE) ? 1 : 0;
    for (size_t i = 0; i < srv->pwatch_count; ++i) {
        if (srv->pwatches[i].fd == conn->fd && strcmp(srv->pwatches[i].path, path) == 0) {
            srv->pwatches[i].recursive = recursive;
            return ZK_OK;
        }
    }
    if (srv->pwatch_count == srv->pwatch_cap) {
        size_t cap = srv->pwatch_cap ? srv->pwatch_cap * 2 : 8;
        ZkPersistentWatch *arr = (ZkPersistentWatch *)realloc(srv->pwatches, cap * sizeof(*arr));
        if (!arr) return ZK_ERR_INVALID;
        srv->pwatches = arr;
        srv->pwatch_cap = cap;
    }
    ZkPersistentWatch *pw = &srv->pwatches[srv->pwatch_count++];
    pw->fd = conn->fd;
    strncpy(pw->path, path, sizeof(pw->path) - 1);
    pw->path[sizeof(pw->path) - 1] = '\0';
    pw->recursive = recursive;
    return ZK_OK;
}

void zk_handle_frame(ZkServer *srv, ZkClientConn *conn, ProtocolBuffer *req) {
    uint8_t op = 0;
    uint32_t req_id = 0;
    char *path = NULL;
    if (!proto_get_u8(req, &op) || !proto_get_u32(req, &req_id) || !(path = proto_get_string(req))) {
        free(path);
        send_zk_response(conn, req_id, ZK_ERR_INVALID, NULL, 0);
        return;
    }
    if (op == ZK_OP_PING) { free(path); send_zk_response(conn, req_id, ZK_OK, NULL, 0); return; }
    if ((op == ZK_OP_GET || op == ZK_OP_EXISTS || op == ZK_OP_CHILDREN) &&
        try_fast_read(srv, conn, op, req_id, path, req)) {
        free(path);
        return;
    }

    sk_rwlock_wrlock(&srv->rwlock);
    int32_t status = ZK_ERR_INVALID;
    if (op == ZK_OP_CREATE) {
        status = handle_create(srv, conn, path, req);
    } else if (op == ZK_OP_CREATE_PATH) {
        ZNode *curr = zk_create_path_locked(srv, path, 1);
        if (curr) zk_wal_append_locked(srv, ZK_OP_CREATE_PATH, 0, 0, path, NULL, 0);
        status = curr ? ZK_OK : ZK_ERR_INVALID;
    } else if (op == ZK_OP_EXISTS) {
        uint8_t watch = 0; proto_get_u8(req, &watch);
        ZNode *n = zk_znode_find(srv, path);
        if (n && watch) zk_znode_add_watch(n, conn->fd, 0);
        status = n ? ZK_OK : ZK_ERR_NO_NODE;
    } else if (op == ZK_OP_GET) {
        uint8_t watch = 0; proto_get_u8(req, &watch);
        ZNode *n = zk_znode_find(srv, path);
        if (!n) {
            sk_rwlock_wrunlock(&srv->rwlock); free(path);
            send_zk_response(conn, req_id, ZK_ERR_NO_NODE, NULL, 0);
            return;
        }
        if (watch) zk_znode_add_watch(n, conn->fd, 0);
        size_t len = n->data_len;
        char *copy = len ? (char *)malloc(len) : NULL;
        if (len && copy) memcpy(copy, zk_znode_cdata(n), len);
        sk_rwlock_wrunlock(&srv->rwlock); free(path);
        send_zk_response(conn, req_id, ZK_OK, copy, len);
        free(copy);
        return;
    } else if (op == ZK_OP_SET) {
        status = handle_set(srv, path, req, ZK_OP_SET);
    } else if (op == ZK_OP_RECONFIG) {
        status = handle_set(srv, "/zookeeper/config", req, ZK_OP_RECONFIG);
    } else if (op == ZK_OP_DELETE) {
        status = handle_delete(srv, path);
    } else if (op == ZK_OP_ADD_WATCH) {
        status = handle_add_watch(srv, conn, path, req);
    } else if (op == ZK_OP_REMOVE_WATCH) {
        size_t kept = 0;
        for (size_t i = 0; i < srv->pwatch_count; ++i) {
            if (!(srv->pwatches[i].fd == conn->fd && strcmp(srv->pwatches[i].path, path) == 0)) {
                srv->pwatches[kept++] = srv->pwatches[i];
            }
        }
        srv->pwatch_count = kept;
        status = ZK_OK;
    } else if (op == ZK_OP_CHILDREN) {
        uint8_t watch = 0; proto_get_u8(req, &watch);
        ZNode *n = zk_znode_find(srv, path);
        if (!n) {
            sk_rwlock_wrunlock(&srv->rwlock); free(path);
            send_zk_response(conn, req_id, ZK_ERR_NO_NODE, NULL, 0);
            return;
        }
        if (watch) zk_znode_add_watch(n, conn->fd, 1);
        ProtocolBuffer list_buf;
        encode_children_buf(n, &list_buf);
        sk_rwlock_wrunlock(&srv->rwlock); free(path);
        send_zk_response(conn, req_id, ZK_OK, (const char *)proto_buf_cdata(&list_buf), list_buf.length);
        freeProtocolBuffer(&list_buf);
        return;
    }
    sk_rwlock_wrunlock(&srv->rwlock);
    free(path);
    send_zk_response(conn, req_id, status, NULL, 0);
}
