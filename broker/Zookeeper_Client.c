#include "zk_client.h"
#include "protocol.h"

#include <stdlib.h>
#include <string.h>

typedef struct {
    char path[512];
    int is_child_watch;
    ZkWatchMode watch_mode;
    ZkNodeWatchCb node_cb;
    ZkChildrenWatchCb children_cb;
    void *ctx;
} ClientWatchEntry;

typedef struct {
    ZkEventType evt;
    char path[512];
} ZkEventItem;

#define ZK_EVENT_QUEUE_CAP 128
#define ZK_MAX_INFLIGHT 64

typedef struct {
    int in_use;
    int ready;
    uint32_t req_id;
    int32_t status;
    uint8_t *data;
    size_t len;
    sk_cond_t cond;
} PendingReq;

struct ZkClient {
    char host[128];
    uint16_t port;
    sk_socket_t sock;
    sk_mutex_t send_lock;
    sk_mutex_t resp_lock;
    sk_cond_t slot_free_cond;
    sk_thread_t reader_thread;
    sk_thread_t watch_thread;
    volatile int running;
    int connected;
    int is_local_session;

    uint32_t next_req_id;
    PendingReq pending[ZK_MAX_INFLIGHT];

    sk_mutex_t watch_lock;
    ClientWatchEntry *watches;
    size_t watch_count;
    size_t watch_cap;

    sk_mutex_t evt_lock;
    sk_cond_t evt_cond;
    ZkEventItem evt_queue[ZK_EVENT_QUEUE_CAP];
    size_t evt_head;
    size_t evt_tail;
    size_t evt_count;
};

static void register_watch_entry(ZkClient *c, const char *path, int is_child, ZkWatchMode mode,
                                 ZkNodeWatchCb node_cb, ZkChildrenWatchCb children_cb, void *ctx) {
    sk_mutex_lock(&c->watch_lock);
    for (size_t i = 0; i < c->watch_count; ++i) {
        if (strcmp(c->watches[i].path, path) == 0 && c->watches[i].is_child_watch == is_child) {
            c->watches[i].watch_mode = mode;
            c->watches[i].node_cb = node_cb;
            c->watches[i].children_cb = children_cb;
            c->watches[i].ctx = ctx;
            sk_mutex_unlock(&c->watch_lock);
            return;
        }
    }
    if (c->watch_count == c->watch_cap) {
        size_t cap = c->watch_cap ? c->watch_cap * 2 : 8;
        ClientWatchEntry *arr = (ClientWatchEntry *)realloc(c->watches, cap * sizeof(*arr));
        if (!arr) {
            sk_mutex_unlock(&c->watch_lock);
            return;
        }
        c->watches = arr;
        c->watch_cap = cap;
    }
    ClientWatchEntry *e = &c->watches[c->watch_count++];
    memset(e, 0, sizeof(*e));
    strncpy(e->path, path, sizeof(e->path) - 1);
    e->is_child_watch = is_child;
    e->watch_mode = mode;
    e->node_cb = node_cb;
    e->children_cb = children_cb;
    e->ctx = ctx;
    sk_mutex_unlock(&c->watch_lock);
}

static int send_rpc(ZkClient *c, const ProtocolBuffer *req, uint32_t req_id,
                    int32_t *out_status, uint8_t **out_data, size_t *out_len) {
    if (!c || !c->connected) return -1;

    sk_mutex_lock(&c->resp_lock);
    int slot_idx = -1;
    uint64_t slot_deadline = sk_now_ms() + 5000;
    while (c->running) {
        for (int i = 0; i < ZK_MAX_INFLIGHT; ++i) {
            if (!c->pending[i].in_use) {
                slot_idx = i;
                break;
            }
        }
        if (slot_idx >= 0) break;
        uint64_t now = sk_now_ms();
        if (now >= slot_deadline) break;
        sk_cond_timedwait(&c->slot_free_cond, &c->resp_lock, (uint32_t)(slot_deadline - now));
    }
    if (slot_idx < 0) {
        sk_mutex_unlock(&c->resp_lock);
        return -1;
    }
    PendingReq *slot = &c->pending[slot_idx];
    slot->in_use = 1;
    slot->ready = 0;
    slot->req_id = req_id;
    slot->status = ZK_ERR_INVALID;
    free(slot->data);
    slot->data = NULL;
    slot->len = 0;
    sk_mutex_unlock(&c->resp_lock);

    sk_mutex_lock(&c->send_lock);
    int send_rc = proto_send_frame(c->sock, req);
    sk_mutex_unlock(&c->send_lock);

    if (send_rc != 0) {
        sk_mutex_lock(&c->resp_lock);
        slot->in_use = 0;
        sk_cond_signal(&c->slot_free_cond);
        sk_mutex_unlock(&c->resp_lock);
        return -1;
    }

    sk_mutex_lock(&c->resp_lock);
    uint64_t deadline = sk_now_ms() + 5000;
    while (!slot->ready && c->running) {
        uint64_t now = sk_now_ms();
        if (now >= deadline) break;
        sk_cond_timedwait(&slot->cond, &c->resp_lock, (uint32_t)(deadline - now));
    }
    int ok = slot->ready;
    if (ok) {
        if (out_status) *out_status = slot->status;
        if (out_data) {
            *out_data = slot->data;
            slot->data = NULL;
        } else {
            free(slot->data);
            slot->data = NULL;
        }
        if (out_len) *out_len = slot->len;
    } else {
        free(slot->data);
        slot->data = NULL;
    }
    slot->len = 0;
    slot->in_use = 0;
    sk_cond_signal(&c->slot_free_cond);
    sk_mutex_unlock(&c->resp_lock);
    return ok ? 0 : -1;
}

static int match_watch_path(const ClientWatchEntry *w, const char *path) {
    if (strcmp(w->path, path) == 0) return 1;
    if (w->watch_mode != ZK_WATCH_PERSISTENT_RECURSIVE) return 0;
    if (strcmp(w->path, "/") == 0) return 1;
    size_t wlen = strlen(w->path);
    return strncmp(path, w->path, wlen) == 0 && path[wlen] == '/';
}

static void dispatch_watch_event(ZkClient *c, ZkEventType evt, const char *path) {
    ClientWatchEntry matched = {0};
    int found = 0;
    int is_child = (evt == ZK_EVT_CHILDREN_CHANGED);

    sk_mutex_lock(&c->watch_lock);
    for (size_t i = 0; i < c->watch_count; ++i) {
        if (c->watches[i].is_child_watch == is_child && match_watch_path(&c->watches[i], path)) {
            matched = c->watches[i];
            if (c->watches[i].watch_mode == ZK_WATCH_ONESHOT) {
                c->watches[i] = c->watches[--c->watch_count];
            }
            found = 1;
            break;
        }
        if (!is_child && c->watches[i].watch_mode != ZK_WATCH_ONESHOT && match_watch_path(&c->watches[i], path)) {
            matched = c->watches[i];
            found = 1;
            break;
        }
    }
    sk_mutex_unlock(&c->watch_lock);

    if (!found) return;
    if (is_child && matched.children_cb) {
        char **children = NULL;
        size_t count = 0;
        if (zk_get_children(c, path, &children, &count) == 0) {
            zk_watch_children(c, path, matched.children_cb, matched.ctx);
            matched.children_cb(path, children, count, matched.ctx);
            zk_free_children(children, count);
        }
    } else if (matched.node_cb) {
        matched.node_cb(evt, path, matched.ctx);
    }
}

static void *zk_watch_loop(void *arg) {
    ZkClient *c = (ZkClient *)arg;
    while (1) {
        sk_mutex_lock(&c->evt_lock);
        while (c->evt_count == 0 && c->running) {
            sk_cond_wait(&c->evt_cond, &c->evt_lock);
        }
        if (!c->running && c->evt_count == 0) {
            sk_mutex_unlock(&c->evt_lock);
            break;
        }
        ZkEventItem item = c->evt_queue[c->evt_head];
        c->evt_head = (c->evt_head + 1) % ZK_EVENT_QUEUE_CAP;
        c->evt_count--;
        sk_mutex_unlock(&c->evt_lock);

        dispatch_watch_event(c, item.evt, item.path);
    }
    return NULL;
}

static void enqueue_watch_event(ZkClient *c, ZkEventType evt, const char *path) {
    sk_mutex_lock(&c->evt_lock);
    if (c->evt_count < ZK_EVENT_QUEUE_CAP) {
        ZkEventItem *item = &c->evt_queue[c->evt_tail];
        item->evt = evt;
        strncpy(item->path, path, sizeof(item->path) - 1);
        item->path[sizeof(item->path) - 1] = '\0';
        c->evt_tail = (c->evt_tail + 1) % ZK_EVENT_QUEUE_CAP;
        c->evt_count++;
        sk_cond_signal(&c->evt_cond);
    }
    sk_mutex_unlock(&c->evt_lock);
}

static void *zk_reader_loop(void *arg) {
    ZkClient *c = (ZkClient *)arg;
    while (c->running) {
        sk_pollfd_t pfd;
        pfd.fd = c->sock;
        pfd.events = POLLIN;
        pfd.revents = 0;
        int r = sk_poll(&pfd, 1, 50);
        if (r < 0) break;
        if (r == 0) continue;

        ProtocolBuffer frame;
        if (proto_recv_frame(c->sock, &frame) != 0) {
            break;
        }
        uint8_t op = 0;
        if (!proto_get_u8(&frame, &op)) {
            freeProtocolBuffer(&frame);
            continue;
        }
        if (op == ZK_OP_RESPONSE) {
            uint32_t req_id = 0, status_u = 0, dlen = 0;
            if (proto_get_u32(&frame, &req_id) &&
                proto_get_u32(&frame, &status_u) &&
                proto_get_u32(&frame, &dlen) &&
                dlen <= frame.length - frame.position) {
                uint8_t *copy = dlen ? (uint8_t *)malloc(dlen + 1) : NULL;
                if (!dlen || (copy && proto_get_bytes(&frame, copy, dlen))) {
                    if (copy) copy[dlen] = '\0';
                    sk_mutex_lock(&c->resp_lock);
                    int delivered = 0;
                    for (int i = 0; i < ZK_MAX_INFLIGHT; ++i) {
                        if (c->pending[i].in_use && c->pending[i].req_id == req_id) {
                            c->pending[i].status = (int32_t)status_u;
                            free(c->pending[i].data);
                            c->pending[i].data = copy;
                            c->pending[i].len = dlen;
                            c->pending[i].ready = 1;
                            sk_cond_signal(&c->pending[i].cond);
                            delivered = 1;
                            break;
                        }
                    }
                    if (!delivered) free(copy);
                    sk_mutex_unlock(&c->resp_lock);
                } else {
                    free(copy);
                }
            }
        } else if (op == ZK_OP_EVENT) {
            uint8_t evt_u = 0;
            char *path = NULL;
            if (proto_get_u8(&frame, &evt_u) && (path = proto_get_string(&frame)) != NULL) {
                enqueue_watch_event(c, (ZkEventType)evt_u, path);
                free(path);
            }
        }
        freeProtocolBuffer(&frame);
    }

    sk_mutex_lock(&c->resp_lock);
    c->running = 0;
    c->connected = 0;
    sk_cond_broadcast(&c->slot_free_cond);
    for (int i = 0; i < ZK_MAX_INFLIGHT; ++i) {
        if (c->pending[i].in_use) sk_cond_broadcast(&c->pending[i].cond);
    }
    sk_mutex_unlock(&c->resp_lock);

    sk_mutex_lock(&c->evt_lock);
    sk_cond_broadcast(&c->evt_cond);
    sk_mutex_unlock(&c->evt_lock);
    return NULL;
}

ZkClient *zk_client_create(const char *host, uint16_t port) {
    ZkClient *c = (ZkClient *)calloc(1, sizeof(*c));
    if (!c) return NULL;
    strncpy(c->host, (host && host[0]) ? host : "127.0.0.1", sizeof(c->host) - 1);
    c->port = port;
    c->sock = SK_INVALID_SOCKET;
    c->next_req_id = 1;
    sk_mutex_init(&c->send_lock);
    sk_mutex_init(&c->resp_lock);
    sk_cond_init(&c->slot_free_cond);
    for (int i = 0; i < ZK_MAX_INFLIGHT; ++i) sk_cond_init(&c->pending[i].cond);
    sk_mutex_init(&c->watch_lock);
    sk_mutex_init(&c->evt_lock);
    sk_cond_init(&c->evt_cond);
    return c;
}

int zk_client_connect(ZkClient *c) {
    if (!c || c->connected) return -1;
    c->sock = sk_tcp_connect(c->host, c->port, 3000);
    if (c->sock == SK_INVALID_SOCKET) return -1;
    c->running = 1;
    c->connected = 1;
    if (sk_thread_create(&c->watch_thread, zk_watch_loop, c) != 0) {
        c->running = 0;
        c->connected = 0;
        sk_socket_close(c->sock);
        c->sock = SK_INVALID_SOCKET;
        return -1;
    }
    if (sk_thread_create(&c->reader_thread, zk_reader_loop, c) != 0) {
        c->running = 0;
        c->connected = 0;
        sk_mutex_lock(&c->evt_lock);
        sk_cond_broadcast(&c->evt_cond);
        sk_mutex_unlock(&c->evt_lock);
        sk_thread_join(c->watch_thread);
        sk_socket_close(c->sock);
        c->sock = SK_INVALID_SOCKET;
        return -1;
    }

    zk_create_path(c, "/brokers/ids");
    zk_create_path(c, "/topics");
    return 0;
}

void zk_client_close(ZkClient *c) {
    if (!c || !c->connected) return;
    c->running = 0;
    c->connected = 0;
    if (c->sock != SK_INVALID_SOCKET) {
        sk_socket_close(c->sock);
        c->sock = SK_INVALID_SOCKET;
    }
    sk_mutex_lock(&c->evt_lock);
    sk_cond_broadcast(&c->evt_cond);
    sk_mutex_unlock(&c->evt_lock);
    sk_thread_join(c->reader_thread);
    sk_thread_join(c->watch_thread);
}

void zk_client_destroy(ZkClient *c) {
    if (!c) return;
    zk_client_close(c);
    for (int i = 0; i < ZK_MAX_INFLIGHT; ++i) {
        free(c->pending[i].data);
        sk_cond_destroy(&c->pending[i].cond);
    }
    free(c->watches);
    sk_mutex_destroy(&c->send_lock);
    sk_mutex_destroy(&c->resp_lock);
    sk_cond_destroy(&c->slot_free_cond);
    sk_mutex_destroy(&c->watch_lock);
    sk_mutex_destroy(&c->evt_lock);
    sk_cond_destroy(&c->evt_cond);
    free(c);
}

ZkClient *zk_client_create_local(const char *host, uint16_t port) {
    ZkClient *c = zk_client_create(host, port);
    if (c) c->is_local_session = 1;
    return c;
}

int zk_client_is_connected(const ZkClient *c) {
    return c && c->connected;
}

int zk_client_is_local_session(const ZkClient *c) {
    return c ? c->is_local_session : 0;
}

static uint32_t alloc_req_id(ZkClient *c) {
    sk_mutex_lock(&c->resp_lock);
    uint32_t rid = c->next_req_id++;
    sk_mutex_unlock(&c->resp_lock);
    return rid;
}

int zk_ping(ZkClient *c) {
    if (!c) return -1;
    uint32_t rid = alloc_req_id(c);
    ProtocolBuffer b;
    proto_buf_init(&b);
    proto_put_u8(&b, ZK_OP_PING);
    proto_put_u32(&b, rid);
    proto_put_string(&b, "/");
    int32_t st = ZK_ERR_INVALID;
    int rc = send_rpc(c, &b, rid, &st, NULL, NULL);
    freeProtocolBuffer(&b);
    return (rc == 0 && st == ZK_OK) ? 0 : -1;
}

int zk_create_path(ZkClient *c, const char *path) {
    if (!c || !path) return -1;
    uint32_t rid = alloc_req_id(c);
    ProtocolBuffer b;
    proto_buf_init(&b);
    proto_put_u8(&b, ZK_OP_CREATE_PATH);
    proto_put_u32(&b, rid);
    proto_put_string(&b, path);
    int32_t st = ZK_ERR_INVALID;
    int rc = send_rpc(c, &b, rid, &st, NULL, NULL);
    freeProtocolBuffer(&b);
    return (rc == 0 && st == ZK_OK) ? 0 : -1;
}

static int zk_create_node(ZkClient *c, const char *path, const char *data, ZkCreateMode mode, uint64_t ttl_ms) {
    if (!c || !path) return -1;
    uint32_t rid = alloc_req_id(c);
    uint32_t dlen = data ? (uint32_t)strlen(data) : 0;
    ProtocolBuffer b;
    proto_buf_init(&b);
    proto_put_u8(&b, ZK_OP_CREATE);
    proto_put_u32(&b, rid);
    proto_put_string(&b, path);
    proto_put_u8(&b, (uint8_t)mode);
    proto_put_u32(&b, dlen);
    proto_put_bytes(&b, data, dlen);
    proto_put_u64(&b, ttl_ms);
    int32_t st = ZK_ERR_INVALID;
    int rc = send_rpc(c, &b, rid, &st, NULL, NULL);
    freeProtocolBuffer(&b);
    if (rc != 0) return -1;
    return st;
}

int zk_create_persistent(ZkClient *c, const char *path, const char *data) {
    int st = zk_create_node(c, path, data, ZK_MODE_PERSISTENT, 0);
    if (st == ZK_ERR_EXISTS) {
        return zk_set_data(c, path, data);
    }
    return st == ZK_OK ? 0 : -1;
}

int zk_create_ephemeral(ZkClient *c, const char *path, const char *data) {
    return zk_create_node(c, path, data, ZK_MODE_EPHEMERAL, 0) == ZK_OK ? 0 : -1;
}

int zk_create_container(ZkClient *c, const char *path, const char *data) {
    return zk_create_node(c, path, data, ZK_MODE_CONTAINER, 0) == ZK_OK ? 0 : -1;
}

int zk_create_ttl(ZkClient *c, const char *path, const char *data, uint64_t ttl_ms) {
    return zk_create_node(c, path, data, ZK_MODE_TTL, ttl_ms) == ZK_OK ? 0 : -1;
}

int zk_exists(ZkClient *c, const char *path) {
    if (!c || !path) return 0;
    uint32_t rid = alloc_req_id(c);
    ProtocolBuffer b;
    proto_buf_init(&b);
    proto_put_u8(&b, ZK_OP_EXISTS);
    proto_put_u32(&b, rid);
    proto_put_string(&b, path);
    proto_put_u8(&b, 0);
    int32_t st = ZK_ERR_INVALID;
    int rc = send_rpc(c, &b, rid, &st, NULL, NULL);
    freeProtocolBuffer(&b);
    return (rc == 0 && st == ZK_OK) ? 1 : 0;
}

int zk_get_data(ZkClient *c, const char *path, char **out_data) {
    if (!c || !path || !out_data) return -1;
    *out_data = NULL;
    uint32_t rid = alloc_req_id(c);
    ProtocolBuffer b;
    proto_buf_init(&b);
    proto_put_u8(&b, ZK_OP_GET);
    proto_put_u32(&b, rid);
    proto_put_string(&b, path);
    proto_put_u8(&b, 0);
    int32_t st = ZK_ERR_INVALID;
    uint8_t *data = NULL;
    size_t len = 0;
    int rc = send_rpc(c, &b, rid, &st, &data, &len);
    freeProtocolBuffer(&b);
    if (rc == 0 && st == ZK_OK) {
        if (!data) {
            data = (uint8_t *)calloc(1, 1);
        }
        *out_data = (char *)data;
        return 0;
    }
    free(data);
    return -1;
}

int zk_get_data_batch(ZkClient *c, const char **paths, char **out_values, size_t count) {
    if (!c || !c->connected || !paths || !out_values) return -1;
    for (size_t i = 0; i < count; ++i) out_values[i] = NULL;

    size_t done = 0;
    while (done < count) {
        size_t chunk = (count - done) > 32 ? 32 : (count - done);
        int slots[32];
        uint32_t rids[32];

        sk_mutex_lock(&c->resp_lock);
        for (size_t i = 0; i < chunk; ++i) {
            int sidx = -1;
            uint64_t dl = sk_now_ms() + 5000;
            while (c->running) {
                for (int s = 0; s < ZK_MAX_INFLIGHT; ++s) {
                    if (!c->pending[s].in_use) { sidx = s; break; }
                }
                if (sidx >= 0) break;
                uint64_t now = sk_now_ms();
                if (now >= dl) break;
                sk_cond_timedwait(&c->slot_free_cond, &c->resp_lock, (uint32_t)(dl - now));
            }
            if (sidx < 0) {
                for (size_t k = 0; k < i; ++k) c->pending[slots[k]].in_use = 0;
                sk_cond_broadcast(&c->slot_free_cond);
                sk_mutex_unlock(&c->resp_lock);
                return -1;
            }
            PendingReq *slot = &c->pending[sidx];
            slot->in_use = 1;
            slot->ready = 0;
            slot->req_id = c->next_req_id++;
            slot->status = ZK_ERR_INVALID;
            free(slot->data);
            slot->data = NULL;
            slot->len = 0;
            slots[i] = sidx;
            rids[i] = slot->req_id;
        }
        sk_mutex_unlock(&c->resp_lock);

        sk_mutex_lock(&c->send_lock);
        int send_ok = 1;
        for (size_t i = 0; i < chunk; ++i) {
            ProtocolBuffer b;
            proto_buf_init(&b);
            proto_put_u8(&b, ZK_OP_GET);
            proto_put_u32(&b, rids[i]);
            proto_put_string(&b, paths[done + i]);
            proto_put_u8(&b, 0);
            if (proto_send_frame(c->sock, &b) != 0) send_ok = 0;
            freeProtocolBuffer(&b);
            if (!send_ok) break;
        }
        sk_mutex_unlock(&c->send_lock);

        sk_mutex_lock(&c->resp_lock);
        int ok = send_ok;
        uint64_t dl = sk_now_ms() + 5000;
        for (size_t i = 0; i < chunk; ++i) {
            PendingReq *slot = &c->pending[slots[i]];
            while (ok && !slot->ready && c->running) {
                uint64_t now = sk_now_ms();
                if (now >= dl) break;
                sk_cond_timedwait(&slot->cond, &c->resp_lock, (uint32_t)(dl - now));
            }
            if (slot->ready && slot->status == ZK_OK) {
                out_values[done + i] = slot->data ? (char *)slot->data : (char *)calloc(1, 1);
                slot->data = NULL;
            } else {
                free(slot->data);
                slot->data = NULL;
                ok = 0;
            }
            slot->len = 0;
            slot->in_use = 0;
        }
        sk_cond_broadcast(&c->slot_free_cond);
        sk_mutex_unlock(&c->resp_lock);
        if (!ok) return -1;
        done += chunk;
    }
    return 0;
}

int zk_set_data(ZkClient *c, const char *path, const char *data) {
    if (!c || !path) return -1;
    uint32_t rid = alloc_req_id(c);
    uint32_t dlen = data ? (uint32_t)strlen(data) : 0;
    ProtocolBuffer b;
    proto_buf_init(&b);
    proto_put_u8(&b, ZK_OP_SET);
    proto_put_u32(&b, rid);
    proto_put_string(&b, path);
    proto_put_u32(&b, dlen);
    proto_put_bytes(&b, data, dlen);
    int32_t st = ZK_ERR_INVALID;
    int rc = send_rpc(c, &b, rid, &st, NULL, NULL);
    freeProtocolBuffer(&b);
    return (rc == 0 && st == ZK_OK) ? 0 : -1;
}

int zk_delete_node(ZkClient *c, const char *path) {
    if (!c || !path) return -1;
    uint32_t rid = alloc_req_id(c);
    ProtocolBuffer b;
    proto_buf_init(&b);
    proto_put_u8(&b, ZK_OP_DELETE);
    proto_put_u32(&b, rid);
    proto_put_string(&b, path);
    int32_t st = ZK_ERR_INVALID;
    int rc = send_rpc(c, &b, rid, &st, NULL, NULL);
    freeProtocolBuffer(&b);
    return (rc == 0 && st == ZK_OK) ? 0 : -1;
}

int zk_get_children(ZkClient *c, const char *path, char ***out_children, size_t *out_count) {
    if (!c || !path || !out_children || !out_count) return -1;
    *out_children = NULL;
    *out_count = 0;

    uint32_t rid = alloc_req_id(c);
    ProtocolBuffer b;
    proto_buf_init(&b);
    proto_put_u8(&b, ZK_OP_CHILDREN);
    proto_put_u32(&b, rid);
    proto_put_string(&b, path);
    proto_put_u8(&b, 0);
    int32_t st = ZK_ERR_INVALID;
    uint8_t *data = NULL;
    size_t len = 0;
    int rc = send_rpc(c, &b, rid, &st, &data, &len);
    freeProtocolBuffer(&b);
    if (rc != 0 || st != ZK_OK) {
        free(data);
        return -1;
    }

    ProtocolBuffer view;
    proto_buf_init_view(&view, data, len);
    uint32_t cnt = 0;
    if (!proto_get_u32(&view, &cnt)) {
        free(data);
        return -1;
    }
    char **arr = cnt ? (char **)calloc(cnt, sizeof(char *)) : NULL;
    if (cnt && !arr) {
        free(data);
        return -1;
    }
    for (uint32_t i = 0; i < cnt; ++i) {
        arr[i] = proto_get_string(&view);
        if (!arr[i]) {
            zk_free_children(arr, i);
            free(data);
            return -1;
        }
    }
    free(data);
    *out_children = arr;
    *out_count = cnt;
    return 0;
}

void zk_free_children(char **children, size_t count) {
    if (!children) return;
    for (size_t i = 0; i < count; ++i) free(children[i]);
    free(children);
}

int zk_watch_node(ZkClient *c, const char *path, ZkNodeWatchCb cb, void *ctx) {
    if (!c || !path || !cb) return -1;
    register_watch_entry(c, path, 0, ZK_WATCH_ONESHOT, cb, NULL, ctx);
    uint32_t rid = alloc_req_id(c);
    ProtocolBuffer b;
    proto_buf_init(&b);
    proto_put_u8(&b, ZK_OP_EXISTS);
    proto_put_u32(&b, rid);
    proto_put_string(&b, path);
    proto_put_u8(&b, 1);
    int32_t st = ZK_ERR_INVALID;
    int rc = send_rpc(c, &b, rid, &st, NULL, NULL);
    freeProtocolBuffer(&b);
    return rc == 0 ? 0 : -1;
}

int zk_watch_children(ZkClient *c, const char *path, ZkChildrenWatchCb cb, void *ctx) {
    if (!c || !path || !cb) return -1;
    register_watch_entry(c, path, 1, ZK_WATCH_ONESHOT, NULL, cb, ctx);
    uint32_t rid = alloc_req_id(c);
    ProtocolBuffer b;
    proto_buf_init(&b);
    proto_put_u8(&b, ZK_OP_CHILDREN);
    proto_put_u32(&b, rid);
    proto_put_string(&b, path);
    proto_put_u8(&b, 1);
    int32_t st = ZK_ERR_INVALID;
    uint8_t *data = NULL;
    size_t len = 0;
    int rc = send_rpc(c, &b, rid, &st, &data, &len);
    freeProtocolBuffer(&b);
    free(data);
    return (rc == 0 && st == ZK_OK) ? 0 : -1;
}

int zk_add_watch(ZkClient *c, const char *path, ZkWatchMode mode, ZkNodeWatchCb cb, void *ctx) {
    if (!c || !path || !cb) return -1;
    register_watch_entry(c, path, 0, mode, cb, NULL, ctx);
    uint32_t rid = alloc_req_id(c);
    ProtocolBuffer b;
    proto_buf_init(&b);
    proto_put_u8(&b, ZK_OP_ADD_WATCH);
    proto_put_u32(&b, rid);
    proto_put_string(&b, path);
    proto_put_u8(&b, (uint8_t)mode);
    int32_t st = ZK_ERR_INVALID;
    int rc = send_rpc(c, &b, rid, &st, NULL, NULL);
    freeProtocolBuffer(&b);
    return (rc == 0 && st == ZK_OK) ? 0 : -1;
}

int zk_remove_watch(ZkClient *c, const char *path) {
    if (!c || !path) return -1;
    sk_mutex_lock(&c->watch_lock);
    size_t kept = 0;
    for (size_t i = 0; i < c->watch_count; ++i) {
        if (strcmp(c->watches[i].path, path) != 0) c->watches[kept++] = c->watches[i];
    }
    c->watch_count = kept;
    sk_mutex_unlock(&c->watch_lock);

    uint32_t rid = alloc_req_id(c);
    ProtocolBuffer b;
    proto_buf_init(&b);
    proto_put_u8(&b, ZK_OP_REMOVE_WATCH);
    proto_put_u32(&b, rid);
    proto_put_string(&b, path);
    int32_t st = ZK_ERR_INVALID;
    int rc = send_rpc(c, &b, rid, &st, NULL, NULL);
    freeProtocolBuffer(&b);
    return (rc == 0 && st == ZK_OK) ? 0 : -1;
}

int zk_reconfig(ZkClient *c, const char *ensemble_config) {
    if (!c || !ensemble_config) return -1;
    uint32_t rid = alloc_req_id(c);
    uint32_t dlen = (uint32_t)strlen(ensemble_config);
    ProtocolBuffer b;
    proto_buf_init(&b);
    proto_put_u8(&b, ZK_OP_RECONFIG);
    proto_put_u32(&b, rid);
    proto_put_string(&b, "/zookeeper/config");
    proto_put_u32(&b, dlen);
    proto_put_bytes(&b, ensemble_config, dlen);
    int32_t st = ZK_ERR_INVALID;
    int rc = send_rpc(c, &b, rid, &st, NULL, NULL);
    freeProtocolBuffer(&b);
    return (rc == 0 && st == ZK_OK) ? 0 : -1;
}

int zk_get_config(ZkClient *c, char **out_config) {
    return zk_get_data(c, "/zookeeper/config", out_config);
}
