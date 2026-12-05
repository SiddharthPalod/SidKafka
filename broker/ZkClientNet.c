#include "zk_client_internal.h"

#include <stdlib.h>
#include <string.h>

uint32_t zkc_alloc_req_id(ZkClient *c) {
    sk_mutex_lock(&c->resp_lock);
    uint32_t rid = c->next_req_id++;
    sk_mutex_unlock(&c->resp_lock);
    return rid;
}

void zkc_register_watch_entry(ZkClient *c, const char *path, int is_child, ZkWatchMode mode,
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
        if (!arr) { sk_mutex_unlock(&c->watch_lock); return; }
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

int zkc_send_rpc(ZkClient *c, const ProtocolBuffer *req, uint32_t req_id,
                 int32_t *out_status, uint8_t **out_data, size_t *out_len) {
    if (!c || !c->connected) return -1;

    sk_mutex_lock(&c->resp_lock);
    int slot_idx = -1;
    uint64_t slot_deadline = sk_now_ms() + 5000;
    while (c->running) {
        for (int i = 0; i < ZK_MAX_INFLIGHT; ++i) {
            if (!c->pending[i].in_use) { slot_idx = i; break; }
        }
        if (slot_idx >= 0) break;
        uint64_t now = sk_now_ms();
        if (now >= slot_deadline) break;
        sk_cond_timedwait(&c->slot_free_cond, &c->resp_lock, (uint32_t)(slot_deadline - now));
    }
    if (slot_idx < 0) { sk_mutex_unlock(&c->resp_lock); return -1; }

    PendingReq *slot = &c->pending[slot_idx];
    slot->in_use = 1; slot->ready = 0; slot->req_id = req_id; slot->status = ZK_ERR_INVALID;
    free(slot->data); slot->data = NULL; slot->len = 0;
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
        if (out_data) { *out_data = slot->data; slot->data = NULL; }
        else { free(slot->data); slot->data = NULL; }
        if (out_len) *out_len = slot->len;
    } else {
        free(slot->data); slot->data = NULL;
    }
    slot->len = 0; slot->in_use = 0;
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
    int found = 0, is_child = (evt == ZK_EVT_CHILDREN_CHANGED);

    sk_mutex_lock(&c->watch_lock);
    for (size_t i = 0; i < c->watch_count; ++i) {
        if (c->watches[i].is_child_watch == is_child && match_watch_path(&c->watches[i], path)) {
            matched = c->watches[i];
            if (c->watches[i].watch_mode == ZK_WATCH_ONESHOT) c->watches[i] = c->watches[--c->watch_count];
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

void *zkc_watch_loop(void *arg) {
    ZkClient *c = (ZkClient *)arg;
    while (1) {
        sk_mutex_lock(&c->evt_lock);
        while (c->evt_count == 0 && c->running) sk_cond_wait(&c->evt_cond, &c->evt_lock);
        if (!c->running && c->evt_count == 0) { sk_mutex_unlock(&c->evt_lock); break; }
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

void *zkc_reader_loop(void *arg) {
    ZkClient *c = (ZkClient *)arg;
    while (c->running) {
        sk_pollfd_t pfd = { c->sock, POLLIN, 0 };
        int r = sk_poll(&pfd, 1, 50);
        if (r < 0) break;
        if (r == 0) continue;

        ProtocolBuffer frame;
        if (proto_recv_frame(c->sock, &frame) != 0) break;
        uint8_t op = 0;
        if (!proto_get_u8(&frame, &op)) { freeProtocolBuffer(&frame); continue; }

        if (op == ZK_OP_RESPONSE) {
            uint32_t req_id = 0, status_u = 0, dlen = 0;
            if (proto_get_u32(&frame, &req_id) && proto_get_u32(&frame, &status_u) &&
                proto_get_u32(&frame, &dlen) && dlen <= frame.length - frame.position) {
                uint8_t *copy = dlen ? (uint8_t *)malloc(dlen + 1) : NULL;
                if (!dlen || (copy && proto_get_bytes(&frame, copy, dlen))) {
                    if (copy) copy[dlen] = '\0';
                    sk_mutex_lock(&c->resp_lock);
                    int delivered = 0;
                    for (int i = 0; i < ZK_MAX_INFLIGHT; ++i) {
                        if (c->pending[i].in_use && c->pending[i].req_id == req_id) {
                            c->pending[i].status = (int32_t)status_u;
                            free(c->pending[i].data);
                            c->pending[i].data = copy; c->pending[i].len = dlen; c->pending[i].ready = 1;
                            sk_cond_signal(&c->pending[i].cond);
                            delivered = 1; break;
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
    c->running = 0; c->connected = 0;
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
