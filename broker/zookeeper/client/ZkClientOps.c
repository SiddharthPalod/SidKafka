#include "zk_client_internal.h"

#include <stdlib.h>
#include <string.h>

static int zk_simple_rpc(ZkClient *c, uint8_t op, const char *path, int has_u8, uint8_t u8_val,
                         int32_t *out_status, uint8_t **out_data, size_t *out_len) {
    if (!c || !path) return -1;
    uint32_t rid = zkc_alloc_req_id(c);
    ProtocolBuffer b;
    proto_buf_init(&b);
    proto_put_u8(&b, op);
    proto_put_u32(&b, rid);
    proto_put_string(&b, path);
    if (has_u8) proto_put_u8(&b, u8_val);
    int32_t st = ZK_ERR_INVALID;
    int rc = zkc_send_rpc(c, &b, rid, &st, out_data, out_len);
    freeProtocolBuffer(&b);
    if (out_status) *out_status = st;
    return rc;
}

int zk_ping(ZkClient *c) {
    int32_t st = ZK_ERR_INVALID;
    return (zk_simple_rpc(c, ZK_OP_PING, "/", 0, 0, &st, NULL, NULL) == 0 && st == ZK_OK) ? 0 : -1;
}

int zk_create_path(ZkClient *c, const char *path) {
    int32_t st = ZK_ERR_INVALID;
    return (zk_simple_rpc(c, ZK_OP_CREATE_PATH, path, 0, 0, &st, NULL, NULL) == 0 && st == ZK_OK) ? 0 : -1;
}

static int zk_create_node(ZkClient *c, const char *path, const char *data, ZkCreateMode mode, uint64_t ttl_ms) {
    if (!c || !path) return -1;
    uint32_t rid = zkc_alloc_req_id(c);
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
    int rc = zkc_send_rpc(c, &b, rid, &st, NULL, NULL);
    freeProtocolBuffer(&b);
    return rc == 0 ? st : -1;
}

int zk_create_persistent(ZkClient *c, const char *path, const char *data) {
    int st = zk_create_node(c, path, data, ZK_MODE_PERSISTENT, 0);
    if (st == ZK_ERR_EXISTS) return zk_set_data(c, path, data);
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
    int32_t st = ZK_ERR_INVALID;
    return (zk_simple_rpc(c, ZK_OP_EXISTS, path, 1, 0, &st, NULL, NULL) == 0 && st == ZK_OK) ? 1 : 0;
}

int zk_get_data(ZkClient *c, const char *path, char **out_data) {
    if (!c || !path || !out_data) return -1;
    *out_data = NULL;
    int32_t st = ZK_ERR_INVALID;
    uint8_t *data = NULL;
    size_t len = 0;
    int rc = zk_simple_rpc(c, ZK_OP_GET, path, 1, 0, &st, &data, &len);
    if (rc == 0 && st == ZK_OK) {
        *out_data = (char *)(data ? data : calloc(1, 1));
        return 0;
    }
    free(data);
    return -1;
}

int zk_get_data_batch(ZkClient *c, const char **paths, char **out_values, size_t count) {
    if (!c || !c->connected || !paths || !out_values) return -1;
    for (size_t i = 0; i < count; ++i) out_values[i] = NULL;

    for (size_t done = 0; done < count; ) {
        size_t chunk = (count - done) > 32 ? 32 : (count - done);
        int slots[32];
        uint32_t rids[32];

        sk_mutex_lock(&c->resp_lock);
        for (size_t i = 0; i < chunk; ++i) {
            int sidx = -1;
            uint64_t dl = sk_now_ms() + 5000;
            while (c->running) {
                for (int s = 0; s < ZK_MAX_INFLIGHT; ++s) { if (!c->pending[s].in_use) { sidx = s; break; } }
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
            slot->in_use = 1; slot->ready = 0; slot->req_id = c->next_req_id++; slot->status = ZK_ERR_INVALID;
            free(slot->data); slot->data = NULL; slot->len = 0;
            slots[i] = sidx; rids[i] = slot->req_id;
        }
        sk_mutex_unlock(&c->resp_lock);

        uint8_t stack_out[4096];
        uint8_t *out_buf = stack_out;
        size_t out_cap = sizeof(stack_out), out_pos = 0;
        int send_ok = 1;
        for (size_t i = 0; i < chunk; ++i) {
            ProtocolBuffer b;
            proto_buf_init(&b);
            proto_put_u8(&b, ZK_OP_GET); proto_put_u32(&b, rids[i]);
            proto_put_string(&b, paths[done + i]); proto_put_u8(&b, 0);
            size_t frame_bytes = 4 + b.length;
            if (out_pos + frame_bytes > out_cap) {
                size_t ncap = out_cap * 2;
                if (ncap < out_pos + frame_bytes) ncap = out_pos + frame_bytes;
                uint8_t *tmp = (out_buf == stack_out) ? (uint8_t *)malloc(ncap) : (uint8_t *)realloc(out_buf, ncap);
                if (!tmp) { freeProtocolBuffer(&b); send_ok = 0; break; }
                if (out_buf == stack_out) memcpy(tmp, stack_out, out_pos);
                out_buf = tmp; out_cap = ncap;
            }
            uint32_t flen = (uint32_t)b.length;
            out_buf[out_pos]     = (uint8_t)((flen >> 24) & 0xff);
            out_buf[out_pos + 1] = (uint8_t)((flen >> 16) & 0xff);
            out_buf[out_pos + 2] = (uint8_t)((flen >> 8) & 0xff);
            out_buf[out_pos + 3] = (uint8_t)(flen & 0xff);
            memcpy(out_buf + out_pos + 4, proto_buf_cdata(&b), b.length);
            out_pos += frame_bytes;
            freeProtocolBuffer(&b);
        }
        sk_mutex_lock(&c->send_lock);
        if (send_ok && out_pos > 0 && sk_send_all(c->sock, out_buf, out_pos) != 0) send_ok = 0;
        sk_mutex_unlock(&c->send_lock);
        if (out_buf != stack_out) free(out_buf);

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
                free(slot->data); slot->data = NULL; ok = 0;
            }
            slot->len = 0; slot->in_use = 0;
        }
        sk_cond_broadcast(&c->slot_free_cond);
        sk_mutex_unlock(&c->resp_lock);
        if (!ok) return -1;
        done += chunk;
    }
    return 0;
}

static int zk_write_payload_rpc(ZkClient *c, uint8_t op, const char *path, const char *data) {
    if (!c || !path) return -1;
    uint32_t rid = zkc_alloc_req_id(c);
    uint32_t dlen = data ? (uint32_t)strlen(data) : 0;
    ProtocolBuffer b;
    proto_buf_init(&b);
    proto_put_u8(&b, op);
    proto_put_u32(&b, rid);
    proto_put_string(&b, path);
    proto_put_u32(&b, dlen);
    proto_put_bytes(&b, data, dlen);
    int32_t st = ZK_ERR_INVALID;
    int rc = zkc_send_rpc(c, &b, rid, &st, NULL, NULL);
    freeProtocolBuffer(&b);
    return (rc == 0 && st == ZK_OK) ? 0 : -1;
}

int zk_set_data(ZkClient *c, const char *path, const char *data) {
    return zk_write_payload_rpc(c, ZK_OP_SET, path, data);
}

int zk_delete_node(ZkClient *c, const char *path) {
    int32_t st = ZK_ERR_INVALID;
    return (zk_simple_rpc(c, ZK_OP_DELETE, path, 0, 0, &st, NULL, NULL) == 0 && st == ZK_OK) ? 0 : -1;
}

int zk_get_children(ZkClient *c, const char *path, char ***out_children, size_t *out_count) {
    if (!c || !path || !out_children || !out_count) return -1;
    *out_children = NULL; *out_count = 0;
    int32_t st = ZK_ERR_INVALID;
    uint8_t *data = NULL;
    size_t len = 0;
    if (zk_simple_rpc(c, ZK_OP_CHILDREN, path, 1, 0, &st, &data, &len) != 0 || st != ZK_OK) {
        free(data); return -1;
    }
    ProtocolBuffer view;
    proto_buf_init_view(&view, data, len);
    uint32_t cnt = 0;
    if (!proto_get_u32(&view, &cnt)) { free(data); return -1; }
    char **arr = cnt ? (char **)calloc(cnt, sizeof(char *)) : NULL;
    if (cnt && !arr) { free(data); return -1; }
    for (uint32_t i = 0; i < cnt; ++i) {
        arr[i] = proto_get_string(&view);
        if (!arr[i]) { zk_free_children(arr, i); free(data); return -1; }
    }
    free(data);
    *out_children = arr; *out_count = cnt;
    return 0;
}

void zk_free_children(char **children, size_t count) {
    if (!children) return;
    for (size_t i = 0; i < count; ++i) free(children[i]);
    free(children);
}

int zk_watch_node(ZkClient *c, const char *path, ZkNodeWatchCb cb, void *ctx) {
    if (!c || !path || !cb) return -1;
    zkc_register_watch_entry(c, path, 0, ZK_WATCH_ONESHOT, cb, NULL, ctx);
    int32_t st = ZK_ERR_INVALID;
    return zk_simple_rpc(c, ZK_OP_EXISTS, path, 1, 1, &st, NULL, NULL) == 0 ? 0 : -1;
}

int zk_watch_children(ZkClient *c, const char *path, ZkChildrenWatchCb cb, void *ctx) {
    if (!c || !path || !cb) return -1;
    zkc_register_watch_entry(c, path, 1, ZK_WATCH_ONESHOT, NULL, cb, ctx);
    int32_t st = ZK_ERR_INVALID;
    uint8_t *data = NULL;
    size_t len = 0;
    int rc = zk_simple_rpc(c, ZK_OP_CHILDREN, path, 1, 1, &st, &data, &len);
    free(data);
    return (rc == 0 && st == ZK_OK) ? 0 : -1;
}

int zk_add_watch(ZkClient *c, const char *path, ZkWatchMode mode, ZkNodeWatchCb cb, void *ctx) {
    if (!c || !path || !cb) return -1;
    zkc_register_watch_entry(c, path, 0, mode, cb, NULL, ctx);
    int32_t st = ZK_ERR_INVALID;
    return (zk_simple_rpc(c, ZK_OP_ADD_WATCH, path, 1, (uint8_t)mode, &st, NULL, NULL) == 0 && st == ZK_OK) ? 0 : -1;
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
    int32_t st = ZK_ERR_INVALID;
    return (zk_simple_rpc(c, ZK_OP_REMOVE_WATCH, path, 0, 0, &st, NULL, NULL) == 0 && st == ZK_OK) ? 0 : -1;
}

int zk_reconfig(ZkClient *c, const char *ensemble_config) {
    if (!ensemble_config) return -1;
    return zk_write_payload_rpc(c, ZK_OP_RECONFIG, "/zookeeper/config", ensemble_config);
}

int zk_get_config(ZkClient *c, char **out_config) {
    return zk_get_data(c, "/zookeeper/config", out_config);
}
