#include "zk_client_internal.h"

#include <stdlib.h>
#include <string.h>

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
    if (sk_thread_create(&c->watch_thread, zkc_watch_loop, c) != 0) {
        c->running = 0; c->connected = 0;
        sk_socket_close(c->sock); c->sock = SK_INVALID_SOCKET;
        return -1;
    }
    if (sk_thread_create(&c->reader_thread, zkc_reader_loop, c) != 0) {
        c->running = 0; c->connected = 0;
        sk_mutex_lock(&c->evt_lock);
        sk_cond_broadcast(&c->evt_cond);
        sk_mutex_unlock(&c->evt_lock);
        sk_thread_join(c->watch_thread);
        sk_socket_close(c->sock); c->sock = SK_INVALID_SOCKET;
        return -1;
    }
    zk_create_path(c, "/brokers/ids");
    zk_create_path(c, "/topics");
    return 0;
}

void zk_client_close(ZkClient *c) {
    if (!c) return;
    int was_running = c->connected || c->running;
    c->running = 0;
    c->connected = 0;
    if (!was_running) return;
    sk_mutex_lock(&c->evt_lock);
    sk_cond_broadcast(&c->evt_cond);
    sk_mutex_unlock(&c->evt_lock);
    if (c->reader_thread) { sk_thread_join(c->reader_thread); c->reader_thread = 0; }
    if (c->watch_thread) { sk_thread_join(c->watch_thread); c->watch_thread = 0; }
    if (c->sock != SK_INVALID_SOCKET) { sk_socket_close(c->sock); c->sock = SK_INVALID_SOCKET; }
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

int zk_client_is_connected(const ZkClient *c) { return c && c->connected; }
int zk_client_is_local_session(const ZkClient *c) { return c ? c->is_local_session : 0; }
