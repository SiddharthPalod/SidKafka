#include "zk_internal.h"

#include <stdlib.h>
#include <string.h>

static void serve_zk_conn(ZkServer *srv, ZkClientConn *conn) {
    sk_socket_set_nodelay(conn->fd, 1);
    while (srv->running) {
        sk_pollfd_t pfd = { conn->fd, POLLIN, 0 };
        int r = sk_poll(&pfd, 1, 50);
        if (r < 0) break;
        if (r == 0) continue;

        ProtocolBuffer frame;
        if (proto_recv_frame(conn->fd, &frame) != 0) break;
        zk_handle_frame(srv, conn, &frame);
        freeProtocolBuffer(&frame);
    }

    sk_socket_t dead = conn->fd;
    sk_rwlock_wrlock(&srv->rwlock);
    zk_remove_watches_for_fd(srv, srv->root, dead);
    zk_cleanup_ephemeral_recursive(srv, srv->root, dead);
    zk_rcache_invalidate_all(srv);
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
        while (srv->q_count == 0 && srv->running) sk_cond_wait(&srv->q_cond, &srv->q_lock);
        if (!srv->running && srv->q_count == 0) { sk_mutex_unlock(&srv->q_lock); break; }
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
            zk_sweep_expired_ttl_nodes(srv, sk_now_ms());
            zk_rcache_invalidate_all(srv);
            sk_rwlock_wrunlock(&srv->rwlock);
        }
    }
    return NULL;
}

static void *zk_accept_loop(void *arg) {
    ZkServer *srv = (ZkServer *)arg;
    while (srv->running) {
        sk_pollfd_t pfd = { srv->listen_fd, POLLIN, 0 };
        if (sk_poll(&pfd, 1, 50) <= 0) continue;
        sk_socket_t cfd = accept(srv->listen_fd, NULL, NULL);
        if (cfd == SK_INVALID_SOCKET) continue;

        ZkClientConn *slot = NULL;
        sk_mutex_lock(&srv->conn_lock);
        for (int i = 0; i < ZK_MAX_CLIENTS; ++i) {
            if (!srv->conns[i].in_use) { slot = &srv->conns[i]; slot->in_use = 1; slot->fd = cfd; break; }
        }
        sk_mutex_unlock(&srv->conn_lock);
        if (!slot) { sk_socket_close(cfd); continue; }

        sk_mutex_lock(&srv->q_lock);
        if (srv->q_count < ZK_MAX_CLIENTS) {
            srv->conn_queue[srv->q_tail] = slot;
            srv->q_tail = (srv->q_tail + 1) % ZK_MAX_CLIENTS;
            srv->q_count++;
            sk_cond_signal(&srv->q_cond);
        } else {
            sk_mutex_lock(&srv->conn_lock);
            slot->in_use = 0; slot->fd = SK_INVALID_SOCKET;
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
    srv->root = zk_znode_create(srv, "/", "/", "", 0, ZK_MODE_PERSISTENT, 0, SK_INVALID_SOCKET, NULL);
    if (!srv->root) { zk_server_destroy(srv); return NULL; }
    ZNode *zk_sys = zk_znode_create(srv, "zookeeper", "/zookeeper", "", 0, ZK_MODE_PERSISTENT, 0, SK_INVALID_SOCKET, srv->root);
    if (zk_sys) {
        char init_cfg[256];
        snprintf(init_cfg, sizeof(init_cfg), "server.1=%s:%u:participant", srv->host, (unsigned)port);
        zk_znode_create(srv, "config", "/zookeeper/config", init_cfg, strlen(init_cfg),
                        ZK_MODE_PERSISTENT, 0, SK_INVALID_SOCKET, zk_sys);
    }
    return srv;
}

int zk_server_start(ZkServer *srv) {
    if (!srv || srv->started) return -1;
    uint16_t actual_port = srv->port;
    srv->listen_fd = sk_tcp_listen(srv->host, srv->port, 64, &actual_port);
    if (srv->listen_fd == SK_INVALID_SOCKET) return -1;
    srv->port = actual_port;
    srv->running = 1;
    srv->started = 1;
    for (int i = 0; i < ZK_WORKER_THREADS; ++i) sk_thread_create(&srv->workers[i], zk_worker_loop, srv);
    sk_thread_create(&srv->ttl_thread, zk_ttl_loop, srv);
    if (sk_thread_create(&srv->accept_thread, zk_accept_loop, srv) != 0) { zk_server_stop(srv); return -1; }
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
    for (int i = 0; i < ZK_WORKER_THREADS; ++i) sk_thread_join(srv->workers[i]);
    if (srv->listen_fd != SK_INVALID_SOCKET) { sk_socket_close(srv->listen_fd); srv->listen_fd = SK_INVALID_SOCKET; }
    srv->started = 0;
}

void zk_server_destroy(ZkServer *srv) {
    if (!srv) return;
    zk_server_stop(srv);
    if (srv->wal_file) { fclose(srv->wal_file); srv->wal_file = NULL; }
    zk_znode_free_tree(srv, srv->root);
    for (ZNodeBlock *blk = srv->slab_blocks, *next; blk; blk = next) { next = blk->next; free(blk); }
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
