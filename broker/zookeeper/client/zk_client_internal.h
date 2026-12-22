#ifndef SIDKAFKA_ZK_CLIENT_INTERNAL_H
#define SIDKAFKA_ZK_CLIENT_INTERNAL_H

#include "zk_client.h"
#include "protocol.h"

#define ZK_EVENT_QUEUE_CAP 128
#define ZK_MAX_INFLIGHT 64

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

/* ZkClientNet.c */
uint32_t zkc_alloc_req_id(ZkClient *c);
int zkc_send_rpc(ZkClient *c, const ProtocolBuffer *req, uint32_t req_id,
                 int32_t *out_status, uint8_t **out_data, size_t *out_len);
void zkc_register_watch_entry(ZkClient *c, const char *path, int is_child, ZkWatchMode mode,
                              ZkNodeWatchCb node_cb, ZkChildrenWatchCb children_cb, void *ctx);
void *zkc_watch_loop(void *arg);
void *zkc_reader_loop(void *arg);

#endif /* SIDKAFKA_ZK_CLIENT_INTERNAL_H */
