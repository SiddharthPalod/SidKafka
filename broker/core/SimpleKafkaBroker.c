#include "broker_internal.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

BrokerConfig broker_default_config(int32_t broker_id, const char *host, uint16_t port,
                                   const char *zk_host, uint16_t zk_port, const char *data_dir) {
    BrokerConfig cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.broker_id = broker_id;
    cfg.mode = BROKER_MODE_ZOOKEEPER;
    strncpy(cfg.host, (host && host[0]) ? host : "127.0.0.1", sizeof(cfg.host) - 1);
    cfg.port = port;
    strncpy(cfg.zk_host, (zk_host && zk_host[0]) ? zk_host : "127.0.0.1", sizeof(cfg.zk_host) - 1);
    cfg.zk_port = zk_port;
    if (data_dir && data_dir[0]) strncpy(cfg.data_dir, data_dir, sizeof(cfg.data_dir) - 1);
    else snprintf(cfg.data_dir, sizeof(cfg.data_dir), "data/broker-%d", broker_id);
    cfg.partition_config = partition_default_config();
    return cfg;
}

BrokerConfig broker_kraft_config(int32_t broker_id, const char *host, uint16_t port,
                                 const KRaftPeer *peers, size_t peer_count, const char *data_dir) {
    BrokerConfig cfg = broker_default_config(broker_id, host, port, "", 0, data_dir);
    cfg.mode = BROKER_MODE_KRAFT;
    size_t n = peer_count < 32 ? peer_count : 32;
    if (n > 0 && peers) {
        memcpy(cfg.kraft_peers, peers, n * sizeof(KRaftPeer));
        cfg.kraft_peer_count = n;
    }
    return cfg;
}

BrokerTopic *bk_find_topic_locked(SimpleKafkaBroker *b, const char *name) {
    for (size_t i = 0; i < b->topic_count; ++i) {
        if (strcmp(b->topics[i].name, name) == 0) return &b->topics[i];
    }
    return NULL;
}

const BrokerInfo *bk_find_broker_locked(const SimpleKafkaBroker *b, int32_t id) {
    for (size_t i = 0; i < b->cluster_broker_count; ++i) {
        if (b->cluster_brokers[i].id == id) return &b->cluster_brokers[i];
    }
    return NULL;
}

const char *bk_effective_advertise_host(const SimpleKafkaBroker *b) {
    if (b->cfg.advertise_host[0] != '\0') return b->cfg.advertise_host;
    if (strcmp(b->cfg.host, "0.0.0.0") == 0) return "127.0.0.1";
    return b->cfg.host;
}

static int constant_time_streq(const char *a, const char *b) {
    size_t la = strlen(a), lb = strlen(b);
    size_t maxl = la > lb ? la : lb;
    volatile unsigned char diff = (unsigned char)(la != lb);
    for (size_t i = 0; i < maxl; ++i) {
        diff |= (unsigned char)(((i < la) ? (unsigned char)a[i] : 0) ^ ((i < lb) ? (unsigned char)b[i] : 0));
    }
    return diff == 0;
}

static void dispatch_rpc(SimpleKafkaBroker *b, sk_socket_t sock, uint8_t msg_type, ProtocolBuffer *frame) {
    uint64_t t0 = sk_now_us();
    size_t req_len = frame->length;
    switch (msg_type) {
        case SK_MSG_PRODUCE:
            bk_handle_produce(b, sock, frame, frame);
            metrics_record_request(&b->metrics, msg_type, sk_now_us() - t0, req_len, 0, 1, 0, 0);
            break;
        case SK_MSG_PRODUCE_BATCH: {
            uint32_t n = bk_handle_produce_batch(b, sock, frame, frame);
            metrics_record_request(&b->metrics, SK_MSG_PRODUCE, sk_now_us() - t0, req_len, 0, n, 0, n == 0);
            break;
        }
        case SK_MSG_FETCH:
            bk_handle_fetch(b, sock, frame);
            metrics_record_request(&b->metrics, msg_type, sk_now_us() - t0, 0, 0, 0, 0, 0);
            break;
        case SK_MSG_METADATA:
            bk_handle_metadata(b, sock);
            metrics_record_request(&b->metrics, msg_type, sk_now_us() - t0, 0, 0, 0, 0, 0);
            break;
        case SK_MSG_CREATE_TOPIC:
            bk_handle_create_topic(b, sock, frame, frame);
            metrics_record_request(&b->metrics, msg_type, sk_now_us() - t0, 0, 0, 0, 0, 0);
            break;
        case SK_MSG_REPLICATE:
            bk_handle_replicate(b, sock, frame);
            metrics_record_request(&b->metrics, msg_type, sk_now_us() - t0, req_len, 0, 1, 0, 0);
            break;
        case SK_MSG_REPLICATE_BATCH:
            bk_handle_replicate_batch(b, sock, frame);
            metrics_record_request(&b->metrics, msg_type, sk_now_us() - t0, req_len, 0, 1, 0, 0);
            break;
        case SK_MSG_TOPIC_NOTIFICATION:
            bk_handle_topic_notification(b, sock, frame);
            metrics_record_request(&b->metrics, msg_type, sk_now_us() - t0, 0, 0, 0, 0, 0);
            break;
        case SK_MSG_JOIN_GROUP:   bk_handle_join_group(b, sock, frame); break;
        case SK_MSG_LEAVE_GROUP:  bk_handle_leave_group(b, sock, frame); break;
        case SK_MSG_COMMIT_OFFSET: bk_handle_commit_offset(b, sock, frame); break;
        case SK_MSG_FETCH_OFFSET: bk_handle_fetch_offset(b, sock, frame); break;
        case SK_MSG_RAFT_VOTE_REQ:
        case SK_MSG_RAFT_APPEND_REQ:
            kraft_handle_rpc(b->kraft, msg_type, frame, sock);
            break;
        default:
            sendErrorResponse(sock, "Unknown message type");
            metrics_record_request(&b->metrics, msg_type, sk_now_us() - t0, 0, 0, 0, 0, 1);
            break;
    }
}

static void serve_client_socket(SimpleKafkaBroker *b, sk_socket_t sock) {
    sk_socket_set_nodelay(sock, 1);
    int authed = (b->cfg.auth_token[0] == '\0') ? 1 : 0;
    while (b->running) {
        sk_pollfd_t pfd = { sock, POLLIN, 0 };
        int r = sk_poll(&pfd, 1, 50);
        if (r < 0) break;
        if (r == 0) continue;

        ProtocolBuffer frame;
        if (proto_recv_frame(sock, &frame) != 0) break;
        uint8_t msg_type = 0;
        if (!proto_get_u8(&frame, &msg_type)) { freeProtocolBuffer(&frame); break; }

        if (msg_type == SK_MSG_API_VERSIONS) {
            ProtocolBuffer resp;
            if (encodeApiVersionsResponse(&resp, 1, 1, (uint8_t)(b->cfg.auth_token[0] != '\0')) == 0) {
                proto_send_frame(sock, &resp);
                freeProtocolBuffer(&resp);
            }
            freeProtocolBuffer(&frame);
            continue;
        }
        if (msg_type == SK_MSG_AUTH) {
            char *tok = proto_get_string(&frame);
            int ok = (b->cfg.auth_token[0] == '\0') || (tok && constant_time_streq(tok, b->cfg.auth_token));
            free(tok);
            if (ok) authed = 1;
            ProtocolBuffer resp;
            if (encodeStatusResponse(&resp, SK_MSG_AUTH_RESP, ok ? 0 : -1, ok ? "" : "unauthorized") == 0) {
                proto_send_frame(sock, &resp);
                freeProtocolBuffer(&resp);
            }
            freeProtocolBuffer(&frame);
            continue;
        }
        if (!authed && msg_type != SK_MSG_RAFT_VOTE_REQ && msg_type != SK_MSG_RAFT_APPEND_REQ) {
            sendErrorResponse(sock, "Authentication required");
            freeProtocolBuffer(&frame);
            continue;
        }
        dispatch_rpc(b, sock, msg_type, &frame);
        freeProtocolBuffer(&frame);
    }
    sk_socket_close(sock);
}

static void *broker_worker_loop(void *arg) {
    SimpleKafkaBroker *b = (SimpleKafkaBroker *)arg;
    while (1) {
        sk_mutex_lock(&b->q_lock);
        while (b->q_count == 0 && b->running) sk_cond_wait(&b->q_not_empty, &b->q_lock);
        if (!b->running && b->q_count == 0) { sk_mutex_unlock(&b->q_lock); break; }
        sk_socket_t sock = b->conn_queue[b->q_head];
        b->q_head = (b->q_head + 1) % BROKER_CONN_QUEUE_CAP;
        b->q_count--;
        sk_mutex_unlock(&b->q_lock);
        serve_client_socket(b, sock);
    }
    return NULL;
}

static void *broker_accept_loop(void *arg) {
    SimpleKafkaBroker *b = (SimpleKafkaBroker *)arg;
    while (b->running) {
        sk_pollfd_t pfd = { b->server_fd, POLLIN, 0 };
        int r = sk_poll(&pfd, 1, 50);
        if (r <= 0) { if (r < 0) break; continue; }
        sk_socket_t client = accept(b->server_fd, NULL, NULL);
        if (client == SK_INVALID_SOCKET) continue;
        sk_mutex_lock(&b->q_lock);
        if (b->q_count < BROKER_CONN_QUEUE_CAP) {
            b->conn_queue[b->q_tail] = client;
            b->q_tail = (b->q_tail + 1) % BROKER_CONN_QUEUE_CAP;
            b->q_count++;
            sk_cond_signal(&b->q_not_empty);
        } else {
            sk_socket_close(client);
        }
        sk_mutex_unlock(&b->q_lock);
    }
    return NULL;
}

SimpleKafkaBroker *broker_create(const BrokerConfig *cfg) {
    if (!cfg) return NULL;
    SimpleKafkaBroker *b = (SimpleKafkaBroker *)calloc(1, sizeof(SimpleKafkaBroker));
    if (!b) return NULL;
    b->cfg = *cfg;
    b->server_fd = SK_INVALID_SOCKET;
    b->controller_id = -1;
    sk_mutex_init(&b->meta_lock);
    sk_mutex_init(&b->group_lock);
    sk_mutex_init(&b->q_lock);
    sk_cond_init(&b->q_not_empty);
    sk_mutex_init(&b->peer_lock);
    for (int i = 0; i < BROKER_PEER_POOL_CAP; ++i) {
        b->peer_conns[i].sock = SK_INVALID_SOCKET;
        sk_mutex_init(&b->peer_conns[i].io_lock);
    }
    metrics_init(&b->metrics);
    sk_mkdir_p(b->cfg.data_dir);
    bk_load_consumer_offsets(b);

    if (b->cfg.mode == BROKER_MODE_KRAFT) {
        b->kraft = kraft_create(b->cfg.broker_id, b->cfg.kraft_peers, b->cfg.kraft_peer_count,
                                bk_kraft_on_apply, bk_kraft_on_role_change, b);
        if (!b->kraft) { broker_destroy(b); return NULL; }
        char wal_path[600];
        snprintf(wal_path, sizeof(wal_path), "%s/kraft_%d.wal", b->cfg.data_dir, b->cfg.broker_id);
        kraft_set_wal(b->kraft, wal_path);
        b->cluster_broker_count = b->cfg.kraft_peer_count;
        b->cluster_brokers = b->cluster_broker_count ? (BrokerInfo *)calloc(b->cluster_broker_count, sizeof(BrokerInfo)) : NULL;
        for (size_t i = 0; i < b->cluster_broker_count; ++i) {
            b->cluster_brokers[i] = broker_info_create(b->cfg.kraft_peers[i].id, b->cfg.kraft_peers[i].host, b->cfg.kraft_peers[i].port);
        }
    } else {
        b->zk = zk_client_create(b->cfg.zk_host, b->cfg.zk_port);
        if (!b->zk) { broker_destroy(b); return NULL; }
    }
    return b;
}

int broker_bind(SimpleKafkaBroker *b) {
    if (!b) return -1;
    if (b->server_fd != SK_INVALID_SOCKET) return 0;
    uint16_t actual = 0;
    b->server_fd = sk_tcp_listen(b->cfg.host, b->cfg.port, 64, &actual);
    if (b->server_fd == SK_INVALID_SOCKET) return -1;
    b->bound_port = actual;
    return 0;
}

void broker_set_kraft_peers(SimpleKafkaBroker *b, const KRaftPeer *peers, size_t count) {
    if (!b || !b->kraft || !peers) return;
    kraft_set_peers(b->kraft, peers, count);
    sk_mutex_lock(&b->meta_lock);
    free(b->cluster_brokers);
    b->cluster_broker_count = count < 32 ? count : 32;
    b->cluster_brokers = b->cluster_broker_count ? (BrokerInfo *)calloc(b->cluster_broker_count, sizeof(BrokerInfo)) : NULL;
    for (size_t i = 0; i < b->cluster_broker_count; ++i) {
        b->cluster_brokers[i] = broker_info_create(peers[i].id, peers[i].host, peers[i].port);
    }
    sk_mutex_unlock(&b->meta_lock);
}

int broker_start(SimpleKafkaBroker *b) {
    if (!b || b->started) return -1;
    if (broker_bind(b) != 0) return -1;
    if (b->cfg.mode == BROKER_MODE_ZOOKEEPER && zk_client_connect(b->zk) != 0) {
        sk_socket_close(b->server_fd);
        b->server_fd = SK_INVALID_SOCKET;
        return -1;
    }
    b->running = 1;
    b->started = 1;
    for (int i = 0; i < BROKER_WORKER_THREADS; ++i) sk_thread_create(&b->workers[i], broker_worker_loop, b);
    sk_thread_create(&b->accept_thread, broker_accept_loop, b);

    if (b->cfg.mode == BROKER_MODE_KRAFT) {
        if (kraft_start(b->kraft) != 0) { broker_stop(b); return -1; }
    } else {
        char zpath[128], zdata[256];
        snprintf(zpath, sizeof(zpath), "/brokers/ids/%d", b->cfg.broker_id);
        snprintf(zdata, sizeof(zdata), "%s:%u", bk_effective_advertise_host(b), (unsigned)b->bound_port);
        if (zk_create_ephemeral(b->zk, zpath, zdata) != 0) { broker_stop(b); return -1; }
        bk_zk_refresh_brokers(b);
        zk_watch_children(b->zk, "/brokers/ids", bk_zk_on_brokers_changed, b);
        bk_zk_elect_controller(b);
        bk_zk_load_all_topics(b);
    }
    return 0;
}

void broker_stop(SimpleKafkaBroker *b) {
    if (!b || !b->started) return;
    if (b->kraft) kraft_stop(b->kraft);
    b->running = 0;
    sk_mutex_lock(&b->q_lock);
    sk_cond_broadcast(&b->q_not_empty);
    sk_mutex_unlock(&b->q_lock);
    sk_thread_join(b->accept_thread);
    for (int i = 0; i < BROKER_WORKER_THREADS; ++i) sk_thread_join(b->workers[i]);
    if (b->server_fd != SK_INVALID_SOCKET) { sk_socket_close(b->server_fd); b->server_fd = SK_INVALID_SOCKET; }
    if (b->zk) zk_client_close(b->zk);
    b->is_controller = 0;
    b->started = 0;
}

void broker_destroy(SimpleKafkaBroker *b) {
    if (!b) return;
    broker_stop(b);
    if (b->kraft) kraft_destroy(b->kraft);
    if (b->zk) zk_client_destroy(b->zk);
    for (size_t i = 0; i < b->topic_count; ++i) {
        for (size_t j = 0; j < b->topics[i].partition_count; ++j) {
            partition_destroy(b->topics[i].partitions[j].local_part);
            free(b->topics[i].partitions[j].replica_ids);
        }
        free(b->topics[i].partitions);
    }
    free(b->topics);
    free(b->cluster_brokers);
    for (size_t i = 0; i < b->group_count; ++i) free(b->groups[i].offsets);
    free(b->groups);
    sk_mutex_destroy(&b->meta_lock);
    sk_mutex_destroy(&b->group_lock);
    sk_mutex_destroy(&b->q_lock);
    sk_cond_destroy(&b->q_not_empty);
    for (int i = 0; i < BROKER_PEER_POOL_CAP; ++i) {
        if (b->peer_conns[i].sock != SK_INVALID_SOCKET) sk_socket_close(b->peer_conns[i].sock);
        sk_mutex_destroy(&b->peer_conns[i].io_lock);
    }
    sk_mutex_destroy(&b->peer_lock);
    metrics_destroy(&b->metrics);
    free(b);
}

BrokerMetricsSnapshot broker_get_metrics(SimpleKafkaBroker *b) {
    BrokerMetricsSnapshot empty;
    memset(&empty, 0, sizeof(empty));
    return b ? metrics_snapshot(&b->metrics) : empty;
}

int32_t broker_id(const SimpleKafkaBroker *b) { return b ? b->cfg.broker_id : -1; }
uint16_t broker_port(const SimpleKafkaBroker *b) { return b ? b->bound_port : 0; }
int broker_is_controller(const SimpleKafkaBroker *b) { return b ? b->is_controller : 0; }
int broker_is_running(const SimpleKafkaBroker *b) { return b ? b->running : 0; }

size_t broker_known_broker_count(SimpleKafkaBroker *b) {
    if (!b) return 0;
    sk_mutex_lock(&b->meta_lock);
    size_t c = b->cluster_broker_count;
    sk_mutex_unlock(&b->meta_lock);
    return c;
}

int broker_get_partition_leader(SimpleKafkaBroker *b, const char *topic, int32_t partition_id) {
    if (!b || !topic) return -1;
    sk_mutex_lock(&b->meta_lock);
    BrokerTopic *t = bk_find_topic_locked(b, topic);
    int32_t leader = (t && partition_id >= 0 && (size_t)partition_id < t->partition_count)
                         ? t->partitions[partition_id].leader_id
                         : -1;
    sk_mutex_unlock(&b->meta_lock);
    return leader;
}
