#include "broker.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define BROKER_WORKER_THREADS 8
#define BROKER_CONN_QUEUE_CAP 256

typedef struct {
    int32_t id;
    int32_t leader_id;
    int32_t *replica_ids;
    size_t replica_count;
    Partition *local_part; /* Non-NULL if this broker hosts a replica */
} BrokerPartitionEntry;

typedef struct {
    char name[128];
    BrokerPartitionEntry *partitions;
    size_t partition_count;
} BrokerTopic;

typedef struct {
    char member_id[128];
    char topic[128];
} GroupMember;

typedef struct {
    char topic[128];
    int32_t partition;
    int64_t offset;
} GroupOffset;

typedef struct {
    char group_id[128];
    GroupMember members[64];
    size_t member_count;
    GroupOffset *offsets;
    size_t offset_count;
    size_t offset_cap;
} ConsumerGroup;

struct SimpleKafkaBroker {
    BrokerConfig cfg;
    uint16_t bound_port;
    sk_socket_t server_fd;
    ZkClient *zk;
    KRaftNode *kraft;

    volatile int running;
    volatile int is_controller;
    int started;

    sk_mutex_t meta_lock;
    BrokerInfo *cluster_brokers;
    size_t cluster_broker_count;
    BrokerTopic *topics;
    size_t topic_count;
    int32_t controller_id;

    sk_mutex_t group_lock;
    ConsumerGroup *groups;
    size_t group_count;
    size_t group_cap;

    sk_thread_t accept_thread;
    sk_thread_t workers[BROKER_WORKER_THREADS];
    sk_socket_t conn_queue[BROKER_CONN_QUEUE_CAP];
    size_t q_head;
    size_t q_tail;
    size_t q_count;
    sk_mutex_t q_lock;
    sk_cond_t q_not_empty;
    BrokerMetrics metrics;
};

static int cmp_broker_by_id(const void *a, const void *b) {
    const BrokerInfo *ba = (const BrokerInfo *)a;
    const BrokerInfo *bb = (const BrokerInfo *)b;
    return (ba->id > bb->id) - (ba->id < bb->id);
}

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
    if (data_dir && data_dir[0]) {
        strncpy(cfg.data_dir, data_dir, sizeof(cfg.data_dir) - 1);
    } else {
        snprintf(cfg.data_dir, sizeof(cfg.data_dir), "data/broker-%d", broker_id);
    }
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

static BrokerTopic *find_topic_locked(SimpleKafkaBroker *b, const char *name) {
    for (size_t i = 0; i < b->topic_count; ++i) {
        if (strcmp(b->topics[i].name, name) == 0) return &b->topics[i];
    }
    return NULL;
}

static const BrokerInfo *find_broker_locked(const SimpleKafkaBroker *b, int32_t id) {
    for (size_t i = 0; i < b->cluster_broker_count; ++i) {
        if (b->cluster_brokers[i].id == id) return &b->cluster_brokers[i];
    }
    return NULL;
}

static int is_broker_alive_in_list(const BrokerInfo *list, size_t count, int32_t id) {
    for (size_t i = 0; i < count; ++i) {
        if (list[i].id == id) return 1;
    }
    return 0;
}

static int parse_broker_data(int32_t id, const char *data, BrokerInfo *out) {
    if (!data) return -1;
    char host[128] = "127.0.0.1";
    unsigned port = 0;
    const char *colon = strrchr(data, ':');
    if (colon && colon > data) {
        size_t hlen = (size_t)(colon - data);
        if (hlen >= sizeof(host)) hlen = sizeof(host) - 1;
        memcpy(host, data, hlen);
        host[hlen] = '\0';
        port = (unsigned)atoi(colon + 1);
    }
    *out = broker_info_create(id, host, (uint16_t)port);
    return port > 0 ? 0 : -1;
}

static int parse_partition_state(const char *data, int32_t *out_leader, int32_t **out_replicas, size_t *out_count) {
    if (!data) return -1;
    int32_t leader = -1;
    const char *lp = strstr(data, "leader=");
    if (lp) leader = (int32_t)atoi(lp + 7);

    const char *rp = strstr(data, "replicas=");
    int32_t *reps = NULL;
    size_t cap = 0, cnt = 0;
    if (rp) {
        rp += 9;
        while (*rp) {
            if (*rp == ',' || *rp == ' ') {
                rp++;
                continue;
            }
            char *end = NULL;
            long val = strtol(rp, &end, 10);
            if (end == rp) break;
            if (cnt == cap) {
                size_t ncap = cap ? cap * 2 : 4;
                int32_t *tmp = (int32_t *)realloc(reps, ncap * sizeof(int32_t));
                if (!tmp) {
                    free(reps);
                    return -1;
                }
                reps = tmp;
                cap = ncap;
            }
            reps[cnt++] = (int32_t)val;
            rp = end;
        }
    }
    *out_leader = leader;
    *out_replicas = reps;
    *out_count = cnt;
    return 0;
}

static void format_partition_state(char *buf, size_t cap, int32_t leader, const int32_t *reps, size_t count) {
    int off = snprintf(buf, cap, "leader=%d;replicas=", leader);
    for (size_t i = 0; i < count && off > 0 && (size_t)off < cap; ++i) {
        off += snprintf(buf + off, cap - (size_t)off, "%s%d", i == 0 ? "" : ",", reps[i]);
    }
}

static void refresh_cluster_brokers(SimpleKafkaBroker *b) {
    char **ids = NULL;
    size_t count = 0;
    if (zk_get_children(b->zk, "/brokers/ids", &ids, &count) != 0) return;

    BrokerInfo *list = count ? (BrokerInfo *)calloc(count, sizeof(BrokerInfo)) : NULL;
    size_t valid = 0;
    for (size_t i = 0; i < count; ++i) {
        char path[256];
        snprintf(path, sizeof(path), "/brokers/ids/%s", ids[i]);
        char *data = NULL;
        if (zk_get_data(b->zk, path, &data) == 0) {
            BrokerInfo info;
            if (parse_broker_data((int32_t)atoi(ids[i]), data, &info) == 0) {
                list[valid++] = info;
            }
            free(data);
        }
    }
    zk_free_children(ids, count);
    if (valid > 1) qsort(list, valid, sizeof(BrokerInfo), cmp_broker_by_id);

    sk_mutex_lock(&b->meta_lock);
    free(b->cluster_brokers);
    b->cluster_brokers = list;
    b->cluster_broker_count = valid;
    sk_mutex_unlock(&b->meta_lock);
}

static void load_topic_from_zk(SimpleKafkaBroker *b, const char *topic_name) {
    char tpath[256];
    snprintf(tpath, sizeof(tpath), "/topics/%s", topic_name);
    char *tdata = NULL;
    if (zk_get_data(b->zk, tpath, &tdata) != 0) return;

    int num_parts = 0;
    const char *pp = strstr(tdata, "partitions=");
    if (pp) num_parts = atoi(pp + 11);
    free(tdata);
    if (num_parts <= 0) return;

    char ppath_root[256];
    snprintf(ppath_root, sizeof(ppath_root), "/topics/%s/partitions", topic_name);

    sk_mutex_lock(&b->meta_lock);
    BrokerTopic *topic = find_topic_locked(b, topic_name);
    if (!topic) {
        BrokerTopic *arr = (BrokerTopic *)realloc(b->topics, (b->topic_count + 1) * sizeof(*arr));
        if (!arr) {
            sk_mutex_unlock(&b->meta_lock);
            return;
        }
        b->topics = arr;
        topic = &b->topics[b->topic_count++];
        memset(topic, 0, sizeof(*topic));
        strncpy(topic->name, topic_name, sizeof(topic->name) - 1);
        topic->partitions = (BrokerPartitionEntry *)calloc((size_t)num_parts, sizeof(BrokerPartitionEntry));
        if (!topic->partitions) {
            b->topic_count--;
            sk_mutex_unlock(&b->meta_lock);
            return;
        }
        topic->partition_count = (size_t)num_parts;
        for (int p = 0; p < num_parts; ++p) topic->partitions[p].id = p;
    }
    sk_mutex_unlock(&b->meta_lock);

    for (int p = 0; p < num_parts; ++p) {
        char spath[320];
        snprintf(spath, sizeof(spath), "/topics/%s/partitions/%d/state", topic_name, p);
        char *sdata = NULL;
        if (zk_get_data(b->zk, spath, &sdata) != 0) continue;

        int32_t leader = -1;
        int32_t *reps = NULL;
        size_t rep_cnt = 0;
        if (parse_partition_state(sdata, &leader, &reps, &rep_cnt) == 0) {
            int hosts_replica = 0;
            for (size_t r = 0; r < rep_cnt; ++r) {
                if (reps[r] == b->cfg.broker_id) {
                    hosts_replica = 1;
                    break;
                }
            }

            int32_t followers[64];
            size_t fcnt = 0;
            for (size_t r = 0; r < rep_cnt && fcnt < 64; ++r) {
                if (reps[r] != leader) followers[fcnt++] = reps[r];
            }

            sk_mutex_lock(&b->meta_lock);
            BrokerTopic *t = find_topic_locked(b, topic_name);
            if (t && (size_t)p < t->partition_count) {
                BrokerPartitionEntry *pe = &t->partitions[p];
                free(pe->replica_ids);
                pe->replica_ids = reps;
                pe->replica_count = rep_cnt;
                pe->leader_id = leader;

                if (hosts_replica) {
                    if (!pe->local_part) {
                        char pdir[768];
                        snprintf(pdir, sizeof(pdir), "%s/%s-%d", b->cfg.data_dir, topic_name, p);
                        PartitionConfig pcfg = b->cfg.partition_config;
                        snprintf(pcfg.tier_namespace, sizeof(pcfg.tier_namespace), "broker-%d/%s-%d",
                                 b->cfg.broker_id, topic_name, p);
                        pe->local_part = partition_create(p, leader, followers, fcnt, pdir, &pcfg);
                    } else {
                        partition_set_replication(pe->local_part, leader, followers, fcnt);
                    }
                }
            } else {
                free(reps);
            }
            sk_mutex_unlock(&b->meta_lock);
        }
        free(sdata);
    }
}

static void load_all_topics(SimpleKafkaBroker *b) {
    char **tnames = NULL;
    size_t tcnt = 0;
    if (zk_get_children(b->zk, "/topics", &tnames, &tcnt) != 0) return;
    for (size_t i = 0; i < tcnt; ++i) {
        load_topic_from_zk(b, tnames[i]);
    }
    zk_free_children(tnames, tcnt);
}

static void notify_other_brokers(SimpleKafkaBroker *b, const char *topic_name) {
    BrokerInfo peers[64];
    size_t peer_cnt = 0;

    sk_mutex_lock(&b->meta_lock);
    for (size_t i = 0; i < b->cluster_broker_count && peer_cnt < 64; ++i) {
        if (b->cluster_brokers[i].id != b->cfg.broker_id) {
            peers[peer_cnt++] = b->cluster_brokers[i];
        }
    }
    sk_mutex_unlock(&b->meta_lock);

    for (size_t i = 0; i < peer_cnt; ++i) {
        sk_socket_t s = sk_tcp_connect(peers[i].host, peers[i].port, 1000);
        if (s != SK_INVALID_SOCKET) {
            ProtocolBuffer req = encodeTopicNotification(topic_name);
            if (proto_send_frame(s, &req) == 0) {
                ProtocolBuffer resp;
                if (proto_recv_frame(s, &resp) == 0) freeProtocolBuffer(&resp);
            }
            freeProtocolBuffer(&req);
            sk_socket_close(s);
        }
    }
}

static void rebalance_partitions(SimpleKafkaBroker *b) {
    if (!b->is_controller) return;
    refresh_cluster_brokers(b);

    char **tnames = NULL;
    size_t tcnt = 0;
    if (zk_get_children(b->zk, "/topics", &tnames, &tcnt) != 0) return;

    sk_mutex_lock(&b->meta_lock);
    size_t bcnt = b->cluster_broker_count;
    BrokerInfo *live = bcnt ? (BrokerInfo *)malloc(bcnt * sizeof(BrokerInfo)) : NULL;
    if (live && bcnt) memcpy(live, b->cluster_brokers, bcnt * sizeof(BrokerInfo));
    sk_mutex_unlock(&b->meta_lock);

    for (size_t ti = 0; ti < tcnt; ++ti) {
        load_topic_from_zk(b, tnames[ti]);

        char tpath[256];
        snprintf(tpath, sizeof(tpath), "/topics/%s", tnames[ti]);
        char *tdata = NULL;
        if (zk_get_data(b->zk, tpath, &tdata) != 0) continue;
        int num_parts = 0;
        const char *pp = strstr(tdata, "partitions=");
        if (pp) num_parts = atoi(pp + 11);
        free(tdata);

        int changed = 0;
        for (int p = 0; p < num_parts; ++p) {
            char spath[320];
            snprintf(spath, sizeof(spath), "/topics/%s/partitions/%d/state", tnames[ti], p);
            char *sdata = NULL;
            if (zk_get_data(b->zk, spath, &sdata) != 0) continue;

            int32_t leader = -1;
            int32_t *reps = NULL;
            size_t rep_cnt = 0;
            if (parse_partition_state(sdata, &leader, &reps, &rep_cnt) == 0) {
                if (!is_broker_alive_in_list(live, bcnt, leader)) {
                    int32_t new_leader = -1;
                    for (size_t r = 0; r < rep_cnt; ++r) {
                        if (is_broker_alive_in_list(live, bcnt, reps[r])) {
                            new_leader = reps[r];
                            break;
                        }
                    }
                    if (new_leader == -1 && bcnt > 0) {
                        new_leader = live[p % bcnt].id;
                    }
                    if (new_leader != -1 && new_leader != leader) {
                        char nstate[256];
                        format_partition_state(nstate, sizeof(nstate), new_leader, reps, rep_cnt);
                        zk_set_data(b->zk, spath, nstate);
                        changed = 1;
                    }
                }
                free(reps);
            }
            free(sdata);
        }
        if (changed) {
            load_topic_from_zk(b, tnames[ti]);
            notify_other_brokers(b, tnames[ti]);
        }
    }

    free(live);
    zk_free_children(tnames, tcnt);
}

static void elect_controller(SimpleKafkaBroker *b);

static void on_controller_changed(ZkEventType evt, const char *path, void *ctx) {
    (void)path;
    SimpleKafkaBroker *b = (SimpleKafkaBroker *)ctx;
    if (!b->running) return;
    if (evt == ZK_EVT_NODE_DELETED) {
        elect_controller(b);
    } else {
        zk_watch_node(b->zk, "/controller", on_controller_changed, b);
    }
}

static void on_brokers_changed(const char *path, char **children, size_t count, void *ctx) {
    (void)path;
    (void)children;
    (void)count;
    SimpleKafkaBroker *b = (SimpleKafkaBroker *)ctx;
    if (!b->running) return;
    refresh_cluster_brokers(b);
    if (b->is_controller) {
        rebalance_partitions(b);
    } else {
        elect_controller(b);
    }
}

static void elect_controller(SimpleKafkaBroker *b) {
    if (!b->running) return;
    char id_buf[32];
    snprintf(id_buf, sizeof(id_buf), "%d", b->cfg.broker_id);
    if (zk_create_ephemeral(b->zk, "/controller", id_buf) == 0) {
        b->is_controller = 1;
        sk_mutex_lock(&b->meta_lock);
        b->controller_id = b->cfg.broker_id;
        sk_mutex_unlock(&b->meta_lock);
        rebalance_partitions(b);
    } else {
        b->is_controller = 0;
        char *cdata = NULL;
        if (zk_get_data(b->zk, "/controller", &cdata) == 0) {
            sk_mutex_lock(&b->meta_lock);
            b->controller_id = atoi(cdata);
            sk_mutex_unlock(&b->meta_lock);
            free(cdata);
        }
        zk_watch_node(b->zk, "/controller", on_controller_changed, b);
    }
}

static void replicate_to_followers(SimpleKafkaBroker *b, const char *topic, int32_t partition_id,
                                   const int32_t *followers, size_t follower_count,
                                   uint64_t offset, const uint8_t *msg, uint32_t msg_len) {
    for (size_t i = 0; i < follower_count; ++i) {
        BrokerInfo peer = {0};
        int found = 0;
        sk_mutex_lock(&b->meta_lock);
        const BrokerInfo *bi = find_broker_locked(b, followers[i]);
        if (bi) {
            peer = *bi;
            found = 1;
        }
        sk_mutex_unlock(&b->meta_lock);
        if (!found) continue;

        sk_socket_t s = sk_tcp_connect(peer.host, peer.port, 1000);
        if (s != SK_INVALID_SOCKET) {
            ProtocolBuffer req = encodeReplicateRequest(topic, partition_id, (int64_t)offset, msg, msg_len);
            if (proto_send_frame(s, &req) == 0) {
                ProtocolBuffer resp;
                if (proto_recv_frame(s, &resp) == 0) freeProtocolBuffer(&resp);
            }
            freeProtocolBuffer(&req);
            sk_socket_close(s);
        }
    }
}

static void forward_to_broker(const BrokerInfo *target, const ProtocolBuffer *req, sk_socket_t client_sock) {
    sk_socket_t s = sk_tcp_connect(target->host, target->port, 2000);
    if (s == SK_INVALID_SOCKET) {
        sendErrorResponse(client_sock, "Failed to reach target broker");
        return;
    }
    ProtocolBuffer resp;
    if (proto_send_frame(s, req) == 0 && proto_recv_frame(s, &resp) == 0) {
        proto_send_frame(client_sock, &resp);
        freeProtocolBuffer(&resp);
    } else {
        sendErrorResponse(client_sock, "Forwarded request failed");
    }
    sk_socket_close(s);
}

static void handle_produce(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req, const ProtocolBuffer *raw) {
    char *topic_name = proto_get_string(req);
    uint32_t part_u = 0, msg_len = 0;
    if (!topic_name || !proto_get_u32(req, &part_u) || !proto_get_u32(req, &msg_len) ||
        msg_len > req->length - req->position) {
        free(topic_name);
        sendErrorResponse(sock, "Invalid produce request");
        return;
    }
    const uint8_t *msg_ptr = proto_buf_cdata(req) + req->position;
    int32_t part_id = (int32_t)part_u;

    sk_mutex_lock(&b->meta_lock);
    BrokerTopic *t = find_topic_locked(b, topic_name);
    if (!t || part_id < 0 || (size_t)part_id >= t->partition_count) {
        sk_mutex_unlock(&b->meta_lock);
        free(topic_name);
        ProtocolBuffer resp = encodeProduceResponse(-1, -1, "Unknown topic or partition");
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
        return;
    }

    BrokerPartitionEntry *pe = &t->partitions[part_id];
    int32_t leader_id = pe->leader_id;
    if (leader_id != b->cfg.broker_id) {
        const BrokerInfo *leader = find_broker_locked(b, leader_id);
        BrokerInfo leader_copy;
        int has_leader = 0;
        if (leader) {
            leader_copy = *leader;
            has_leader = 1;
        }
        sk_mutex_unlock(&b->meta_lock);
        free(topic_name);
        if (has_leader) {
            forward_to_broker(&leader_copy, raw, sock);
        } else {
            ProtocolBuffer resp = encodeProduceResponse(-1, -1, "Leader unavailable");
            proto_send_frame(sock, &resp);
            freeProtocolBuffer(&resp);
        }
        return;
    }

    Partition *part = pe->local_part;
    int32_t followers[64];
    size_t fcnt = 0;
    for (size_t i = 0; i < pe->replica_count && fcnt < 64; ++i) {
        if (pe->replica_ids[i] != b->cfg.broker_id) followers[fcnt++] = pe->replica_ids[i];
    }
    sk_mutex_unlock(&b->meta_lock);

    if (!part) {
        free(topic_name);
        ProtocolBuffer resp = encodeProduceResponse(-1, -1, "Local partition missing");
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
        return;
    }

    int64_t offset = partition_append(part, msg_ptr, msg_len);
    if (offset < 0) {
        free(topic_name);
        ProtocolBuffer resp = encodeProduceResponse(-1, -1, "Append failed");
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
        return;
    }

    if (fcnt > 0) {
        replicate_to_followers(b, topic_name, part_id, followers, fcnt, (uint64_t)offset, msg_ptr, msg_len);
    }
    free(topic_name);

    ProtocolBuffer resp = encodeProduceResponse(offset, 0, "");
    proto_send_frame(sock, &resp);
    freeProtocolBuffer(&resp);
}

static uint32_t handle_produce_batch(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req, const ProtocolBuffer *raw) {
    char *topic_name = proto_get_string(req);
    uint32_t part_u = 0, count = 0;
    if (!topic_name || !proto_get_u32(req, &part_u) || !proto_get_u32(req, &count) || count == 0) {
        free(topic_name);
        sendErrorResponse(sock, "Invalid batch produce request");
        return 0;
    }
    int32_t part_id = (int32_t)part_u;

    sk_mutex_lock(&b->meta_lock);
    BrokerTopic *t = find_topic_locked(b, topic_name);
    if (!t || part_id < 0 || (size_t)part_id >= t->partition_count) {
        sk_mutex_unlock(&b->meta_lock);
        free(topic_name);
        ProtocolBuffer resp = encodeProduceResponse(-1, -1, "Unknown topic or partition");
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
        return 0;
    }
    BrokerPartitionEntry *pe = &t->partitions[part_id];
    int32_t leader_id = pe->leader_id;
    if (leader_id != b->cfg.broker_id) {
        const BrokerInfo *leader = find_broker_locked(b, leader_id);
        BrokerInfo leader_copy = {0};
        int has_leader = 0;
        if (leader) {
            leader_copy = *leader;
            has_leader = 1;
        }
        sk_mutex_unlock(&b->meta_lock);
        free(topic_name);
        if (has_leader) forward_to_broker(&leader_copy, raw, sock);
        else {
            ProtocolBuffer resp = encodeProduceResponse(-1, -1, "Leader unavailable");
            proto_send_frame(sock, &resp);
            freeProtocolBuffer(&resp);
        }
        return 0;
    }
    Partition *part = pe->local_part;
    int32_t followers[64];
    size_t fcnt = 0;
    for (size_t i = 0; i < pe->replica_count && fcnt < 64; ++i) {
        if (pe->replica_ids[i] != b->cfg.broker_id) followers[fcnt++] = pe->replica_ids[i];
    }
    sk_mutex_unlock(&b->meta_lock);

    if (!part) {
        free(topic_name);
        ProtocolBuffer resp = encodeProduceResponse(-1, -1, "Local partition missing");
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
        return 0;
    }

    int64_t first_offset = -1;
    uint32_t appended = 0;
    const uint8_t *rep_ptrs[256];
    uint32_t rep_lens[256];
    uint64_t rep_offs[256];
    uint32_t rep_cnt = 0;

    for (uint32_t i = 0; i < count; ++i) {
        uint32_t mlen = 0;
        if (!proto_get_u32(req, &mlen) || mlen > req->length - req->position) break;
        const uint8_t *mptr = proto_buf_cdata(req) + req->position;
        req->position += mlen;
        int64_t off = partition_append(part, mptr, mlen);
        if (off < 0) break;
        if (first_offset < 0) first_offset = off;
        if (fcnt > 0 && rep_cnt < 256) {
            rep_ptrs[rep_cnt] = mptr;
            rep_lens[rep_cnt] = mlen;
            rep_offs[rep_cnt] = (uint64_t)off;
            rep_cnt++;
        } else if (fcnt > 0) {
            replicate_to_followers(b, topic_name, part_id, followers, fcnt, (uint64_t)off, mptr, mlen);
        }
        appended++;
    }
    if (fcnt > 0 && rep_cnt > 0) {
        for (size_t fi = 0; fi < fcnt; ++fi) {
            BrokerInfo peer = {0};
            int found = 0;
            sk_mutex_lock(&b->meta_lock);
            const BrokerInfo *bi = find_broker_locked(b, followers[fi]);
            if (bi) { peer = *bi; found = 1; }
            sk_mutex_unlock(&b->meta_lock);
            if (!found) continue;
            sk_socket_t fs = sk_tcp_connect(peer.host, peer.port, 1000);
            if (fs != SK_INVALID_SOCKET) {
                for (uint32_t r = 0; r < rep_cnt; ++r) {
                    ProtocolBuffer rreq = encodeReplicateRequest(topic_name, part_id, (int64_t)rep_offs[r], rep_ptrs[r], rep_lens[r]);
                    if (proto_send_frame(fs, &rreq) == 0) {
                        ProtocolBuffer rresp;
                        if (proto_recv_frame(fs, &rresp) == 0) freeProtocolBuffer(&rresp);
                    }
                    freeProtocolBuffer(&rreq);
                }
                sk_socket_close(fs);
            }
        }
    }
    free(topic_name);

    ProtocolBuffer resp = encodeProduceResponse(first_offset, appended == count ? 0 : -1,
                                                appended == count ? "" : "Batch append partial/failed");
    proto_send_frame(sock, &resp);
    freeProtocolBuffer(&resp);
    return appended;
}

static void handle_fetch(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req) {
    char *topic_name = proto_get_string(req);
    uint32_t part_u = 0, max_bytes_u = 0;
    uint64_t offset_u = 0;
    if (!topic_name || !proto_get_u32(req, &part_u) || !proto_get_u64(req, &offset_u) ||
        !proto_get_u32(req, &max_bytes_u)) {
        free(topic_name);
        sendErrorResponse(sock, "Invalid fetch request");
        return;
    }
    int32_t part_id = (int32_t)part_u;

    sk_mutex_lock(&b->meta_lock);
    BrokerTopic *t = find_topic_locked(b, topic_name);
    Partition *part = (t && part_id >= 0 && (size_t)part_id < t->partition_count)
                          ? t->partitions[part_id].local_part
                          : NULL;
    sk_mutex_unlock(&b->meta_lock);
    free(topic_name);

    if (!part) {
        ProtocolBuffer resp = encodeFetchResponse(NULL, 0, -1, "Unknown topic or partition");
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
        return;
    }

    if (partition_sendfile_fetch(part, offset_u, max_bytes_u, sock) != 0) {
        ProtocolBuffer resp = encodeFetchResponse(NULL, 0, -1, "Read failed");
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
    }
}

static void on_kraft_role_change(KRaftRole role, int32_t leader_id, void *ctx) {
    SimpleKafkaBroker *b = (SimpleKafkaBroker *)ctx;
    b->is_controller = (role == KRAFT_LEADER) ? 1 : 0;
    sk_mutex_lock(&b->meta_lock);
    b->controller_id = leader_id;
    sk_mutex_unlock(&b->meta_lock);
}

static void on_kraft_apply(const KRaftLogEntry *entry, void *ctx) {
    SimpleKafkaBroker *b = (SimpleKafkaBroker *)ctx;
    char buf[512];
    strncpy(buf, entry->command, sizeof(buf) - 1);
    buf[sizeof(buf) - 1] = '\0';

    if (strncmp(buf, "TOPIC_CREATE|", 13) == 0) {
        char *p1 = buf + 13;
        char *sep = strchr(p1, '|');
        if (!sep) return;
        *sep = '\0';
        int num_parts = atoi(sep + 1);
        if (num_parts <= 0) return;

        sk_mutex_lock(&b->meta_lock);
        BrokerTopic *t = find_topic_locked(b, p1);
        if (!t) {
            BrokerTopic *arr = (BrokerTopic *)realloc(b->topics, (b->topic_count + 1) * sizeof(*arr));
            if (arr) {
                b->topics = arr;
                t = &b->topics[b->topic_count++];
                memset(t, 0, sizeof(*t));
                strncpy(t->name, p1, sizeof(t->name) - 1);
                t->partitions = (BrokerPartitionEntry *)calloc((size_t)num_parts, sizeof(BrokerPartitionEntry));
                if (t->partitions) {
                    t->partition_count = (size_t)num_parts;
                    for (int i = 0; i < num_parts; ++i) t->partitions[i].id = i;
                } else {
                    b->topic_count--;
                }
            }
        }
        sk_mutex_unlock(&b->meta_lock);
    } else if (strncmp(buf, "PART_STATE|", 11) == 0) {
        char *topic = buf + 11;
        char *s1 = strchr(topic, '|');
        if (!s1) return;
        *s1 = '\0';
        char *part_str = s1 + 1;
        char *s2 = strchr(part_str, '|');
        if (!s2) return;
        *s2 = '\0';
        int part_id = atoi(part_str);
        const char *state_str = s2 + 1;

        int32_t leader = -1;
        int32_t *reps = NULL;
        size_t rep_cnt = 0;
        if (parse_partition_state(state_str, &leader, &reps, &rep_cnt) != 0) return;

        int hosts_replica = 0;
        for (size_t r = 0; r < rep_cnt; ++r) {
            if (reps[r] == b->cfg.broker_id) {
                hosts_replica = 1;
                break;
            }
        }
        int32_t followers[64];
        size_t fcnt = 0;
        for (size_t r = 0; r < rep_cnt && fcnt < 64; ++r) {
            if (reps[r] != leader) followers[fcnt++] = reps[r];
        }

        sk_mutex_lock(&b->meta_lock);
        BrokerTopic *t = find_topic_locked(b, topic);
        if (t && part_id >= 0 && (size_t)part_id < t->partition_count) {
            BrokerPartitionEntry *pe = &t->partitions[part_id];
            free(pe->replica_ids);
            pe->replica_ids = reps;
            pe->replica_count = rep_cnt;
            pe->leader_id = leader;

            if (hosts_replica) {
                if (!pe->local_part) {
                    char pdir[768];
                    snprintf(pdir, sizeof(pdir), "%s/%s-%d", b->cfg.data_dir, topic, part_id);
                    PartitionConfig pcfg = b->cfg.partition_config;
                    snprintf(pcfg.tier_namespace, sizeof(pcfg.tier_namespace), "broker-%d/%s-%d",
                             b->cfg.broker_id, topic, part_id);
                    pe->local_part = partition_create(part_id, leader, followers, fcnt, pdir, &pcfg);
                } else {
                    partition_set_replication(pe->local_part, leader, followers, fcnt);
                }
            }
        } else {
            free(reps);
        }
        sk_mutex_unlock(&b->meta_lock);
    }
}

static void handle_metadata(SimpleKafkaBroker *b, sk_socket_t sock) {
    if (b->cfg.mode == BROKER_MODE_ZOOKEEPER) {
        refresh_cluster_brokers(b);
        load_all_topics(b);
    }

    sk_mutex_lock(&b->meta_lock);
    uint32_t bcnt = (uint32_t)b->cluster_broker_count;
    BrokerMetadata *bm = bcnt ? (BrokerMetadata *)calloc(bcnt, sizeof(*bm)) : NULL;
    for (uint32_t i = 0; i < bcnt; ++i) {
        bm[i].id = b->cluster_brokers[i].id;
        bm[i].host = b->cluster_brokers[i].host;
        bm[i].port = b->cluster_brokers[i].port;
    }

    uint32_t tcnt = (uint32_t)b->topic_count;
    TopicMetadata *tm = tcnt ? (TopicMetadata *)calloc(tcnt, sizeof(*tm)) : NULL;
    for (uint32_t i = 0; i < tcnt; ++i) {
        tm[i].name = b->topics[i].name;
        uint32_t pcnt = (uint32_t)b->topics[i].partition_count;
        tm[i].partition_count = pcnt;
        tm[i].partitions = pcnt ? (PartitionMetadata *)calloc(pcnt, sizeof(PartitionMetadata)) : NULL;
        for (uint32_t j = 0; j < pcnt; ++j) {
            tm[i].partitions[j].id = b->topics[i].partitions[j].id;
            tm[i].partitions[j].leader_id = b->topics[i].partitions[j].leader_id;
            tm[i].partitions[j].high_watermark = b->topics[i].partitions[j].local_part
                                                     ? (int64_t)partition_next_offset(b->topics[i].partitions[j].local_part)
                                                     : 0;
            tm[i].partitions[j].replica_count = (uint32_t)b->topics[i].partitions[j].replica_count;
            tm[i].partitions[j].replica_ids = b->topics[i].partitions[j].replica_ids;
        }
    }
    ProtocolBuffer resp = encodeMetadataResponse(bm, bcnt, tm, tcnt, 0, "");
    sk_mutex_unlock(&b->meta_lock);

    for (uint32_t i = 0; i < tcnt; ++i) free(tm[i].partitions);
    free(tm);
    free(bm);

    proto_send_frame(sock, &resp);
    freeProtocolBuffer(&resp);
}

static void handle_create_topic(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req, const ProtocolBuffer *raw) {
    char *topic_name = proto_get_string(req);
    uint32_t num_parts_u = 0;
    uint16_t rf_u = 0;
    if (!topic_name || !proto_get_u32(req, &num_parts_u) || !proto_get_u16(req, &rf_u) ||
        num_parts_u == 0 || rf_u == 0) {
        free(topic_name);
        ProtocolBuffer resp = encodeStatusResponse(SK_MSG_CREATE_TOPIC_RESPONSE, -1, "Invalid topic parameters");
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
        return;
    }

    if (!b->is_controller) {
        int32_t cid = -1;
        if (b->cfg.mode == BROKER_MODE_KRAFT) {
            cid = kraft_leader_id(b->kraft);
        } else {
            char *cdata = NULL;
            if (zk_get_data(b->zk, "/controller", &cdata) == 0) {
                cid = atoi(cdata);
                free(cdata);
            }
        }
        BrokerInfo ctrl;
        int has_ctrl = 0;
        sk_mutex_lock(&b->meta_lock);
        const BrokerInfo *bi = find_broker_locked(b, cid);
        if (bi) {
            ctrl = *bi;
            has_ctrl = 1;
        }
        sk_mutex_unlock(&b->meta_lock);
        free(topic_name);
        if (has_ctrl) {
            forward_to_broker(&ctrl, raw, sock);
        } else {
            ProtocolBuffer resp = encodeStatusResponse(SK_MSG_CREATE_TOPIC_RESPONSE, -1, "Controller unavailable");
            proto_send_frame(sock, &resp);
            freeProtocolBuffer(&resp);
        }
        return;
    }

    if (b->cfg.mode == BROKER_MODE_ZOOKEEPER) {
        refresh_cluster_brokers(b);
    }
    sk_mutex_lock(&b->meta_lock);
    size_t bcnt = b->cluster_broker_count;
    BrokerInfo *live = bcnt ? (BrokerInfo *)malloc(bcnt * sizeof(BrokerInfo)) : NULL;
    if (live && bcnt) memcpy(live, b->cluster_brokers, bcnt * sizeof(BrokerInfo));
    sk_mutex_unlock(&b->meta_lock);

    if (bcnt == 0 || rf_u > bcnt) {
        free(live);
        free(topic_name);
        ProtocolBuffer resp = encodeStatusResponse(SK_MSG_CREATE_TOPIC_RESPONSE, -1,
                                                   "Replication factor exceeds available brokers");
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
        return;
    }

    if (b->cfg.mode == BROKER_MODE_KRAFT) {
        char cmd[512];
        snprintf(cmd, sizeof(cmd), "TOPIC_CREATE|%s|%u", topic_name, num_parts_u);
        if (kraft_propose(b->kraft, cmd, 3000) != 0) {
            free(live);
            free(topic_name);
            ProtocolBuffer resp = encodeStatusResponse(SK_MSG_CREATE_TOPIC_RESPONSE, -1, "KRaft commit failed");
            proto_send_frame(sock, &resp);
            freeProtocolBuffer(&resp);
            return;
        }
        for (uint32_t p = 0; p < num_parts_u; ++p) {
            int32_t reps[64];
            size_t rcnt = rf_u < 64 ? rf_u : 64;
            for (size_t r = 0; r < rcnt; ++r) {
                reps[r] = live[(p + r) % bcnt].id;
            }
            char sdata[256];
            format_partition_state(sdata, sizeof(sdata), reps[0], reps, rcnt);
            snprintf(cmd, sizeof(cmd), "PART_STATE|%s|%u|%s", topic_name, p, sdata);
            kraft_propose(b->kraft, cmd, 3000);
        }
        free(live);
        free(topic_name);
        ProtocolBuffer resp = encodeStatusResponse(SK_MSG_CREATE_TOPIC_RESPONSE, 0, "");
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
        return;
    }

    char tpath[256], tdata[128];
    snprintf(tpath, sizeof(tpath), "/topics/%s", topic_name);
    snprintf(tdata, sizeof(tdata), "partitions=%u;replication=%u", num_parts_u, rf_u);
    zk_create_path(b->zk, tpath);
    zk_create_persistent(b->zk, tpath, tdata);

    char ppath[320];
    snprintf(ppath, sizeof(ppath), "/topics/%s/partitions", topic_name);
    zk_create_path(b->zk, ppath);

    for (uint32_t p = 0; p < num_parts_u; ++p) {
        int32_t reps[64];
        size_t rcnt = rf_u < 64 ? rf_u : 64;
        for (size_t r = 0; r < rcnt; ++r) {
            reps[r] = live[(p + r) % bcnt].id;
        }
        char spath[320], sdata[256];
        snprintf(spath, sizeof(spath), "/topics/%s/partitions/%u", topic_name, p);
        zk_create_path(b->zk, spath);
        snprintf(spath, sizeof(spath), "/topics/%s/partitions/%u/state", topic_name, p);
        format_partition_state(sdata, sizeof(sdata), reps[0], reps, rcnt);
        zk_create_persistent(b->zk, spath, sdata);
    }
    free(live);

    load_topic_from_zk(b, topic_name);
    notify_other_brokers(b, topic_name);
    free(topic_name);

    ProtocolBuffer resp = encodeStatusResponse(SK_MSG_CREATE_TOPIC_RESPONSE, 0, "");
    proto_send_frame(sock, &resp);
    freeProtocolBuffer(&resp);
}

static void handle_replicate(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req) {
    char *topic_name = proto_get_string(req);
    uint32_t part_u = 0, msg_len = 0;
    uint64_t offset_u = 0;
    if (!topic_name || !proto_get_u32(req, &part_u) || !proto_get_u64(req, &offset_u) ||
        !proto_get_u32(req, &msg_len) || msg_len > req->length - req->position) {
        free(topic_name);
        sendErrorResponse(sock, "Invalid replicate request");
        return;
    }
    const uint8_t *msg_ptr = proto_buf_cdata(req) + req->position;
    int32_t part_id = (int32_t)part_u;

    sk_mutex_lock(&b->meta_lock);
    BrokerTopic *t = find_topic_locked(b, topic_name);
    Partition *part = (t && part_id >= 0 && (size_t)part_id < t->partition_count)
                          ? t->partitions[part_id].local_part
                          : NULL;
    sk_mutex_unlock(&b->meta_lock);

    if (!part) {
        load_topic_from_zk(b, topic_name);
        sk_mutex_lock(&b->meta_lock);
        t = find_topic_locked(b, topic_name);
        part = (t && part_id >= 0 && (size_t)part_id < t->partition_count)
                   ? t->partitions[part_id].local_part
                   : NULL;
        sk_mutex_unlock(&b->meta_lock);
    }
    free(topic_name);

    int64_t rc = part ? partition_append_at(part, offset_u, msg_ptr, msg_len) : -1;
    ProtocolBuffer resp = encodeStatusResponse(SK_MSG_REPLICATE_RESPONSE, rc >= 0 ? 0 : -1,
                                               rc >= 0 ? "" : "Replication append failed");
    proto_send_frame(sock, &resp);
    freeProtocolBuffer(&resp);
}

static ConsumerGroup *find_or_create_group_locked(SimpleKafkaBroker *b, const char *group_id) {
    for (size_t i = 0; i < b->group_count; ++i) {
        if (strcmp(b->groups[i].group_id, group_id) == 0) return &b->groups[i];
    }
    if (b->group_count == b->group_cap) {
        size_t cap = b->group_cap ? b->group_cap * 2 : 8;
        ConsumerGroup *arr = (ConsumerGroup *)realloc(b->groups, cap * sizeof(*arr));
        if (!arr) return NULL;
        b->groups = arr;
        b->group_cap = cap;
    }
    ConsumerGroup *g = &b->groups[b->group_count++];
    memset(g, 0, sizeof(*g));
    strncpy(g->group_id, group_id, sizeof(g->group_id) - 1);
    return g;
}

static int cmp_group_member(const void *a, const void *b) {
    const GroupMember *ma = (const GroupMember *)a;
    const GroupMember *mb = (const GroupMember *)b;
    return strcmp(ma->member_id, mb->member_id);
}

static void save_consumer_offsets_locked(SimpleKafkaBroker *b) {
    char path[600];
    snprintf(path, sizeof(path), "%s/__consumer_offsets.dat", b->cfg.data_dir);
    FILE *f = fopen(path, "wb");
    if (!f) return;
    for (size_t i = 0; i < b->group_count; ++i) {
        const ConsumerGroup *g = &b->groups[i];
        for (size_t j = 0; j < g->offset_count; ++j) {
            fprintf(f, "%s|%s|%d|%lld\n",
                    g->group_id, g->offsets[j].topic, g->offsets[j].partition,
                    (long long)g->offsets[j].offset);
        }
    }
    fclose(f);
}

static void load_consumer_offsets(SimpleKafkaBroker *b) {
    char path[600];
    snprintf(path, sizeof(path), "%s/__consumer_offsets.dat", b->cfg.data_dir);
    FILE *f = fopen(path, "rb");
    if (!f) return;
    char line[512];
    sk_mutex_lock(&b->group_lock);
    while (fgets(line, sizeof(line), f)) {
        char *s1 = strchr(line, '|');
        char *s2 = s1 ? strchr(s1 + 1, '|') : NULL;
        char *s3 = s2 ? strchr(s2 + 1, '|') : NULL;
        if (!s1 || !s2 || !s3) continue;
        *s1 = '\0';
        *s2 = '\0';
        *s3 = '\0';
        ConsumerGroup *g = find_or_create_group_locked(b, line);
        if (!g) continue;
        int32_t part = (int32_t)atoi(s2 + 1);
        int64_t off = (int64_t)strtoll(s3 + 1, NULL, 10);
        if (g->offset_count == g->offset_cap) {
            size_t cap = g->offset_cap ? g->offset_cap * 2 : 8;
            GroupOffset *arr = (GroupOffset *)realloc(g->offsets, cap * sizeof(*arr));
            if (!arr) continue;
            g->offsets = arr;
            g->offset_cap = cap;
        }
        GroupOffset *go = &g->offsets[g->offset_count++];
        memset(go, 0, sizeof(*go));
        strncpy(go->topic, s1 + 1, sizeof(go->topic) - 1);
        go->partition = part;
        go->offset = off;
    }
    sk_mutex_unlock(&b->group_lock);
    fclose(f);
}

static void handle_join_group(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req) {
    char *group_id = proto_get_string(req);
    char *member_id = proto_get_string(req);
    char *topic = proto_get_string(req);
    if (!group_id || !member_id || !topic) {
        free(group_id);
        free(member_id);
        free(topic);
        ProtocolBuffer resp = encodeJoinGroupResponse(NULL, 0, -1, "Invalid join group request");
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
        return;
    }

    if (b->cfg.mode == BROKER_MODE_ZOOKEEPER) load_all_topics(b);
    sk_mutex_lock(&b->meta_lock);
    BrokerTopic *t = find_topic_locked(b, topic);
    size_t num_parts = t ? t->partition_count : 0;
    sk_mutex_unlock(&b->meta_lock);

    if (num_parts == 0) {
        free(group_id);
        free(member_id);
        free(topic);
        ProtocolBuffer resp = encodeJoinGroupResponse(NULL, 0, -1, "Unknown topic");
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
        return;
    }

    sk_mutex_lock(&b->group_lock);
    ConsumerGroup *g = find_or_create_group_locked(b, group_id);
    int32_t *assigned = (int32_t *)malloc(num_parts * sizeof(int32_t));
    uint32_t acnt = 0;

    if (g && assigned) {
        int found = 0;
        for (size_t i = 0; i < g->member_count; ++i) {
            if (strcmp(g->members[i].member_id, member_id) == 0) {
                strncpy(g->members[i].topic, topic, sizeof(g->members[i].topic) - 1);
                found = 1;
                break;
            }
        }
        if (!found && g->member_count < 64) {
            GroupMember *m = &g->members[g->member_count++];
            memset(m, 0, sizeof(*m));
            strncpy(m->member_id, member_id, sizeof(m->member_id) - 1);
            strncpy(m->topic, topic, sizeof(m->topic) - 1);
        }
        qsort(g->members, g->member_count, sizeof(GroupMember), cmp_group_member);

        size_t topic_members = 0;
        size_t my_rank = 0;
        for (size_t i = 0; i < g->member_count; ++i) {
            if (strcmp(g->members[i].topic, topic) == 0) {
                if (strcmp(g->members[i].member_id, member_id) == 0) my_rank = topic_members;
                topic_members++;
            }
        }
        if (topic_members > 0) {
            for (size_t p = 0; p < num_parts; ++p) {
                if ((p % topic_members) == my_rank) assigned[acnt++] = (int32_t)p;
            }
        }
    }
    sk_mutex_unlock(&b->group_lock);

    ProtocolBuffer resp = encodeJoinGroupResponse(assigned, acnt, g ? 0 : -1, g ? "" : "Group error");
    proto_send_frame(sock, &resp);
    freeProtocolBuffer(&resp);
    free(assigned);
    free(group_id);
    free(member_id);
    free(topic);
}

static void handle_leave_group(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req) {
    char *group_id = proto_get_string(req);
    char *member_id = proto_get_string(req);
    if (group_id && member_id) {
        sk_mutex_lock(&b->group_lock);
        for (size_t i = 0; i < b->group_count; ++i) {
            if (strcmp(b->groups[i].group_id, group_id) == 0) {
                ConsumerGroup *g = &b->groups[i];
                for (size_t j = 0; j < g->member_count; ++j) {
                    if (strcmp(g->members[j].member_id, member_id) == 0) {
                        g->members[j] = g->members[--g->member_count];
                        break;
                    }
                }
                break;
            }
        }
        sk_mutex_unlock(&b->group_lock);
    }
    free(group_id);
    free(member_id);
    ProtocolBuffer resp = encodeStatusResponse(SK_MSG_LEAVE_GROUP_RESP, 0, "");
    proto_send_frame(sock, &resp);
    freeProtocolBuffer(&resp);
}

static void handle_commit_offset(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req) {
    char *group_id = proto_get_string(req);
    char *topic = proto_get_string(req);
    uint32_t part_u = 0;
    uint64_t off_u = 0;
    if (!group_id || !topic || !proto_get_u32(req, &part_u) || !proto_get_u64(req, &off_u)) {
        free(group_id);
        free(topic);
        ProtocolBuffer resp = encodeStatusResponse(SK_MSG_COMMIT_OFFSET_RESP, -1, "Invalid commit offset");
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
        return;
    }

    int ok = 0;
    sk_mutex_lock(&b->group_lock);
    ConsumerGroup *g = find_or_create_group_locked(b, group_id);
    if (g) {
        int updated = 0;
        for (size_t i = 0; i < g->offset_count; ++i) {
            if (g->offsets[i].partition == (int32_t)part_u && strcmp(g->offsets[i].topic, topic) == 0) {
                g->offsets[i].offset = (int64_t)off_u;
                updated = 1;
                ok = 1;
                break;
            }
        }
        if (!updated) {
            if (g->offset_count == g->offset_cap) {
                size_t cap = g->offset_cap ? g->offset_cap * 2 : 8;
                GroupOffset *arr = (GroupOffset *)realloc(g->offsets, cap * sizeof(*arr));
                if (arr) {
                    g->offsets = arr;
                    g->offset_cap = cap;
                }
            }
            if (g->offset_count < g->offset_cap) {
                GroupOffset *go = &g->offsets[g->offset_count++];
                memset(go, 0, sizeof(*go));
                strncpy(go->topic, topic, sizeof(go->topic) - 1);
                go->partition = (int32_t)part_u;
                go->offset = (int64_t)off_u;
                ok = 1;
            }
        }
        if (ok) save_consumer_offsets_locked(b);
    }
    sk_mutex_unlock(&b->group_lock);

    free(group_id);
    free(topic);
    ProtocolBuffer resp = encodeStatusResponse(SK_MSG_COMMIT_OFFSET_RESP, ok ? 0 : -1, ok ? "" : "Commit failed");
    proto_send_frame(sock, &resp);
    freeProtocolBuffer(&resp);
}

static void handle_fetch_offset(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req) {
    char *group_id = proto_get_string(req);
    char *topic = proto_get_string(req);
    uint32_t part_u = 0;
    if (!group_id || !topic || !proto_get_u32(req, &part_u)) {
        free(group_id);
        free(topic);
        ProtocolBuffer resp = encodeFetchOffsetResponse(-1, -1, "Invalid fetch offset");
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
        return;
    }

    int64_t found_off = -1;
    sk_mutex_lock(&b->group_lock);
    for (size_t i = 0; i < b->group_count; ++i) {
        if (strcmp(b->groups[i].group_id, group_id) == 0) {
            const ConsumerGroup *g = &b->groups[i];
            for (size_t j = 0; j < g->offset_count; ++j) {
                if (g->offsets[j].partition == (int32_t)part_u && strcmp(g->offsets[j].topic, topic) == 0) {
                    found_off = g->offsets[j].offset;
                    break;
                }
            }
            break;
        }
    }
    sk_mutex_unlock(&b->group_lock);

    free(group_id);
    free(topic);
    ProtocolBuffer resp = encodeFetchOffsetResponse(found_off, 0, "");
    proto_send_frame(sock, &resp);
    freeProtocolBuffer(&resp);
}

static void handle_topic_notification(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req) {
    char *topic_name = proto_get_string(req);
    if (topic_name) {
        load_topic_from_zk(b, topic_name);
        free(topic_name);
    }
    ProtocolBuffer resp = encodeStatusResponse(SK_MSG_TOPIC_NOTIFICATION_RESPONSE, 0, "");
    proto_send_frame(sock, &resp);
    freeProtocolBuffer(&resp);
}

static const char *effective_advertise_host(const SimpleKafkaBroker *b) {
    if (b->cfg.advertise_host[0] != '\0') return b->cfg.advertise_host;
    if (strcmp(b->cfg.host, "0.0.0.0") == 0) return "127.0.0.1";
    return b->cfg.host;
}

static int constant_time_streq(const char *a, const char *b) {
    size_t la = strlen(a), lb = strlen(b);
    size_t maxl = la > lb ? la : lb;
    volatile unsigned char diff = (unsigned char)(la != lb);
    for (size_t i = 0; i < maxl; ++i) {
        unsigned char ca = (i < la) ? (unsigned char)a[i] : 0;
        unsigned char cb = (i < lb) ? (unsigned char)b[i] : 0;
        diff |= (unsigned char)(ca ^ cb);
    }
    return diff == 0;
}

static void serve_client_socket(SimpleKafkaBroker *b, sk_socket_t sock) {
    sk_socket_set_nodelay(sock, 1);
    int authed = (b->cfg.auth_token[0] == '\0') ? 1 : 0;
    while (b->running) {
        sk_pollfd_t pfd;
        pfd.fd = sock;
        pfd.events = POLLIN;
        pfd.revents = 0;
        int r = sk_poll(&pfd, 1, 50);
        if (r < 0) break;
        if (r == 0) continue;

        ProtocolBuffer frame;
        if (proto_recv_frame(sock, &frame) != 0) break;

        uint8_t msg_type = 0;
        if (!proto_get_u8(&frame, &msg_type)) {
            freeProtocolBuffer(&frame);
            break;
        }
        uint64_t t0 = sk_now_us();
        size_t req_len = frame.length;

        if (msg_type == SK_MSG_API_VERSIONS) {
            ProtocolBuffer resp = encodeApiVersionsResponse(1, 1, (uint8_t)(b->cfg.auth_token[0] != '\0'));
            proto_send_frame(sock, &resp);
            freeProtocolBuffer(&resp);
            freeProtocolBuffer(&frame);
            continue;
        }

        if (msg_type == SK_MSG_AUTH) {
            char *tok = proto_get_string(&frame);
            int ok = (b->cfg.auth_token[0] == '\0') || (tok && constant_time_streq(tok, b->cfg.auth_token));
            free(tok);
            if (ok) authed = 1;
            ProtocolBuffer resp = encodeStatusResponse(SK_MSG_AUTH_RESP, ok ? 0 : -1, ok ? "" : "unauthorized");
            proto_send_frame(sock, &resp);
            freeProtocolBuffer(&resp);
            freeProtocolBuffer(&frame);
            continue;
        }

        if (!authed && msg_type != SK_MSG_RAFT_VOTE_REQ && msg_type != SK_MSG_RAFT_APPEND_REQ) {
            sendErrorResponse(sock, "Authentication required");
            freeProtocolBuffer(&frame);
            continue;
        }

        switch (msg_type) {
            case SK_MSG_PRODUCE:
                handle_produce(b, sock, &frame, &frame);
                metrics_record_request(&b->metrics, msg_type, sk_now_us() - t0, req_len, 0, 1, 0, 0);
                break;
            case SK_MSG_PRODUCE_BATCH: {
                uint32_t n = handle_produce_batch(b, sock, &frame, &frame);
                metrics_record_request(&b->metrics, SK_MSG_PRODUCE, sk_now_us() - t0, req_len, 0, n, 0, n == 0);
                break;
            }
            case SK_MSG_FETCH:
                handle_fetch(b, sock, &frame);
                metrics_record_request(&b->metrics, msg_type, sk_now_us() - t0, 0, 0, 0, 0, 0);
                break;
            case SK_MSG_METADATA:
                handle_metadata(b, sock);
                metrics_record_request(&b->metrics, msg_type, sk_now_us() - t0, 0, 0, 0, 0, 0);
                break;
            case SK_MSG_CREATE_TOPIC:
                handle_create_topic(b, sock, &frame, &frame);
                metrics_record_request(&b->metrics, msg_type, sk_now_us() - t0, 0, 0, 0, 0, 0);
                break;
            case SK_MSG_REPLICATE:
                handle_replicate(b, sock, &frame);
                metrics_record_request(&b->metrics, msg_type, sk_now_us() - t0, req_len, 0, 1, 0, 0);
                break;
            case SK_MSG_TOPIC_NOTIFICATION:
                handle_topic_notification(b, sock, &frame);
                metrics_record_request(&b->metrics, msg_type, sk_now_us() - t0, 0, 0, 0, 0, 0);
                break;
            case SK_MSG_JOIN_GROUP:
                handle_join_group(b, sock, &frame);
                metrics_record_request(&b->metrics, msg_type, sk_now_us() - t0, 0, 0, 0, 0, 0);
                break;
            case SK_MSG_LEAVE_GROUP:
                handle_leave_group(b, sock, &frame);
                metrics_record_request(&b->metrics, msg_type, sk_now_us() - t0, 0, 0, 0, 0, 0);
                break;
            case SK_MSG_COMMIT_OFFSET:
                handle_commit_offset(b, sock, &frame);
                metrics_record_request(&b->metrics, msg_type, sk_now_us() - t0, 0, 0, 0, 0, 0);
                break;
            case SK_MSG_FETCH_OFFSET:
                handle_fetch_offset(b, sock, &frame);
                metrics_record_request(&b->metrics, msg_type, sk_now_us() - t0, 0, 0, 0, 0, 0);
                break;
            case SK_MSG_RAFT_VOTE_REQ:
            case SK_MSG_RAFT_APPEND_REQ:
                kraft_handle_rpc(b->kraft, msg_type, &frame, sock);
                break;
            default:
                sendErrorResponse(sock, "Unknown message type");
                metrics_record_request(&b->metrics, msg_type, sk_now_us() - t0, 0, 0, 0, 0, 1);
                break;
        }
        freeProtocolBuffer(&frame);
    }
    sk_socket_close(sock);
}

static void *broker_worker_loop(void *arg) {
    SimpleKafkaBroker *b = (SimpleKafkaBroker *)arg;
    while (1) {
        sk_mutex_lock(&b->q_lock);
        while (b->q_count == 0 && b->running) {
            sk_cond_wait(&b->q_not_empty, &b->q_lock);
        }
        if (!b->running && b->q_count == 0) {
            sk_mutex_unlock(&b->q_lock);
            break;
        }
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
        sk_pollfd_t pfd;
        pfd.fd = b->server_fd;
        pfd.events = POLLIN;
        pfd.revents = 0;
        int r = sk_poll(&pfd, 1, 50);
        if (r <= 0) continue;

        sk_socket_t cfd = accept(b->server_fd, NULL, NULL);
        if (cfd == SK_INVALID_SOCKET) continue;

        sk_mutex_lock(&b->q_lock);
        if (b->q_count < BROKER_CONN_QUEUE_CAP) {
            b->conn_queue[b->q_tail] = cfd;
            b->q_tail = (b->q_tail + 1) % BROKER_CONN_QUEUE_CAP;
            b->q_count++;
            sk_cond_signal(&b->q_not_empty);
        } else {
            sk_socket_close(cfd);
        }
        sk_mutex_unlock(&b->q_lock);
    }
    return NULL;
}

SimpleKafkaBroker *broker_create(const BrokerConfig *cfg) {
    if (!cfg) return NULL;
    SimpleKafkaBroker *b = (SimpleKafkaBroker *)calloc(1, sizeof(*b));
    if (!b) return NULL;
    b->cfg = *cfg;
    b->server_fd = SK_INVALID_SOCKET;
    b->controller_id = -1;
    sk_mutex_init(&b->meta_lock);
    sk_mutex_init(&b->group_lock);
    sk_mutex_init(&b->q_lock);
    sk_cond_init(&b->q_not_empty);
    metrics_init(&b->metrics);

    if (sk_mkdir_p(b->cfg.data_dir) != 0) {
        broker_destroy(b);
        return NULL;
    }
    load_consumer_offsets(b);
    if (b->cfg.mode == BROKER_MODE_KRAFT) {
        b->kraft = kraft_create(b->cfg.broker_id, b->cfg.kraft_peers, b->cfg.kraft_peer_count,
                                on_kraft_apply, on_kraft_role_change, b);
        if (!b->kraft) {
            broker_destroy(b);
            return NULL;
        }
        if (b->cfg.kraft_peer_count > 0) {
            b->cluster_brokers = (BrokerInfo *)calloc(b->cfg.kraft_peer_count, sizeof(BrokerInfo));
            if (b->cluster_brokers) {
                for (size_t i = 0; i < b->cfg.kraft_peer_count; ++i) {
                    b->cluster_brokers[i] = broker_info_create(
                        b->cfg.kraft_peers[i].id, b->cfg.kraft_peers[i].host, b->cfg.kraft_peers[i].port);
                }
                b->cluster_broker_count = b->cfg.kraft_peer_count;
            }
        }
    } else {
        b->zk = zk_client_create(b->cfg.zk_host, b->cfg.zk_port);
        if (!b->zk) {
            broker_destroy(b);
            return NULL;
        }
    }
    return b;
}

int broker_bind(SimpleKafkaBroker *b) {
    if (!b) return -1;
    if (b->server_fd != SK_INVALID_SOCKET) return 0;
    uint16_t actual = b->cfg.port;
    b->server_fd = sk_tcp_listen(b->cfg.host, b->cfg.port, 64, &actual);
    if (b->server_fd == SK_INVALID_SOCKET) return -1;
    b->bound_port = actual;
    return 0;
}

void broker_set_kraft_peers(SimpleKafkaBroker *b, const KRaftPeer *peers, size_t count) {
    if (!b || b->cfg.mode != BROKER_MODE_KRAFT) return;
    size_t n = count < 32 ? count : 32;
    if (n > 0 && peers) {
        memcpy(b->cfg.kraft_peers, peers, n * sizeof(KRaftPeer));
        b->cfg.kraft_peer_count = n;
    } else {
        b->cfg.kraft_peer_count = 0;
    }
    if (b->kraft) kraft_set_peers(b->kraft, b->cfg.kraft_peers, b->cfg.kraft_peer_count);

    sk_mutex_lock(&b->meta_lock);
    free(b->cluster_brokers);
    b->cluster_brokers = n ? (BrokerInfo *)calloc(n, sizeof(BrokerInfo)) : NULL;
    if (n && b->cluster_brokers) {
        for (size_t i = 0; i < n; ++i) {
            b->cluster_brokers[i] = broker_info_create(peers[i].id, peers[i].host, peers[i].port);
        }
        b->cluster_broker_count = n;
    } else {
        b->cluster_broker_count = 0;
    }
    sk_mutex_unlock(&b->meta_lock);
}

int broker_start(SimpleKafkaBroker *b) {
    if (!b || b->started) return -1;

    if (broker_bind(b) != 0) return -1;

    if (b->cfg.mode == BROKER_MODE_ZOOKEEPER) {
        if (zk_client_connect(b->zk) != 0) {
            sk_socket_close(b->server_fd);
            b->server_fd = SK_INVALID_SOCKET;
            return -1;
        }
    }

    b->running = 1;
    b->started = 1;

    for (int i = 0; i < BROKER_WORKER_THREADS; ++i) {
        sk_thread_create(&b->workers[i], broker_worker_loop, b);
    }
    sk_thread_create(&b->accept_thread, broker_accept_loop, b);

    if (b->cfg.mode == BROKER_MODE_KRAFT) {
        if (kraft_start(b->kraft) != 0) {
            broker_stop(b);
            return -1;
        }
    } else {
        char zpath[128], zdata[256];
        snprintf(zpath, sizeof(zpath), "/brokers/ids/%d", b->cfg.broker_id);
        snprintf(zdata, sizeof(zdata), "%s:%u", effective_advertise_host(b), (unsigned)b->bound_port);
        if (zk_create_ephemeral(b->zk, zpath, zdata) != 0) {
            broker_stop(b);
            return -1;
        }

        refresh_cluster_brokers(b);
        zk_watch_children(b->zk, "/brokers/ids", on_brokers_changed, b);
        elect_controller(b);
        load_all_topics(b);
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
    for (int i = 0; i < BROKER_WORKER_THREADS; ++i) {
        sk_thread_join(b->workers[i]);
    }

    if (b->server_fd != SK_INVALID_SOCKET) {
        sk_socket_close(b->server_fd);
        b->server_fd = SK_INVALID_SOCKET;
    }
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
    metrics_destroy(&b->metrics);
    free(b);
}

BrokerMetricsSnapshot broker_get_metrics(SimpleKafkaBroker *b) {
    if (!b) {
        BrokerMetricsSnapshot empty;
        memset(&empty, 0, sizeof(empty));
        return empty;
    }
    return metrics_snapshot(&b->metrics);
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
    BrokerTopic *t = find_topic_locked(b, topic);
    int32_t leader = (t && partition_id >= 0 && (size_t)partition_id < t->partition_count)
                         ? t->partitions[partition_id].leader_id
                         : -1;
    sk_mutex_unlock(&b->meta_lock);
    return leader;
}
