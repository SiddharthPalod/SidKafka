#include "broker_internal.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int cmp_broker_id(const void *a, const void *b) {
    const BrokerInfo *ba = (const BrokerInfo *)a;
    const BrokerInfo *bb = (const BrokerInfo *)b;
    return (ba->id > bb->id) - (ba->id < bb->id);
}

static int is_broker_alive(const BrokerInfo *list, size_t count, int32_t id) {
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

int bk_parse_partition_state(const char *data, int32_t *out_leader, int32_t **out_replicas, size_t *out_count) {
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
            if (*rp == ',' || *rp == ' ') { rp++; continue; }
            char *end = NULL;
            long val = strtol(rp, &end, 10);
            if (end == rp) break;
            if (cnt == cap) {
                size_t ncap = cap ? cap * 2 : 4;
                int32_t *tmp = (int32_t *)realloc(reps, ncap * sizeof(int32_t));
                if (!tmp) { free(reps); return -1; }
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

void bk_format_partition_state(char *buf, size_t cap, int32_t leader, const int32_t *reps, size_t count) {
    int off = snprintf(buf, cap, "leader=%d;replicas=", leader);
    for (size_t i = 0; i < count && off > 0 && (size_t)off < cap; ++i) {
        off += snprintf(buf + off, cap - (size_t)off, "%s%d", i == 0 ? "" : ",", reps[i]);
    }
}

void bk_zk_refresh_brokers(SimpleKafkaBroker *b) {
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
            if (parse_broker_data((int32_t)atoi(ids[i]), data, &info) == 0) list[valid++] = info;
            free(data);
        }
    }
    zk_free_children(ids, count);
    if (valid > 1) qsort(list, valid, sizeof(BrokerInfo), cmp_broker_id);

    sk_mutex_lock(&b->meta_lock);
    free(b->cluster_brokers);
    b->cluster_brokers = list;
    b->cluster_broker_count = valid;
    sk_mutex_unlock(&b->meta_lock);
}

static void ensure_topic_entry(SimpleKafkaBroker *b, const char *topic_name, int num_parts) {
    sk_mutex_lock(&b->meta_lock);
    if (!bk_find_topic_locked(b, topic_name)) {
        BrokerTopic *arr = (BrokerTopic *)realloc(b->topics, (b->topic_count + 1) * sizeof(*arr));
        if (arr) {
            b->topics = arr;
            BrokerTopic *t = &b->topics[b->topic_count++];
            memset(t, 0, sizeof(*t));
            strncpy(t->name, topic_name, sizeof(t->name) - 1);
            t->partitions = (BrokerPartitionEntry *)calloc((size_t)num_parts, sizeof(BrokerPartitionEntry));
            if (t->partitions) {
                t->partition_count = (size_t)num_parts;
                for (int p = 0; p < num_parts; ++p) t->partitions[p].id = p;
            } else {
                b->topic_count--;
            }
        }
    }
    sk_mutex_unlock(&b->meta_lock);
}

static void apply_zk_partition_state(SimpleKafkaBroker *b, const char *topic_name, int p,
                                     int32_t leader, int32_t *reps, size_t rep_cnt) {
    int hosts_replica = 0;
    int32_t followers[64];
    size_t fcnt = 0;
    for (size_t r = 0; r < rep_cnt; ++r) {
        if (reps[r] == b->cfg.broker_id) hosts_replica = 1;
        if (reps[r] != leader && fcnt < 64) followers[fcnt++] = reps[r];
    }

    sk_mutex_lock(&b->meta_lock);
    BrokerTopic *t = bk_find_topic_locked(b, topic_name);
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

void bk_zk_load_topic(SimpleKafkaBroker *b, const char *topic_name) {
    char tpath[256];
    snprintf(tpath, sizeof(tpath), "/topics/%s", topic_name);
    char *tdata = NULL;
    if (zk_get_data(b->zk, tpath, &tdata) != 0) return;

    int num_parts = 0;
    const char *pp = strstr(tdata, "partitions=");
    if (pp) num_parts = atoi(pp + 11);
    free(tdata);
    if (num_parts <= 0) return;

    ensure_topic_entry(b, topic_name, num_parts);

    for (int p = 0; p < num_parts; ++p) {
        char spath[320];
        snprintf(spath, sizeof(spath), "/topics/%s/partitions/%d/state", topic_name, p);
        char *sdata = NULL;
        if (zk_get_data(b->zk, spath, &sdata) != 0) continue;
        int32_t leader = -1;
        int32_t *reps = NULL;
        size_t rep_cnt = 0;
        if (bk_parse_partition_state(sdata, &leader, &reps, &rep_cnt) == 0) {
            apply_zk_partition_state(b, topic_name, p, leader, reps, rep_cnt);
        }
        free(sdata);
    }
}

void bk_zk_load_all_topics(SimpleKafkaBroker *b) {
    char **tnames = NULL;
    size_t tcnt = 0;
    if (zk_get_children(b->zk, "/topics", &tnames, &tcnt) != 0) return;
    for (size_t i = 0; i < tcnt; ++i) bk_zk_load_topic(b, tnames[i]);
    zk_free_children(tnames, tcnt);
}

void bk_zk_notify_others(SimpleKafkaBroker *b, const char *topic_name) {
    BrokerInfo peers[64];
    size_t peer_cnt = 0;
    sk_mutex_lock(&b->meta_lock);
    for (size_t i = 0; i < b->cluster_broker_count && peer_cnt < 64; ++i) {
        if (b->cluster_brokers[i].id != b->cfg.broker_id) peers[peer_cnt++] = b->cluster_brokers[i];
    }
    sk_mutex_unlock(&b->meta_lock);

    for (size_t i = 0; i < peer_cnt; ++i) {
        sk_socket_t s = sk_tcp_connect(peers[i].host, peers[i].port, 1000);
        if (s != SK_INVALID_SOCKET) {
            ProtocolBuffer req;
            if (encodeTopicNotification(&req, topic_name) == 0 && proto_send_frame(s, &req) == 0) {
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
    bk_zk_refresh_brokers(b);

    char **tnames = NULL;
    size_t tcnt = 0;
    if (zk_get_children(b->zk, "/topics", &tnames, &tcnt) != 0) return;

    sk_mutex_lock(&b->meta_lock);
    size_t bcnt = b->cluster_broker_count;
    BrokerInfo *live = bcnt ? (BrokerInfo *)malloc(bcnt * sizeof(BrokerInfo)) : NULL;
    if (live && bcnt) memcpy(live, b->cluster_brokers, bcnt * sizeof(BrokerInfo));
    sk_mutex_unlock(&b->meta_lock);

    for (size_t ti = 0; ti < tcnt; ++ti) {
        bk_zk_load_topic(b, tnames[ti]);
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

            int32_t leader = -1, *reps = NULL;
            size_t rep_cnt = 0;
            if (bk_parse_partition_state(sdata, &leader, &reps, &rep_cnt) == 0) {
                if (!is_broker_alive(live, bcnt, leader)) {
                    int32_t new_leader = -1;
                    for (size_t r = 0; r < rep_cnt; ++r) {
                        if (is_broker_alive(live, bcnt, reps[r])) { new_leader = reps[r]; break; }
                    }
                    if (new_leader == -1 && bcnt > 0) new_leader = live[p % bcnt].id;
                    if (new_leader != -1 && new_leader != leader) {
                        char nstate[256];
                        bk_format_partition_state(nstate, sizeof(nstate), new_leader, reps, rep_cnt);
                        zk_set_data(b->zk, spath, nstate);
                        changed = 1;
                    }
                }
                free(reps);
            }
            free(sdata);
        }
        if (changed) {
            bk_zk_load_topic(b, tnames[ti]);
            bk_zk_notify_others(b, tnames[ti]);
        }
    }
    free(live);
    zk_free_children(tnames, tcnt);
}

static void on_controller_changed(ZkEventType evt, const char *path, void *ctx) {
    (void)path;
    SimpleKafkaBroker *b = (SimpleKafkaBroker *)ctx;
    if (!b->running) return;
    if (evt == ZK_EVT_NODE_DELETED) bk_zk_elect_controller(b);
    else zk_watch_node(b->zk, "/controller", on_controller_changed, b);
}

void bk_zk_on_brokers_changed(const char *path, char **children, size_t count, void *ctx) {
    (void)path; (void)children; (void)count;
    SimpleKafkaBroker *b = (SimpleKafkaBroker *)ctx;
    if (!b->running) return;
    bk_zk_refresh_brokers(b);
    if (b->is_controller) rebalance_partitions(b);
    else bk_zk_elect_controller(b);
}

void bk_zk_elect_controller(SimpleKafkaBroker *b) {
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
