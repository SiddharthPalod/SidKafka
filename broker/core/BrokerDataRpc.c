#include "broker_internal.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void send_status_resp(sk_socket_t sock, SkMsgType type, int32_t err, const char *msg) {
    ProtocolBuffer resp;
    if (encodeStatusResponse(&resp, type, err, msg) == 0) {
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
    }
}

static void send_produce_resp(sk_socket_t sock, int64_t off, int32_t err, const char *msg) {
    ProtocolBuffer resp;
    if (encodeProduceResponse(&resp, off, err, msg) == 0) {
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
    }
}

static BrokerPeerConn *get_peer_slot(SimpleKafkaBroker *b, const char *host, uint16_t port) {
    BrokerPeerConn *slot = NULL;
    sk_mutex_lock(&b->peer_lock);
    for (int i = 0; i < BROKER_PEER_POOL_CAP; ++i) {
        if (b->peer_conns[i].in_use && b->peer_conns[i].port == port &&
            strcmp(b->peer_conns[i].host, host) == 0) {
            slot = &b->peer_conns[i];
            break;
        }
    }
    if (!slot) {
        for (int i = 0; i < BROKER_PEER_POOL_CAP; ++i) {
            if (!b->peer_conns[i].in_use) {
                slot = &b->peer_conns[i];
                slot->in_use = 1;
                snprintf(slot->host, sizeof(slot->host), "%s", host);
                slot->port = port;
                slot->sock = SK_INVALID_SOCKET;
                break;
            }
        }
    }
    sk_mutex_unlock(&b->peer_lock);
    return slot;
}

static int peer_pool_rpc(SimpleKafkaBroker *b, const char *host, uint16_t port,
                         const ProtocolBuffer *req, ProtocolBuffer *out_resp) {
    BrokerPeerConn *slot = get_peer_slot(b, host, port);
    if (!slot) {
        sk_socket_t s = sk_tcp_connect(host, port, 1500);
        if (s == SK_INVALID_SOCKET) return -1;
        sk_socket_set_nodelay(s, 1);
        int ok = (proto_send_frame(s, req) == 0 && proto_recv_frame(s, out_resp) == 0) ? 0 : -1;
        sk_socket_close(s);
        return ok;
    }

    sk_mutex_lock(&slot->io_lock);
    for (int attempt = 0; attempt < 2; ++attempt) {
        if (slot->sock == SK_INVALID_SOCKET) {
            slot->sock = sk_tcp_connect(slot->host, slot->port, 1500);
            if (slot->sock == SK_INVALID_SOCKET) {
                sk_mutex_unlock(&slot->io_lock);
                return -1;
            }
            sk_socket_set_nodelay(slot->sock, 1);
        }
        if (proto_send_frame(slot->sock, req) == 0 && proto_recv_frame(slot->sock, out_resp) == 0) {
            sk_mutex_unlock(&slot->io_lock);
            return 0;
        }
        sk_socket_close(slot->sock);
        slot->sock = SK_INVALID_SOCKET;
    }
    sk_mutex_unlock(&slot->io_lock);
    return -1;
}

static void forward_to_broker(SimpleKafkaBroker *b, const BrokerInfo *target, const ProtocolBuffer *req, sk_socket_t client_sock) {
    ProtocolBuffer resp;
    if (peer_pool_rpc(b, target->host, target->port, req, &resp) == 0) {
        proto_send_frame(client_sock, &resp);
        freeProtocolBuffer(&resp);
    } else {
        sendErrorResponse(client_sock, "Forwarded request failed");
    }
}

static void replicate_batch_to_followers(SimpleKafkaBroker *b, const char *topic, int32_t part_id,
                                         const int32_t *followers, size_t fcnt,
                                         const uint64_t *offs, const uint8_t *const *ptrs,
                                         const uint32_t *lens, uint32_t count) {
    if (fcnt == 0 || count == 0) return;

    ProtocolBuffer rreq;
    proto_buf_init(&rreq);
    int enc_ok = (proto_put_u8(&rreq, SK_MSG_REPLICATE_BATCH) &&
                  proto_put_string(&rreq, topic) &&
                  proto_put_u32(&rreq, (uint32_t)part_id) &&
                  proto_put_u32(&rreq, count));
    for (uint32_t r = 0; r < count && enc_ok; ++r) {
        enc_ok = proto_put_u64(&rreq, offs[r]) &&
                 proto_put_u32(&rreq, lens[r]) &&
                 (lens[r] == 0 || proto_put_bytes(&rreq, ptrs[r], lens[r]));
    }
    if (!enc_ok) {
        freeProtocolBuffer(&rreq);
        return;
    }

    for (size_t fi = 0; fi < fcnt; ++fi) {
        BrokerInfo peer = {0};
        int found = 0;
        sk_mutex_lock(&b->meta_lock);
        const BrokerInfo *bi = bk_find_broker_locked(b, followers[fi]);
        if (bi) { peer = *bi; found = 1; }
        sk_mutex_unlock(&b->meta_lock);
        if (!found) continue;

        ProtocolBuffer rresp;
        if (peer_pool_rpc(b, peer.host, peer.port, &rreq, &rresp) == 0) {
            freeProtocolBuffer(&rresp);
        }
    }
    freeProtocolBuffer(&rreq);
}

/* Resolves local partition if this broker is leader; forwards or replies with error otherwise. */
static int resolve_leader_partition(SimpleKafkaBroker *b, sk_socket_t sock, const char *topic_name,
                                    int32_t part_id, const ProtocolBuffer *raw,
                                    Partition **out_part, int32_t *followers, size_t *out_fcnt) {
    sk_mutex_lock(&b->meta_lock);
    BrokerTopic *t = bk_find_topic_locked(b, topic_name);
    if (!t || part_id < 0 || (size_t)part_id >= t->partition_count) {
        sk_mutex_unlock(&b->meta_lock);
        send_produce_resp(sock, -1, -1, "Unknown topic or partition");
        return -1;
    }
    BrokerPartitionEntry *pe = &t->partitions[part_id];
    if (pe->leader_id != b->cfg.broker_id) {
        const BrokerInfo *leader = bk_find_broker_locked(b, pe->leader_id);
        BrokerInfo leader_copy = {0};
        int has_leader = leader ? (leader_copy = *leader, 1) : 0;
        sk_mutex_unlock(&b->meta_lock);
        if (has_leader) forward_to_broker(b, &leader_copy, raw, sock);
        else send_produce_resp(sock, -1, -1, "Leader unavailable");
        return -1;
    }
    *out_part = pe->local_part;
    size_t fcnt = 0;
    for (size_t i = 0; i < pe->replica_count && fcnt < 64; ++i) {
        if (pe->replica_ids[i] != b->cfg.broker_id) followers[fcnt++] = pe->replica_ids[i];
    }
    *out_fcnt = fcnt;
    sk_mutex_unlock(&b->meta_lock);

    if (!*out_part) {
        send_produce_resp(sock, -1, -1, "Local partition missing");
        return -1;
    }
    return 0;
}

void bk_handle_produce(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req, const ProtocolBuffer *raw) {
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
    Partition *part = NULL;
    int32_t followers[64];
    size_t fcnt = 0;

    if (resolve_leader_partition(b, sock, topic_name, part_id, raw, &part, followers, &fcnt) != 0) {
        free(topic_name);
        return;
    }
    int64_t offset = partition_append(part, msg_ptr, msg_len);
    if (offset < 0) {
        free(topic_name);
        send_produce_resp(sock, -1, -1, "Append failed");
        return;
    }
    if (fcnt > 0) {
        uint64_t off_u = (uint64_t)offset;
        replicate_batch_to_followers(b, topic_name, part_id, followers, fcnt, &off_u, &msg_ptr, &msg_len, 1);
    }
    free(topic_name);
    send_produce_resp(sock, offset, 0, "");
}

uint32_t bk_handle_produce_batch(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req, const ProtocolBuffer *raw) {
    char *topic_name = proto_get_string(req);
    uint32_t part_u = 0, count = 0;
    if (!topic_name || !proto_get_u32(req, &part_u) || !proto_get_u32(req, &count) || count == 0) {
        free(topic_name);
        sendErrorResponse(sock, "Invalid batch produce request");
        return 0;
    }
    int32_t part_id = (int32_t)part_u;
    Partition *part = NULL;
    int32_t followers[64];
    size_t fcnt = 0;
    if (resolve_leader_partition(b, sock, topic_name, part_id, raw, &part, followers, &fcnt) != 0) {
        free(topic_name);
        return 0;
    }

    const uint8_t **ptrs = (const uint8_t **)malloc(count * sizeof(*ptrs));
    uint32_t *lens = (uint32_t *)malloc(count * sizeof(*lens));
    uint64_t *offs = (fcnt > 0) ? (uint64_t *)malloc(count * sizeof(*offs)) : NULL;
    if (!ptrs || !lens || (fcnt > 0 && !offs)) {
        free(ptrs); free(lens); free(offs); free(topic_name);
        send_produce_resp(sock, -1, -1, "Out of memory");
        return 0;
    }

    uint32_t parsed = 0;
    for (uint32_t i = 0; i < count; ++i) {
        uint32_t mlen = 0;
        if (!proto_get_u32(req, &mlen) || mlen > req->length - req->position) break;
        ptrs[parsed] = proto_buf_cdata(req) + req->position;
        lens[parsed] = mlen;
        req->position += mlen;
        parsed++;
    }

    int64_t first_offset = -1;
    uint32_t appended = parsed ? partition_append_batch(part, ptrs, lens, parsed, &first_offset) : 0;
    if (fcnt > 0 && appended > 0) {
        for (uint32_t i = 0; i < appended; ++i) offs[i] = (uint64_t)first_offset + i;
        replicate_batch_to_followers(b, topic_name, part_id, followers, fcnt, offs, ptrs, lens, appended);
    }

    free(ptrs); free(lens); free(offs); free(topic_name);
    send_produce_resp(sock, first_offset, appended == count ? 0 : -1,
                      appended == count ? "" : "Batch append partial/failed");
    return appended;
}

void bk_handle_fetch(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req) {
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
    BrokerTopic *t = bk_find_topic_locked(b, topic_name);
    Partition *part = (t && part_id >= 0 && (size_t)part_id < t->partition_count)
                          ? t->partitions[part_id].local_part
                          : NULL;
    sk_mutex_unlock(&b->meta_lock);
    free(topic_name);

    if (!part) {
        ProtocolBuffer resp;
        if (encodeFetchResponse(&resp, NULL, 0, -1, "Unknown topic or partition") == 0) {
            proto_send_frame(sock, &resp);
            freeProtocolBuffer(&resp);
        }
        return;
    }
    if (partition_sendfile_fetch(part, offset_u, max_bytes_u, sock) != 0) {
        ProtocolBuffer resp;
        if (encodeFetchResponse(&resp, NULL, 0, -1, "Read failed") == 0) {
            proto_send_frame(sock, &resp);
            freeProtocolBuffer(&resp);
        }
    }
}

void bk_handle_metadata(SimpleKafkaBroker *b, sk_socket_t sock) {
    if (b->cfg.mode == BROKER_MODE_ZOOKEEPER) {
        bk_zk_refresh_brokers(b);
        bk_zk_load_all_topics(b);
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
    ProtocolBuffer resp;
    int enc_ok = encodeMetadataResponse(&resp, bm, bcnt, tm, tcnt, 0, "");
    sk_mutex_unlock(&b->meta_lock);
    for (uint32_t i = 0; i < tcnt; ++i) free(tm[i].partitions);
    free(tm); free(bm);
    if (enc_ok == 0) {
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
    }
}

static void forward_to_controller(SimpleKafkaBroker *b, sk_socket_t sock, const ProtocolBuffer *raw) {
    int32_t cid = -1;
    if (b->cfg.mode == BROKER_MODE_KRAFT) {
        cid = kraft_leader_id(b->kraft);
    } else {
        char *cdata = NULL;
        if (zk_get_data(b->zk, "/controller", &cdata) == 0) { cid = atoi(cdata); free(cdata); }
    }
    BrokerInfo ctrl = {0};
    int has_ctrl = 0;
    sk_mutex_lock(&b->meta_lock);
    const BrokerInfo *bi = bk_find_broker_locked(b, cid);
    if (bi) { ctrl = *bi; has_ctrl = 1; }
    sk_mutex_unlock(&b->meta_lock);
    if (has_ctrl) forward_to_broker(b, &ctrl, raw, sock);
    else send_status_resp(sock, SK_MSG_CREATE_TOPIC_RESPONSE, -1, "Controller unavailable");
}

void bk_handle_create_topic(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req, const ProtocolBuffer *raw) {
    char *topic_name = proto_get_string(req);
    uint32_t num_parts_u = 0;
    uint16_t rf_u = 0;
    if (!topic_name || !proto_get_u32(req, &num_parts_u) || !proto_get_u16(req, &rf_u) ||
        num_parts_u == 0 || rf_u == 0) {
        free(topic_name);
        send_status_resp(sock, SK_MSG_CREATE_TOPIC_RESPONSE, -1, "Invalid topic parameters");
        return;
    }
    if (!b->is_controller) {
        free(topic_name);
        forward_to_controller(b, sock, raw);
        return;
    }
    if (b->cfg.mode == BROKER_MODE_ZOOKEEPER) bk_zk_refresh_brokers(b);
    sk_mutex_lock(&b->meta_lock);
    size_t bcnt = b->cluster_broker_count;
    BrokerInfo *live = bcnt ? (BrokerInfo *)malloc(bcnt * sizeof(BrokerInfo)) : NULL;
    if (live && bcnt) memcpy(live, b->cluster_brokers, bcnt * sizeof(BrokerInfo));
    sk_mutex_unlock(&b->meta_lock);

    if (bcnt == 0 || rf_u > bcnt) {
        free(live); free(topic_name);
        send_status_resp(sock, SK_MSG_CREATE_TOPIC_RESPONSE, -1, "Replication factor exceeds available brokers");
        return;
    }

    if (b->cfg.mode == BROKER_MODE_KRAFT) {
        char cmd[512];
        snprintf(cmd, sizeof(cmd), "TOPIC_CREATE|%s|%u", topic_name, num_parts_u);
        if (kraft_propose(b->kraft, cmd, 3000) != 0) {
            free(live); free(topic_name);
            send_status_resp(sock, SK_MSG_CREATE_TOPIC_RESPONSE, -1, "KRaft commit failed");
            return;
        }
        for (uint32_t p = 0; p < num_parts_u; ++p) {
            int32_t reps[64];
            size_t rcnt = rf_u < 64 ? rf_u : 64;
            for (size_t r = 0; r < rcnt; ++r) reps[r] = live[(p + r) % bcnt].id;
            char sdata[256];
            bk_format_partition_state(sdata, sizeof(sdata), reps[0], reps, rcnt);
            snprintf(cmd, sizeof(cmd), "PART_STATE|%s|%u|%s", topic_name, p, sdata);
            kraft_propose(b->kraft, cmd, 3000);
        }
    } else {
        char tpath[256], tdata[128], ppath[320];
        snprintf(tpath, sizeof(tpath), "/topics/%s", topic_name);
        snprintf(tdata, sizeof(tdata), "partitions=%u;replication=%u", num_parts_u, rf_u);
        zk_create_path(b->zk, tpath);
        zk_create_persistent(b->zk, tpath, tdata);
        snprintf(ppath, sizeof(ppath), "/topics/%s/partitions", topic_name);
        zk_create_path(b->zk, ppath);
        for (uint32_t p = 0; p < num_parts_u; ++p) {
            int32_t reps[64];
            size_t rcnt = rf_u < 64 ? rf_u : 64;
            for (size_t r = 0; r < rcnt; ++r) reps[r] = live[(p + r) % bcnt].id;
            char spath[320], sdata[256];
            snprintf(spath, sizeof(spath), "/topics/%s/partitions/%u", topic_name, p);
            zk_create_path(b->zk, spath);
            snprintf(spath, sizeof(spath), "/topics/%s/partitions/%u/state", topic_name, p);
            bk_format_partition_state(sdata, sizeof(sdata), reps[0], reps, rcnt);
            zk_create_persistent(b->zk, spath, sdata);
        }
        bk_zk_load_topic(b, topic_name);
        bk_zk_notify_others(b, topic_name);
    }
    free(live); free(topic_name);
    send_status_resp(sock, SK_MSG_CREATE_TOPIC_RESPONSE, 0, "");
}

void bk_handle_replicate(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req) {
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
    BrokerTopic *t = bk_find_topic_locked(b, topic_name);
    Partition *part = (t && part_id >= 0 && (size_t)part_id < t->partition_count) ? t->partitions[part_id].local_part : NULL;
    sk_mutex_unlock(&b->meta_lock);
    if (!part && b->cfg.mode == BROKER_MODE_ZOOKEEPER) {
        bk_zk_load_topic(b, topic_name);
        sk_mutex_lock(&b->meta_lock);
        t = bk_find_topic_locked(b, topic_name);
        part = (t && part_id >= 0 && (size_t)part_id < t->partition_count) ? t->partitions[part_id].local_part : NULL;
        sk_mutex_unlock(&b->meta_lock);
    }
    free(topic_name);
    int64_t rc = part ? partition_append_at(part, offset_u, msg_ptr, msg_len) : -1;
    send_status_resp(sock, SK_MSG_REPLICATE_RESPONSE, rc >= 0 ? 0 : -1, rc >= 0 ? "" : "Replication append failed");
}

void bk_handle_replicate_batch(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req) {
    char *topic_name = proto_get_string(req);
    uint32_t part_u = 0, count = 0;
    if (!topic_name || !proto_get_u32(req, &part_u) || !proto_get_u32(req, &count) || count == 0) {
        free(topic_name);
        sendErrorResponse(sock, "Invalid batch replicate request");
        return;
    }
    int32_t part_id = (int32_t)part_u;
    sk_mutex_lock(&b->meta_lock);
    BrokerTopic *t = bk_find_topic_locked(b, topic_name);
    Partition *part = (t && part_id >= 0 && (size_t)part_id < t->partition_count) ? t->partitions[part_id].local_part : NULL;
    sk_mutex_unlock(&b->meta_lock);
    if (!part && b->cfg.mode == BROKER_MODE_ZOOKEEPER) {
        bk_zk_load_topic(b, topic_name);
        sk_mutex_lock(&b->meta_lock);
        t = bk_find_topic_locked(b, topic_name);
        part = (t && part_id >= 0 && (size_t)part_id < t->partition_count) ? t->partitions[part_id].local_part : NULL;
        sk_mutex_unlock(&b->meta_lock);
    }
    free(topic_name);

    if (!part) {
        send_status_resp(sock, SK_MSG_REPLICATE_RESPONSE, -1, "Partition missing");
        return;
    }

    uint64_t *offs = (uint64_t *)malloc(count * sizeof(*offs));
    const uint8_t **ptrs = (const uint8_t **)malloc(count * sizeof(*ptrs));
    uint32_t *lens = (uint32_t *)malloc(count * sizeof(*lens));
    if (!offs || !ptrs || !lens) {
        free(offs); free(ptrs); free(lens);
        send_status_resp(sock, SK_MSG_REPLICATE_RESPONSE, -1, "Out of memory");
        return;
    }

    uint32_t parsed = 0;
    for (uint32_t i = 0; i < count; ++i) {
        uint64_t off_u = 0;
        uint32_t mlen = 0;
        if (!proto_get_u64(req, &off_u) || !proto_get_u32(req, &mlen) || mlen > req->length - req->position) break;
        offs[parsed] = off_u;
        ptrs[parsed] = proto_buf_cdata(req) + req->position;
        lens[parsed] = mlen;
        req->position += mlen;
        parsed++;
    }
    uint32_t done = parsed ? partition_append_batch_at(part, offs, ptrs, lens, parsed) : 0;
    free(offs); free(ptrs); free(lens);
    send_status_resp(sock, SK_MSG_REPLICATE_RESPONSE, done == count ? 0 : -1,
                     done == count ? "" : "Batch replication append failed");
}

void bk_handle_topic_notification(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req) {
    char *topic_name = proto_get_string(req);
    if (topic_name) {
        bk_zk_load_topic(b, topic_name);
        free(topic_name);
    }
    send_status_resp(sock, SK_MSG_TOPIC_NOTIFICATION_RESPONSE, 0, "");
}
