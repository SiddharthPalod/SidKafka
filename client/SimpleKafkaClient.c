#include "client.h"

#include <stdlib.h>
#include <string.h>

#define CLIENT_MAX_CONNS 16

typedef struct {
    char host[128];
    uint16_t port;
    sk_socket_t sock;
    int in_use;
} ConnCacheEntry;

struct SimpleKafkaClient {
    char bootstrap_host[128];
    uint16_t bootstrap_port;
    sk_mutex_t lock;
    sk_mutex_t conn_lock;
    ConnCacheEntry conns[CLIENT_MAX_CONNS];
    MetadataResult metadata;
    int has_metadata;
};

SimpleKafkaClient *kafka_client_create(const char *bootstrap_host, uint16_t bootstrap_port) {
    SimpleKafkaClient *c = (SimpleKafkaClient *)calloc(1, sizeof(*c));
    if (!c) return NULL;
    strncpy(c->bootstrap_host, (bootstrap_host && bootstrap_host[0]) ? bootstrap_host : "127.0.0.1",
            sizeof(c->bootstrap_host) - 1);
    c->bootstrap_port = bootstrap_port;
    for (int i = 0; i < CLIENT_MAX_CONNS; ++i) c->conns[i].sock = SK_INVALID_SOCKET;
    sk_mutex_init(&c->lock);
    sk_mutex_init(&c->conn_lock);
    return c;
}

void kafka_client_destroy(SimpleKafkaClient *c) {
    if (!c) return;
    for (int i = 0; i < CLIENT_MAX_CONNS; ++i) {
        if (c->conns[i].in_use && c->conns[i].sock != SK_INVALID_SOCKET) {
            sk_socket_close(c->conns[i].sock);
        }
    }
    freeMetadataResult(&c->metadata);
    sk_mutex_destroy(&c->lock);
    sk_mutex_destroy(&c->conn_lock);
    free(c);
}

static int rpc_roundtrip(SimpleKafkaClient *c, const char *host, uint16_t port,
                         const ProtocolBuffer *req, ProtocolBuffer *resp) {
    sk_mutex_lock(&c->conn_lock);
    ConnCacheEntry *slot = NULL;
    for (int i = 0; i < CLIENT_MAX_CONNS; ++i) {
        if (c->conns[i].in_use && c->conns[i].port == port && strcmp(c->conns[i].host, host) == 0) {
            slot = &c->conns[i];
            break;
        }
    }
    if (!slot) {
        for (int i = 0; i < CLIENT_MAX_CONNS; ++i) {
            if (!c->conns[i].in_use) {
                slot = &c->conns[i];
                slot->in_use = 1;
                strncpy(slot->host, host, sizeof(slot->host) - 1);
                slot->host[sizeof(slot->host) - 1] = '\0';
                slot->port = port;
                slot->sock = SK_INVALID_SOCKET;
                break;
            }
        }
    }

    int rc = -1;
    for (int attempt = 0; attempt < 2; ++attempt) {
        sk_socket_t s = (slot && slot->sock != SK_INVALID_SOCKET)
                            ? slot->sock
                            : sk_tcp_connect(host, port, 3000);
        if (s == SK_INVALID_SOCKET) break;

        if (proto_send_frame(s, req) == 0 && proto_recv_frame(s, resp) == 0) {
            if (slot) slot->sock = s;
            else sk_socket_close(s);
            rc = 0;
            break;
        }
        sk_socket_close(s);
        if (slot) slot->sock = SK_INVALID_SOCKET;
    }
    sk_mutex_unlock(&c->conn_lock);
    return rc;
}

int kafka_client_refresh_metadata(SimpleKafkaClient *c) {
    if (!c) return -1;
    ProtocolBuffer req, resp;
    if (encodeMetadataRequest(&req) != 0) return -1;
    int got = (rpc_roundtrip(c, c->bootstrap_host, c->bootstrap_port, &req, &resp) == 0);

    if (!got) {
        /* Fallback to any cached broker if bootstrap broker went down */
        sk_mutex_lock(&c->lock);
        for (uint32_t i = 0; i < c->metadata.broker_count && !got; ++i) {
            got = (rpc_roundtrip(c, c->metadata.brokers[i].host, c->metadata.brokers[i].port, &req, &resp) == 0);
        }
        sk_mutex_unlock(&c->lock);
    }
    freeProtocolBuffer(&req);
    if (!got) return -1;

    MetadataResult mr = decodeMetadataResponse(&resp);
    freeProtocolBuffer(&resp);
    if (mr.error_code != 0) {
        freeMetadataResult(&mr);
        return -1;
    }

    sk_mutex_lock(&c->lock);
    freeMetadataResult(&c->metadata);
    c->metadata = mr;
    c->has_metadata = 1;
    sk_mutex_unlock(&c->lock);
    return 0;
}

int kafka_client_initialize(SimpleKafkaClient *c) {
    return kafka_client_refresh_metadata(c);
}

static int find_leader_endpoint(SimpleKafkaClient *c, const char *topic, int32_t partition,
                                char *host_out, size_t host_cap, uint16_t *port_out) {
    sk_mutex_lock(&c->lock);
    int found = 0;
    int32_t leader_id = -1;
    for (uint32_t i = 0; i < c->metadata.topic_count; ++i) {
        if (strcmp(c->metadata.topics[i].name, topic) == 0) {
            for (uint32_t j = 0; j < c->metadata.topics[i].partition_count; ++j) {
                if (c->metadata.topics[i].partitions[j].id == partition) {
                    leader_id = c->metadata.topics[i].partitions[j].leader_id;
                    break;
                }
            }
            break;
        }
    }
    if (leader_id >= 0) {
        for (uint32_t i = 0; i < c->metadata.broker_count; ++i) {
            if (c->metadata.brokers[i].id == leader_id) {
                strncpy(host_out, c->metadata.brokers[i].host, host_cap - 1);
                host_out[host_cap - 1] = '\0';
                *port_out = c->metadata.brokers[i].port;
                found = 1;
                break;
            }
        }
    }
    sk_mutex_unlock(&c->lock);
    return found ? 0 : -1;
}

int kafka_client_create_topic(SimpleKafkaClient *c, const char *topic, int32_t partitions, int16_t replication_factor) {
    if (!c || !topic || partitions <= 0 || replication_factor <= 0) return -1;
    ProtocolBuffer req, resp;
    if (encodeCreateTopicRequest(&req, topic, partitions, replication_factor) != 0) return -1;
    int got = (rpc_roundtrip(c, c->bootstrap_host, c->bootstrap_port, &req, &resp) == 0);
    if (!got) {
        sk_mutex_lock(&c->lock);
        for (uint32_t i = 0; i < c->metadata.broker_count && !got; ++i) {
            got = (rpc_roundtrip(c, c->metadata.brokers[i].host, c->metadata.brokers[i].port, &req, &resp) == 0);
        }
        sk_mutex_unlock(&c->lock);
    }
    freeProtocolBuffer(&req);
    if (!got) return -1;

    StatusResult sr = decodeStatusResponse(&resp, SK_MSG_CREATE_TOPIC_RESPONSE);
    freeProtocolBuffer(&resp);
    int rc = (sr.error_code == 0) ? 0 : -1;
    freeStatusResult(&sr);
    if (rc == 0) kafka_client_refresh_metadata(c);
    return rc;
}

int kafka_client_partition_count(SimpleKafkaClient *c, const char *topic) {
    if (!c || !topic) return -1;
    if (!c->has_metadata) kafka_client_refresh_metadata(c);

    sk_mutex_lock(&c->lock);
    int count = -1;
    for (uint32_t i = 0; i < c->metadata.topic_count; ++i) {
        if (strcmp(c->metadata.topics[i].name, topic) == 0) {
            count = (int)c->metadata.topics[i].partition_count;
            break;
        }
    }
    sk_mutex_unlock(&c->lock);
    return count;
}

void kafka_client_print_metadata(SimpleKafkaClient *c) {
    if (!c) return;
    if (kafka_client_refresh_metadata(c) != 0) {
        printf("Failed to fetch cluster metadata.\n");
        return;
    }
    sk_mutex_lock(&c->lock);
    printf("Cluster Brokers (%u):\n", c->metadata.broker_count);
    for (uint32_t i = 0; i < c->metadata.broker_count; ++i) {
        printf("  Broker %d -> %s:%u\n",
               c->metadata.brokers[i].id,
               c->metadata.brokers[i].host ? c->metadata.brokers[i].host : "?",
               (unsigned)c->metadata.brokers[i].port);
    }
    printf("Topics (%u):\n", c->metadata.topic_count);
    for (uint32_t i = 0; i < c->metadata.topic_count; ++i) {
        const TopicMetadata *t = &c->metadata.topics[i];
        printf("  Topic '%s' (%u partitions):\n", t->name ? t->name : "?", t->partition_count);
        for (uint32_t j = 0; j < t->partition_count; ++j) {
            const PartitionMetadata *p = &t->partitions[j];
            printf("    Partition %d | leader=%d | messages=%lld | replicas=[",
                   p->id, p->leader_id, (long long)p->high_watermark);
            for (uint32_t k = 0; k < p->replica_count; ++k) {
                printf("%s%d", k == 0 ? "" : ",", p->replica_ids[k]);
            }
            printf("]\n");
        }
    }
    sk_mutex_unlock(&c->lock);
}

int64_t kafka_client_send(SimpleKafkaClient *c, const char *topic, int32_t partition,
                          const uint8_t *message, uint32_t length) {
    if (!c || !topic) return -1;
    for (int attempt = 0; attempt < 2; ++attempt) {
        char host[128];
        uint16_t port = 0;
        if (find_leader_endpoint(c, topic, partition, host, sizeof(host), &port) != 0) {
            if (kafka_client_refresh_metadata(c) != 0) return -1;
            if (find_leader_endpoint(c, topic, partition, host, sizeof(host), &port) != 0) return -1;
        }

        ProtocolBuffer req, resp;
        if (encodeProduceRequest(&req, topic, partition, message, length) != 0) return -1;
        int ok = (rpc_roundtrip(c, host, port, &req, &resp) == 0);
        freeProtocolBuffer(&req);
        if (!ok) {
            kafka_client_refresh_metadata(c);
            continue;
        }

        ProduceResult pr = decodeProduceResponse(&resp);
        freeProtocolBuffer(&resp);
        int64_t off = (pr.error_code == 0) ? pr.offset : -1;
        freeProduceResult(&pr);
        if (off >= 0) return off;
        kafka_client_refresh_metadata(c);
    }
    return -1;
}

int64_t kafka_client_send_batch(SimpleKafkaClient *c, const char *topic, int32_t partition,
                                const uint8_t *const *messages, const uint32_t *lengths, uint32_t count) {
    if (!c || !topic || !messages || !lengths || count == 0) return -1;
    for (int attempt = 0; attempt < 2; ++attempt) {
        char host[128];
        uint16_t port = 0;
        if (find_leader_endpoint(c, topic, partition, host, sizeof(host), &port) != 0) {
            if (kafka_client_refresh_metadata(c) != 0) return -1;
            if (find_leader_endpoint(c, topic, partition, host, sizeof(host), &port) != 0) return -1;
        }

        ProtocolBuffer req, resp;
        if (encodeProduceBatchRequest(&req, topic, partition, messages, lengths, count) != 0) return -1;
        int ok = (rpc_roundtrip(c, host, port, &req, &resp) == 0);
        freeProtocolBuffer(&req);
        if (!ok) {
            kafka_client_refresh_metadata(c);
            continue;
        }

        ProduceResult pr = decodeProduceResponse(&resp);
        freeProtocolBuffer(&resp);
        int64_t off = (pr.error_code == 0) ? pr.offset : -1;
        freeProduceResult(&pr);
        if (off >= 0) return off;
        kafka_client_refresh_metadata(c);
    }
    return -1;
}

FetchResult kafka_client_fetch(SimpleKafkaClient *c, const char *topic, int32_t partition,
                               int64_t offset, int32_t max_bytes) {
    FetchResult empty;
    memset(&empty, 0, sizeof(empty));
    empty.error_code = -1;
    if (!c || !topic) return empty;

    for (int attempt = 0; attempt < 2; ++attempt) {
        char host[128];
        uint16_t port = 0;
        if (find_leader_endpoint(c, topic, partition, host, sizeof(host), &port) != 0) {
            if (kafka_client_refresh_metadata(c) != 0) return empty;
            if (find_leader_endpoint(c, topic, partition, host, sizeof(host), &port) != 0) return empty;
        }

        ProtocolBuffer req, resp;
        if (encodeFetchRequest(&req, topic, partition, offset, max_bytes) != 0) return empty;
        int ok = (rpc_roundtrip(c, host, port, &req, &resp) == 0);
        freeProtocolBuffer(&req);
        if (!ok) {
            kafka_client_refresh_metadata(c);
            continue;
        }

        FetchResult fr = decodeFetchResponse(&resp);
        freeProtocolBuffer(&resp);
        if (fr.error_code == 0) return fr;
        freeFetchResult(&fr);
        kafka_client_refresh_metadata(c);
    }
    return empty;
}

JoinGroupResult kafka_client_join_group(SimpleKafkaClient *c, const char *group_id,
                                        const char *member_id, const char *topic) {
    JoinGroupResult empty = {NULL, 0, -1, NULL};
    if (!c || !group_id || !member_id || !topic) return empty;
    ProtocolBuffer req, resp;
    if (encodeJoinGroupRequest(&req, group_id, member_id, topic) != 0) return empty;
    int got = (rpc_roundtrip(c, c->bootstrap_host, c->bootstrap_port, &req, &resp) == 0);
    freeProtocolBuffer(&req);
    if (!got) return empty;
    JoinGroupResult jr = decodeJoinGroupResponse(&resp);
    freeProtocolBuffer(&resp);
    return jr;
}

int kafka_client_leave_group(SimpleKafkaClient *c, const char *group_id, const char *member_id) {
    if (!c || !group_id || !member_id) return -1;
    ProtocolBuffer req, resp;
    if (encodeLeaveGroupRequest(&req, group_id, member_id) != 0) return -1;
    int got = (rpc_roundtrip(c, c->bootstrap_host, c->bootstrap_port, &req, &resp) == 0);
    freeProtocolBuffer(&req);
    if (!got) return -1;
    StatusResult sr = decodeStatusResponse(&resp, SK_MSG_LEAVE_GROUP_RESP);
    freeProtocolBuffer(&resp);
    int rc = (sr.error_code == 0) ? 0 : -1;
    freeStatusResult(&sr);
    return rc;
}

int kafka_client_commit_offset(SimpleKafkaClient *c, const char *group_id, const char *topic,
                               int32_t partition, int64_t offset) {
    if (!c || !group_id || !topic) return -1;
    ProtocolBuffer req, resp;
    if (encodeCommitOffsetRequest(&req, group_id, topic, partition, offset) != 0) return -1;
    int got = (rpc_roundtrip(c, c->bootstrap_host, c->bootstrap_port, &req, &resp) == 0);
    freeProtocolBuffer(&req);
    if (!got) return -1;
    StatusResult sr = decodeStatusResponse(&resp, SK_MSG_COMMIT_OFFSET_RESP);
    freeProtocolBuffer(&resp);
    int rc = (sr.error_code == 0) ? 0 : -1;
    freeStatusResult(&sr);
    return rc;
}

int64_t kafka_client_fetch_offset(SimpleKafkaClient *c, const char *group_id, const char *topic,
                                  int32_t partition) {
    if (!c || !group_id || !topic) return -1;
    ProtocolBuffer req, resp;
    if (encodeFetchOffsetRequest(&req, group_id, topic, partition) != 0) return -1;
    int got = (rpc_roundtrip(c, c->bootstrap_host, c->bootstrap_port, &req, &resp) == 0);
    freeProtocolBuffer(&req);
    if (!got) return -1;
    FetchOffsetResult fr = decodeFetchOffsetResponse(&resp);
    freeProtocolBuffer(&resp);
    int64_t off = (fr.error_code == 0) ? fr.offset : -1;
    freeFetchOffsetResult(&fr);
    return off;
}
