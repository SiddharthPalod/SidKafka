#include "protocol.h"

#include <stdlib.h>
#include <string.h>

void proto_buf_init(ProtocolBuffer *b) {
    memset(b, 0, sizeof(*b));
    b->capacity = SK_PROTO_INLINE_CAP;
}

void proto_buf_init_view(ProtocolBuffer *b, const uint8_t *data, size_t len) {
    memset(b, 0, sizeof(*b));
    b->data = (uint8_t *)data;
    b->length = len;
    b->capacity = len;
    b->is_view = 1;
}

void freeProtocolBuffer(ProtocolBuffer *b) {
    if (!b) return;
    if (b->heap_owned && b->data) {
        free(b->data);
    }
    memset(b, 0, sizeof(*b));
}

static int reserve(ProtocolBuffer *b, size_t extra) {
    if (b->is_view) return 0;
    if (!b->heap_owned && b->capacity == 0) {
        b->capacity = SK_PROTO_INLINE_CAP;
    }
    if (extra > SIZE_MAX - b->length) return 0;
    size_t need = b->length + extra;
    if (need <= b->capacity) return 1;

    size_t cap = b->capacity ? b->capacity : SK_PROTO_INLINE_CAP;
    while (cap < need) {
        if (cap > SIZE_MAX / 2) {
            cap = need;
            break;
        }
        cap *= 2;
    }

    uint8_t *p = NULL;
    if (b->heap_owned) {
        p = (uint8_t *)realloc(b->data, cap);
        if (!p) return 0;
    } else {
        p = (uint8_t *)malloc(cap);
        if (!p) return 0;
        if (b->length > 0) memcpy(p, b->inline_buf, b->length);
        b->heap_owned = 1;
    }
    b->data = p;
    b->capacity = cap;
    return 1;
}

int proto_put_bytes(ProtocolBuffer *b, const void *p, size_t n) {
    if (!reserve(b, n)) return 0;
    if (n > 0 && p) memcpy(proto_buf_data(b) + b->length, p, n);
    b->length += n;
    return 1;
}

int proto_put_u8(ProtocolBuffer *b, uint8_t v) { return proto_put_bytes(b, &v, 1); }

int proto_put_u16(ProtocolBuffer *b, uint16_t v) {
    uint8_t p[2] = {(uint8_t)(v >> 8), (uint8_t)v};
    return proto_put_bytes(b, p, 2);
}

int proto_put_u32(ProtocolBuffer *b, uint32_t v) {
    uint8_t p[4] = {(uint8_t)(v >> 24), (uint8_t)(v >> 16), (uint8_t)(v >> 8), (uint8_t)v};
    return proto_put_bytes(b, p, 4);
}

int proto_put_u64(ProtocolBuffer *b, uint64_t v) {
    uint8_t p[8];
    for (int i = 7; i >= 0; --i) {
        p[i] = (uint8_t)v;
        v >>= 8;
    }
    return proto_put_bytes(b, p, 8);
}

int proto_put_string(ProtocolBuffer *b, const char *s) {
    size_t n = s ? strlen(s) : 0;
    return n <= UINT16_MAX && proto_put_u16(b, (uint16_t)n) && proto_put_bytes(b, s, n);
}

static ProtocolBuffer finish_buffer(ProtocolBuffer b, int ok) {
    if (!ok) {
        freeProtocolBuffer(&b);
    }
    return b;
}

int proto_get_bytes(ProtocolBuffer *b, void *out, size_t n) {
    if (!b || b->position > b->length || n > b->length - b->position) return 0;
    if (n > 0 && out) memcpy(out, proto_buf_cdata(b) + b->position, n);
    b->position += n;
    return 1;
}

int proto_get_u8(ProtocolBuffer *b, uint8_t *v) { return proto_get_bytes(b, v, 1); }

int proto_get_u16(ProtocolBuffer *b, uint16_t *v) {
    uint8_t p[2];
    if (!proto_get_bytes(b, p, 2)) return 0;
    *v = (uint16_t)(((uint16_t)p[0] << 8) | p[1]);
    return 1;
}

int proto_get_u32(ProtocolBuffer *b, uint32_t *v) {
    uint8_t p[4];
    if (!proto_get_bytes(b, p, 4)) return 0;
    *v = ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) | ((uint32_t)p[2] << 8) | p[3];
    return 1;
}

int proto_get_u64(ProtocolBuffer *b, uint64_t *v) {
    uint8_t p[8];
    if (!proto_get_bytes(b, p, 8)) return 0;
    uint64_t acc = 0;
    for (int i = 0; i < 8; ++i) acc = (acc << 8) | p[i];
    *v = acc;
    return 1;
}

char *proto_get_string(ProtocolBuffer *b) {
    uint16_t n;
    if (!proto_get_u16(b, &n) || (size_t)n > b->length - b->position) return NULL;
    char *s = (char *)malloc((size_t)n + 1);
    if (!s) return NULL;
    if (!proto_get_bytes(b, s, n)) {
        free(s);
        return NULL;
    }
    s[n] = '\0';
    return s;
}

/* Request encoders */
ProtocolBuffer encodeProduceRequest(const char *topic, int32_t partition, const uint8_t *message, uint32_t message_length) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = topic && (message || !message_length) &&
             proto_put_u8(&b, SK_MSG_PRODUCE) &&
             proto_put_string(&b, topic) &&
             proto_put_u32(&b, (uint32_t)partition) &&
             proto_put_u32(&b, message_length) &&
             proto_put_bytes(&b, message, message_length);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeProduceBatchRequest(const char *topic, int32_t partition,
                                         const uint8_t *const *messages, const uint32_t *lengths, uint32_t count) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = topic && messages && lengths &&
             proto_put_u8(&b, SK_MSG_PRODUCE_BATCH) &&
             proto_put_string(&b, topic) &&
             proto_put_u32(&b, (uint32_t)partition) &&
             proto_put_u32(&b, count);
    for (uint32_t i = 0; ok && i < count; ++i) {
        ok = (messages[i] || !lengths[i]) &&
             proto_put_u32(&b, lengths[i]) &&
             proto_put_bytes(&b, messages[i], lengths[i]);
    }
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeFetchRequest(const char *topic, int32_t partition, int64_t offset, int32_t max_bytes) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = topic &&
             proto_put_u8(&b, SK_MSG_FETCH) &&
             proto_put_string(&b, topic) &&
             proto_put_u32(&b, (uint32_t)partition) &&
             proto_put_u64(&b, (uint64_t)offset) &&
             proto_put_u32(&b, (uint32_t)max_bytes);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeMetadataRequest(void) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = proto_put_u8(&b, SK_MSG_METADATA);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeCreateTopicRequest(const char *topic, int32_t partitions, int16_t replication_factor) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = topic &&
             proto_put_u8(&b, SK_MSG_CREATE_TOPIC) &&
             proto_put_string(&b, topic) &&
             proto_put_u32(&b, (uint32_t)partitions) &&
             proto_put_u16(&b, (uint16_t)replication_factor);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeReplicateRequest(const char *topic, int32_t partition, int64_t offset, const uint8_t *message, uint32_t message_length) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = topic && (message || !message_length) &&
             proto_put_u8(&b, SK_MSG_REPLICATE) &&
             proto_put_string(&b, topic) &&
             proto_put_u32(&b, (uint32_t)partition) &&
             proto_put_u64(&b, (uint64_t)offset) &&
             proto_put_u32(&b, message_length) &&
             proto_put_bytes(&b, message, message_length);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeTopicNotification(const char *topic) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = topic && proto_put_u8(&b, SK_MSG_TOPIC_NOTIFICATION) && proto_put_string(&b, topic);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeJoinGroupRequest(const char *group_id, const char *member_id, const char *topic) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = group_id && member_id && topic &&
             proto_put_u8(&b, SK_MSG_JOIN_GROUP) &&
             proto_put_string(&b, group_id) &&
             proto_put_string(&b, member_id) &&
             proto_put_string(&b, topic);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeLeaveGroupRequest(const char *group_id, const char *member_id) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = group_id && member_id &&
             proto_put_u8(&b, SK_MSG_LEAVE_GROUP) &&
             proto_put_string(&b, group_id) &&
             proto_put_string(&b, member_id);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeCommitOffsetRequest(const char *group_id, const char *topic, int32_t partition, int64_t offset) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = group_id && topic &&
             proto_put_u8(&b, SK_MSG_COMMIT_OFFSET) &&
             proto_put_string(&b, group_id) &&
             proto_put_string(&b, topic) &&
             proto_put_u32(&b, (uint32_t)partition) &&
             proto_put_u64(&b, (uint64_t)offset);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeFetchOffsetRequest(const char *group_id, const char *topic, int32_t partition) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = group_id && topic &&
             proto_put_u8(&b, SK_MSG_FETCH_OFFSET) &&
             proto_put_string(&b, group_id) &&
             proto_put_string(&b, topic) &&
             proto_put_u32(&b, (uint32_t)partition);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeApiVersionsRequest(void) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = proto_put_u8(&b, SK_MSG_API_VERSIONS);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeAuthRequest(const char *token) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = proto_put_u8(&b, SK_MSG_AUTH) &&
             proto_put_string(&b, token ? token : "");
    return finish_buffer(b, ok);
}

/* Response encoders */
ProtocolBuffer encodeProduceResponse(int64_t offset, int32_t error_code, const char *error_message) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = proto_put_u8(&b, SK_MSG_PRODUCE_RESPONSE) &&
             proto_put_u64(&b, (uint64_t)offset) &&
             proto_put_u32(&b, (uint32_t)error_code) &&
             proto_put_string(&b, error_message ? error_message : "");
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeFetchResponse(const FetchMessage *messages, uint32_t count, int32_t error_code, const char *error_message) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = proto_put_u8(&b, SK_MSG_FETCH_RESPONSE) &&
             proto_put_u32(&b, (uint32_t)error_code) &&
             proto_put_string(&b, error_message ? error_message : "") &&
             proto_put_u32(&b, count);
    for (uint32_t i = 0; ok && i < count; ++i) {
        ok = proto_put_u64(&b, (uint64_t)messages[i].offset) &&
             proto_put_u32(&b, messages[i].length) &&
             proto_put_bytes(&b, messages[i].data, messages[i].length);
    }
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeMetadataResponse(const BrokerMetadata *brokers, uint32_t broker_count,
                                      const TopicMetadata *topics, uint32_t topic_count,
                                      int32_t error_code, const char *error_message) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = proto_put_u8(&b, SK_MSG_METADATA_RESPONSE) &&
             proto_put_u32(&b, (uint32_t)error_code) &&
             proto_put_string(&b, error_message ? error_message : "") &&
             proto_put_u32(&b, broker_count);
    for (uint32_t i = 0; ok && i < broker_count; ++i) {
        ok = proto_put_u32(&b, (uint32_t)brokers[i].id) &&
             proto_put_string(&b, brokers[i].host ? brokers[i].host : "") &&
             proto_put_u16(&b, brokers[i].port);
    }
    ok = ok && proto_put_u32(&b, topic_count);
    for (uint32_t i = 0; ok && i < topic_count; ++i) {
        ok = proto_put_string(&b, topics[i].name ? topics[i].name : "") &&
             proto_put_u32(&b, topics[i].partition_count);
        for (uint32_t j = 0; ok && j < topics[i].partition_count; ++j) {
            const PartitionMetadata *p = &topics[i].partitions[j];
            ok = proto_put_u32(&b, (uint32_t)p->id) &&
                 proto_put_u32(&b, (uint32_t)p->leader_id) &&
                 proto_put_u64(&b, (uint64_t)p->high_watermark) &&
                 proto_put_u32(&b, p->replica_count);
            for (uint32_t k = 0; ok && k < p->replica_count; ++k) {
                ok = proto_put_u32(&b, (uint32_t)p->replica_ids[k]);
            }
        }
    }
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeStatusResponse(SkMsgType type, int32_t error_code, const char *error_message) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = proto_put_u8(&b, (uint8_t)type) &&
             proto_put_u32(&b, (uint32_t)error_code) &&
             proto_put_string(&b, error_message ? error_message : "");
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeApiVersionsResponse(uint16_t min_version, uint16_t max_version, uint8_t auth_required) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = proto_put_u8(&b, SK_MSG_API_VERSIONS_RESP) &&
             proto_put_u16(&b, min_version) &&
             proto_put_u16(&b, max_version) &&
             proto_put_u8(&b, auth_required);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeJoinGroupResponse(const int32_t *partitions, uint32_t count, int32_t error_code, const char *error_message) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = proto_put_u8(&b, SK_MSG_JOIN_GROUP_RESP) &&
             proto_put_u32(&b, (uint32_t)error_code) &&
             proto_put_string(&b, error_message ? error_message : "") &&
             proto_put_u32(&b, count);
    for (uint32_t i = 0; ok && i < count; ++i) {
        ok = proto_put_u32(&b, (uint32_t)partitions[i]);
    }
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeFetchOffsetResponse(int64_t offset, int32_t error_code, const char *error_message) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = proto_put_u8(&b, SK_MSG_FETCH_OFFSET_RESP) &&
             proto_put_u64(&b, (uint64_t)offset) &&
             proto_put_u32(&b, (uint32_t)error_code) &&
             proto_put_string(&b, error_message ? error_message : "");
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeErrorResponse(int32_t error_code, const char *error_message) {
    return encodeStatusResponse(SK_MSG_ERROR_RESPONSE, error_code, error_message);
}

/* Response decoders */
ProduceResult decodeProduceResponse(ProtocolBuffer *b) {
    ProduceResult r = {0, -1, NULL};
    uint8_t type;
    uint64_t offset;
    uint32_t code;
    if (!proto_get_u8(b, &type) || type != SK_MSG_PRODUCE_RESPONSE ||
        !proto_get_u64(b, &offset) || !proto_get_u32(b, &code)) {
        return r;
    }
    r.offset = (int64_t)offset;
    r.error_code = (int32_t)code;
    r.error_message = proto_get_string(b);
    if (!r.error_message) r.error_code = -1;
    return r;
}

FetchResult decodeFetchResponse(ProtocolBuffer *b) {
    FetchResult r;
    memset(&r, 0, sizeof(r));
    r.error_code = -1;
    uint8_t type;
    uint32_t code, count;
    if (!proto_get_u8(b, &type) || type != SK_MSG_FETCH_RESPONSE || !proto_get_u32(b, &code)) return r;
    r.error_code = (int32_t)code;
    r.error_message = proto_get_string(b);
    if (!r.error_message || !proto_get_u32(b, &count) || count > (b->length - b->position) / 12) {
        r.error_code = -1;
        return r;
    }
    r.messages = count ? (FetchMessage *)calloc(count, sizeof(*r.messages)) : NULL;
    if (count && !r.messages) {
        r.error_code = -1;
        return r;
    }
    for (uint32_t i = 0; i < count; ++i) {
        uint64_t off;
        uint32_t len;
        if (!proto_get_u64(b, &off) || !proto_get_u32(b, &len) || len > b->length - b->position) {
            r.error_code = -1;
            return r;
        }
        r.messages[i].offset = (int64_t)off;
        r.messages[i].length = len;
        r.messages[i].data = len ? (uint8_t *)malloc(len) : NULL;
        if ((len && !r.messages[i].data) || !proto_get_bytes(b, r.messages[i].data, len)) {
            r.error_code = -1;
            return r;
        }
        r.message_count++;
    }
    return r;
}

MetadataResult decodeMetadataResponse(ProtocolBuffer *b) {
    MetadataResult r;
    memset(&r, 0, sizeof(r));
    r.error_code = -1;
    uint8_t type;
    uint32_t code, brokers, topics;
    if (!proto_get_u8(b, &type) || type != SK_MSG_METADATA_RESPONSE || !proto_get_u32(b, &code)) return r;
    r.error_code = (int32_t)code;
    r.error_message = proto_get_string(b);
    if (!r.error_message || !proto_get_u32(b, &brokers) || brokers > (b->length - b->position) / 8) {
        r.error_code = -1;
        return r;
    }
    r.brokers = brokers ? (BrokerMetadata *)calloc(brokers, sizeof(*r.brokers)) : NULL;
    if (brokers && !r.brokers) {
        r.error_code = -1;
        return r;
    }
    for (uint32_t i = 0; i < brokers; ++i) {
        uint32_t id;
        uint16_t port;
        if (!proto_get_u32(b, &id) || !(r.brokers[i].host = proto_get_string(b)) || !proto_get_u16(b, &port)) {
            r.error_code = -1;
            return r;
        }
        r.brokers[i].id = (int32_t)id;
        r.brokers[i].port = port;
        r.broker_count++;
    }
    if (!proto_get_u32(b, &topics) || topics > (b->length - b->position) / 6) {
        r.error_code = -1;
        return r;
    }
    r.topics = topics ? (TopicMetadata *)calloc(topics, sizeof(*r.topics)) : NULL;
    if (topics && !r.topics) {
        r.error_code = -1;
        return r;
    }
    for (uint32_t i = 0; i < topics; ++i) {
        uint32_t parts;
        if (!(r.topics[i].name = proto_get_string(b)) || !proto_get_u32(b, &parts) || parts > (b->length - b->position) / 12) {
            r.error_code = -1;
            return r;
        }
        r.topics[i].partitions = parts ? (PartitionMetadata *)calloc(parts, sizeof(*r.topics[i].partitions)) : NULL;
        if (parts && !r.topics[i].partitions) {
            r.error_code = -1;
            return r;
        }
        for (uint32_t j = 0; j < parts; ++j) {
            uint32_t id, leader, replicas;
            uint64_t hwm = 0;
            if (!proto_get_u32(b, &id) || !proto_get_u32(b, &leader) ||
                !proto_get_u64(b, &hwm) ||
                !proto_get_u32(b, &replicas) || replicas > (b->length - b->position) / 4) {
                r.error_code = -1;
                return r;
            }
            PartitionMetadata *p = &r.topics[i].partitions[j];
            p->id = (int32_t)id;
            p->leader_id = (int32_t)leader;
            p->high_watermark = (int64_t)hwm;
            p->replica_ids = replicas ? (int32_t *)malloc((size_t)replicas * sizeof(int32_t)) : NULL;
            if (replicas && !p->replica_ids) {
                r.error_code = -1;
                return r;
            }
            for (uint32_t k = 0; k < replicas; ++k) {
                uint32_t rid;
                if (!proto_get_u32(b, &rid)) {
                    r.error_code = -1;
                    return r;
                }
                p->replica_ids[k] = (int32_t)rid;
                p->replica_count++;
            }
            r.topics[i].partition_count++;
        }
        r.topic_count++;
    }
    return r;
}

StatusResult decodeStatusResponse(ProtocolBuffer *b, SkMsgType expected_type) {
    StatusResult r = {-1, NULL};
    uint8_t type;
    uint32_t code;
    if (!proto_get_u8(b, &type) || (type != (uint8_t)expected_type && type != SK_MSG_ERROR_RESPONSE) ||
        !proto_get_u32(b, &code)) {
        return r;
    }
    r.error_code = (type == SK_MSG_ERROR_RESPONSE && code == 0) ? -1 : (int32_t)code;
    r.error_message = proto_get_string(b);
    if (!r.error_message) r.error_code = -1;
    return r;
}

JoinGroupResult decodeJoinGroupResponse(ProtocolBuffer *b) {
    JoinGroupResult r = {NULL, 0, -1, NULL};
    uint8_t type;
    uint32_t code, cnt;
    if (!proto_get_u8(b, &type) || type != SK_MSG_JOIN_GROUP_RESP || !proto_get_u32(b, &code)) return r;
    r.error_code = (int32_t)code;
    r.error_message = proto_get_string(b);
    if (!r.error_message || !proto_get_u32(b, &cnt) || cnt > (b->length - b->position) / 4) {
        r.error_code = -1;
        return r;
    }
    r.partitions = cnt ? (int32_t *)malloc((size_t)cnt * sizeof(int32_t)) : NULL;
    if (cnt && !r.partitions) {
        r.error_code = -1;
        return r;
    }
    for (uint32_t i = 0; i < cnt; ++i) {
        uint32_t pid;
        if (!proto_get_u32(b, &pid)) {
            r.error_code = -1;
            return r;
        }
        r.partitions[i] = (int32_t)pid;
        r.partition_count++;
    }
    return r;
}

FetchOffsetResult decodeFetchOffsetResponse(ProtocolBuffer *b) {
    FetchOffsetResult r = {-1, -1, NULL};
    uint8_t type;
    uint64_t off;
    uint32_t code;
    if (!proto_get_u8(b, &type) || type != SK_MSG_FETCH_OFFSET_RESP ||
        !proto_get_u64(b, &off) || !proto_get_u32(b, &code)) {
        return r;
    }
    r.offset = (int64_t)off;
    r.error_code = (int32_t)code;
    r.error_message = proto_get_string(b);
    if (!r.error_message) r.error_code = -1;
    return r;
}

int proto_send_frame(sk_socket_t sock, const ProtocolBuffer *b) {
    if (!b || b->length > SK_PROTO_MAX_FRAME) return -1;
    const uint8_t *ptr = proto_buf_cdata(b);
    if (b->length > 0 && !ptr) return -1;
    uint32_t len = (uint32_t)b->length;
    if (len <= SK_PROTO_INLINE_CAP) {
        uint8_t pkt[4 + SK_PROTO_INLINE_CAP];
        pkt[0] = (uint8_t)(len >> 24);
        pkt[1] = (uint8_t)(len >> 16);
        pkt[2] = (uint8_t)(len >> 8);
        pkt[3] = (uint8_t)len;
        if (len > 0) memcpy(pkt + 4, ptr, len);
        return sk_send_all(sock, pkt, 4 + len);
    }
    uint8_t hdr[4] = {(uint8_t)(len >> 24), (uint8_t)(len >> 16), (uint8_t)(len >> 8), (uint8_t)len};
    if (sk_send_all(sock, hdr, 4) != 0) return -1;
    if (len > 0 && sk_send_all(sock, ptr, len) != 0) return -1;
    return 0;
}

int proto_recv_frame(sk_socket_t sock, ProtocolBuffer *out) {
    if (!out) return -1;
    proto_buf_init(out);
    uint8_t hdr[4] = {0};
    if (sk_recv_all(sock, hdr, 4) != 0) {
        freeProtocolBuffer(out);
        return -1;
    }
    uint32_t len = ((uint32_t)hdr[0] << 24) | ((uint32_t)hdr[1] << 16) | ((uint32_t)hdr[2] << 8) | hdr[3];
    if (len == 0 || len > SK_PROTO_MAX_FRAME) {
        freeProtocolBuffer(out);
        return -1;
    }
    if (!reserve(out, len)) {
        freeProtocolBuffer(out);
        return -1;
    }
    if (sk_recv_all(sock, proto_buf_data(out), len) != 0) {
        freeProtocolBuffer(out);
        return -1;
    }
    out->length = len;
    out->position = 0;
    return 0;
}

int sendErrorResponse(sk_socket_t sock, const char *error_message) {
    ProtocolBuffer b = encodeErrorResponse(-1, error_message ? error_message : "error");
    int rc = proto_send_frame(sock, &b);
    freeProtocolBuffer(&b);
    return rc;
}

void freeProduceResult(ProduceResult *r) {
    if (r) {
        free(r->error_message);
        r->error_message = NULL;
    }
}

void freeFetchResult(FetchResult *r) {
    if (!r) return;
    for (uint32_t i = 0; i < r->message_count; ++i) free(r->messages[i].data);
    free(r->messages);
    free(r->error_message);
    memset(r, 0, sizeof(*r));
}

void freeMetadataResult(MetadataResult *r) {
    if (!r) return;
    for (uint32_t i = 0; i < r->broker_count; ++i) free(r->brokers[i].host);
    for (uint32_t i = 0; i < r->topic_count; ++i) {
        free(r->topics[i].name);
        for (uint32_t j = 0; j < r->topics[i].partition_count; ++j) {
            free(r->topics[i].partitions[j].replica_ids);
        }
        free(r->topics[i].partitions);
    }
    free(r->brokers);
    free(r->topics);
    free(r->error_message);
    memset(r, 0, sizeof(*r));
}

void freeStatusResult(StatusResult *r) {
    if (r) {
        free(r->error_message);
        r->error_message = NULL;
    }
}

void freeJoinGroupResult(JoinGroupResult *r) {
    if (!r) return;
    free(r->partitions);
    free(r->error_message);
    memset(r, 0, sizeof(*r));
}

void freeFetchOffsetResult(FetchOffsetResult *r) {
    if (r) {
        free(r->error_message);
        r->error_message = NULL;
    }
}
