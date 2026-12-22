#include "protocol.h"

#include <stdlib.h>
#include <string.h>

ProduceResult decodeProduceResponse(ProtocolBuffer *b) {
    ProduceResult r = {0, -1, NULL};
    uint8_t type;
    uint64_t offset;
    uint32_t code;
    if (!proto_get_u8(b, &type) || type != SK_MSG_PRODUCE_RESPONSE ||
        !proto_get_u64(b, &offset) || !proto_get_u32(b, &code)) return r;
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
        r.error_code = -1; return r;
    }
    r.messages = count ? (FetchMessage *)calloc(count, sizeof(*r.messages)) : NULL;
    if (count && !r.messages) { r.error_code = -1; return r; }
    for (uint32_t i = 0; i < count; ++i) {
        uint64_t off;
        uint32_t len;
        if (!proto_get_u64(b, &off) || !proto_get_u32(b, &len) || len > b->length - b->position) {
            r.error_code = -1; return r;
        }
        r.messages[i].offset = (int64_t)off;
        r.messages[i].length = len;
        r.messages[i].data = len ? (uint8_t *)malloc(len) : NULL;
        if ((len && !r.messages[i].data) || !proto_get_bytes(b, r.messages[i].data, len)) {
            r.error_code = -1; return r;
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
        r.error_code = -1; return r;
    }
    r.brokers = brokers ? (BrokerMetadata *)calloc(brokers, sizeof(*r.brokers)) : NULL;
    if (brokers && !r.brokers) { r.error_code = -1; return r; }
    for (uint32_t i = 0; i < brokers; ++i) {
        uint32_t id;
        uint16_t port;
        if (!proto_get_u32(b, &id) || !(r.brokers[i].host = proto_get_string(b)) || !proto_get_u16(b, &port)) {
            r.error_code = -1; return r;
        }
        r.brokers[i].id = (int32_t)id;
        r.brokers[i].port = port;
        r.broker_count++;
    }
    if (!proto_get_u32(b, &topics) || topics > (b->length - b->position) / 6) { r.error_code = -1; return r; }
    r.topics = topics ? (TopicMetadata *)calloc(topics, sizeof(*r.topics)) : NULL;
    if (topics && !r.topics) { r.error_code = -1; return r; }
    for (uint32_t i = 0; i < topics; ++i) {
        uint32_t parts;
        if (!(r.topics[i].name = proto_get_string(b)) || !proto_get_u32(b, &parts) || parts > (b->length - b->position) / 12) {
            r.error_code = -1; return r;
        }
        r.topics[i].partitions = parts ? (PartitionMetadata *)calloc(parts, sizeof(*r.topics[i].partitions)) : NULL;
        if (parts && !r.topics[i].partitions) { r.error_code = -1; return r; }
        for (uint32_t j = 0; j < parts; ++j) {
            uint32_t id, leader, replicas;
            uint64_t hwm = 0;
            if (!proto_get_u32(b, &id) || !proto_get_u32(b, &leader) || !proto_get_u64(b, &hwm) ||
                !proto_get_u32(b, &replicas) || replicas > (b->length - b->position) / 4) {
                r.error_code = -1; return r;
            }
            PartitionMetadata *p = &r.topics[i].partitions[j];
            p->id = (int32_t)id; p->leader_id = (int32_t)leader; p->high_watermark = (int64_t)hwm;
            p->replica_ids = replicas ? (int32_t *)malloc((size_t)replicas * sizeof(int32_t)) : NULL;
            if (replicas && !p->replica_ids) { r.error_code = -1; return r; }
            for (uint32_t k = 0; k < replicas; ++k) {
                uint32_t rid;
                if (!proto_get_u32(b, &rid)) { r.error_code = -1; return r; }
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
        !proto_get_u32(b, &code)) return r;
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
        r.error_code = -1; return r;
    }
    r.partitions = cnt ? (int32_t *)malloc((size_t)cnt * sizeof(int32_t)) : NULL;
    if (cnt && !r.partitions) { r.error_code = -1; return r; }
    for (uint32_t i = 0; i < cnt; ++i) {
        uint32_t pid;
        if (!proto_get_u32(b, &pid)) { r.error_code = -1; return r; }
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
        !proto_get_u64(b, &off) || !proto_get_u32(b, &code)) return r;
    r.offset = (int64_t)off;
    r.error_code = (int32_t)code;
    r.error_message = proto_get_string(b);
    if (!r.error_message) r.error_code = -1;
    return r;
}

void freeProduceResult(ProduceResult *r) {
    if (r) { free(r->error_message); r->error_message = NULL; }
}

void freeFetchResult(FetchResult *r) {
    if (!r) return;
    for (uint32_t i = 0; i < r->message_count; ++i) free(r->messages[i].data);
    free(r->messages); free(r->error_message); memset(r, 0, sizeof(*r));
}

void freeMetadataResult(MetadataResult *r) {
    if (!r) return;
    for (uint32_t i = 0; i < r->broker_count; ++i) free(r->brokers[i].host);
    for (uint32_t i = 0; i < r->topic_count; ++i) {
        free(r->topics[i].name);
        for (uint32_t j = 0; j < r->topics[i].partition_count; ++j) free(r->topics[i].partitions[j].replica_ids);
        free(r->topics[i].partitions);
    }
    free(r->brokers); free(r->topics); free(r->error_message); memset(r, 0, sizeof(*r));
}

void freeStatusResult(StatusResult *r) {
    if (r) { free(r->error_message); r->error_message = NULL; }
}

void freeJoinGroupResult(JoinGroupResult *r) {
    if (!r) return;
    free(r->partitions); free(r->error_message); memset(r, 0, sizeof(*r));
}

void freeFetchOffsetResult(FetchOffsetResult *r) {
    if (r) { free(r->error_message); r->error_message = NULL; }
}
