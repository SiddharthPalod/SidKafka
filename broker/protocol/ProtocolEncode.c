#include "protocol.h"

static int finish_buffer(ProtocolBuffer *out, int ok) {
    if (!ok) {
        freeProtocolBuffer(out);
        return -1;
    }
    return 0;
}

int encodeProduceRequest(ProtocolBuffer *out, const char *topic, int32_t partition, const uint8_t *message, uint32_t message_length) {
    if (!out) return -1;
    proto_buf_init(out);
    int ok = topic && (message || !message_length) &&
             proto_put_u8(out, SK_MSG_PRODUCE) && proto_put_string(out, topic) &&
             proto_put_u32(out, (uint32_t)partition) && proto_put_u32(out, message_length) &&
             proto_put_bytes(out, message, message_length);
    return finish_buffer(out, ok);
}

int encodeProduceBatchRequest(ProtocolBuffer *out, const char *topic, int32_t partition,
                              const uint8_t *const *messages, const uint32_t *lengths, uint32_t count) {
    if (!out) return -1;
    proto_buf_init(out);
    int ok = topic && messages && lengths &&
             proto_put_u8(out, SK_MSG_PRODUCE_BATCH) && proto_put_string(out, topic) &&
             proto_put_u32(out, (uint32_t)partition) && proto_put_u32(out, count);
    for (uint32_t i = 0; ok && i < count; ++i) {
        ok = (messages[i] || !lengths[i]) && proto_put_u32(out, lengths[i]) && proto_put_bytes(out, messages[i], lengths[i]);
    }
    return finish_buffer(out, ok);
}

int encodeFetchRequest(ProtocolBuffer *out, const char *topic, int32_t partition, int64_t offset, int32_t max_bytes) {
    if (!out) return -1;
    proto_buf_init(out);
    int ok = topic && proto_put_u8(out, SK_MSG_FETCH) && proto_put_string(out, topic) &&
             proto_put_u32(out, (uint32_t)partition) && proto_put_u64(out, (uint64_t)offset) &&
             proto_put_u32(out, (uint32_t)max_bytes);
    return finish_buffer(out, ok);
}

int encodeMetadataRequest(ProtocolBuffer *out) {
    if (!out) return -1;
    proto_buf_init(out);
    return finish_buffer(out, proto_put_u8(out, SK_MSG_METADATA));
}

int encodeCreateTopicRequest(ProtocolBuffer *out, const char *topic, int32_t partitions, int16_t replication_factor) {
    if (!out) return -1;
    proto_buf_init(out);
    int ok = topic && proto_put_u8(out, SK_MSG_CREATE_TOPIC) && proto_put_string(out, topic) &&
             proto_put_u32(out, (uint32_t)partitions) && proto_put_u16(out, (uint16_t)replication_factor);
    return finish_buffer(out, ok);
}

int encodeReplicateRequest(ProtocolBuffer *out, const char *topic, int32_t partition, int64_t offset, const uint8_t *message, uint32_t message_length) {
    if (!out) return -1;
    proto_buf_init(out);
    int ok = topic && (message || !message_length) &&
             proto_put_u8(out, SK_MSG_REPLICATE) && proto_put_string(out, topic) &&
             proto_put_u32(out, (uint32_t)partition) && proto_put_u64(out, (uint64_t)offset) &&
             proto_put_u32(out, message_length) && proto_put_bytes(out, message, message_length);
    return finish_buffer(out, ok);
}

int encodeTopicNotification(ProtocolBuffer *out, const char *topic) {
    if (!out) return -1;
    proto_buf_init(out);
    return finish_buffer(out, topic && proto_put_u8(out, SK_MSG_TOPIC_NOTIFICATION) && proto_put_string(out, topic));
}

int encodeJoinGroupRequest(ProtocolBuffer *out, const char *group_id, const char *member_id, const char *topic) {
    if (!out) return -1;
    proto_buf_init(out);
    int ok = group_id && member_id && topic &&
             proto_put_u8(out, SK_MSG_JOIN_GROUP) && proto_put_string(out, group_id) &&
             proto_put_string(out, member_id) && proto_put_string(out, topic);
    return finish_buffer(out, ok);
}

int encodeLeaveGroupRequest(ProtocolBuffer *out, const char *group_id, const char *member_id) {
    if (!out) return -1;
    proto_buf_init(out);
    int ok = group_id && member_id &&
             proto_put_u8(out, SK_MSG_LEAVE_GROUP) && proto_put_string(out, group_id) && proto_put_string(out, member_id);
    return finish_buffer(out, ok);
}

int encodeCommitOffsetRequest(ProtocolBuffer *out, const char *group_id, const char *topic, int32_t partition, int64_t offset) {
    if (!out) return -1;
    proto_buf_init(out);
    int ok = group_id && topic &&
             proto_put_u8(out, SK_MSG_COMMIT_OFFSET) && proto_put_string(out, group_id) &&
             proto_put_string(out, topic) && proto_put_u32(out, (uint32_t)partition) &&
             proto_put_u64(out, (uint64_t)offset);
    return finish_buffer(out, ok);
}

int encodeFetchOffsetRequest(ProtocolBuffer *out, const char *group_id, const char *topic, int32_t partition) {
    if (!out) return -1;
    proto_buf_init(out);
    int ok = group_id && topic &&
             proto_put_u8(out, SK_MSG_FETCH_OFFSET) && proto_put_string(out, group_id) &&
             proto_put_string(out, topic) && proto_put_u32(out, (uint32_t)partition);
    return finish_buffer(out, ok);
}

int encodeApiVersionsRequest(ProtocolBuffer *out) {
    if (!out) return -1;
    proto_buf_init(out);
    return finish_buffer(out, proto_put_u8(out, SK_MSG_API_VERSIONS));
}

int encodeAuthRequest(ProtocolBuffer *out, const char *token) {
    if (!out) return -1;
    proto_buf_init(out);
    return finish_buffer(out, proto_put_u8(out, SK_MSG_AUTH) && proto_put_string(out, token ? token : ""));
}

int encodeProduceResponse(ProtocolBuffer *out, int64_t offset, int32_t error_code, const char *error_message) {
    if (!out) return -1;
    proto_buf_init(out);
    int ok = proto_put_u8(out, SK_MSG_PRODUCE_RESPONSE) && proto_put_u64(out, (uint64_t)offset) &&
             proto_put_u32(out, (uint32_t)error_code) && proto_put_string(out, error_message ? error_message : "");
    return finish_buffer(out, ok);
}

int encodeFetchResponse(ProtocolBuffer *out, const FetchMessage *messages, uint32_t count, int32_t error_code, const char *error_message) {
    if (!out) return -1;
    proto_buf_init(out);
    int ok = proto_put_u8(out, SK_MSG_FETCH_RESPONSE) && proto_put_u32(out, (uint32_t)error_code) &&
             proto_put_string(out, error_message ? error_message : "") && proto_put_u32(out, count);
    for (uint32_t i = 0; ok && i < count; ++i) {
        ok = proto_put_u64(out, (uint64_t)messages[i].offset) && proto_put_u32(out, messages[i].length) &&
             proto_put_bytes(out, messages[i].data, messages[i].length);
    }
    return finish_buffer(out, ok);
}

int encodeMetadataResponse(ProtocolBuffer *out, const BrokerMetadata *brokers, uint32_t broker_count,
                           const TopicMetadata *topics, uint32_t topic_count,
                           int32_t error_code, const char *error_message) {
    if (!out) return -1;
    proto_buf_init(out);
    int ok = proto_put_u8(out, SK_MSG_METADATA_RESPONSE) && proto_put_u32(out, (uint32_t)error_code) &&
             proto_put_string(out, error_message ? error_message : "") && proto_put_u32(out, broker_count);
    for (uint32_t i = 0; ok && i < broker_count; ++i) {
        ok = proto_put_u32(out, (uint32_t)brokers[i].id) &&
             proto_put_string(out, brokers[i].host ? brokers[i].host : "") && proto_put_u16(out, brokers[i].port);
    }
    ok = ok && proto_put_u32(out, topic_count);
    for (uint32_t i = 0; ok && i < topic_count; ++i) {
        ok = proto_put_string(out, topics[i].name ? topics[i].name : "") && proto_put_u32(out, topics[i].partition_count);
        for (uint32_t j = 0; ok && j < topics[i].partition_count; ++j) {
            const PartitionMetadata *p = &topics[i].partitions[j];
            ok = proto_put_u32(out, (uint32_t)p->id) && proto_put_u32(out, (uint32_t)p->leader_id) &&
                 proto_put_u64(out, (uint64_t)p->high_watermark) && proto_put_u32(out, p->replica_count);
            for (uint32_t k = 0; ok && k < p->replica_count; ++k) ok = proto_put_u32(out, (uint32_t)p->replica_ids[k]);
        }
    }
    return finish_buffer(out, ok);
}

int encodeStatusResponse(ProtocolBuffer *out, SkMsgType type, int32_t error_code, const char *error_message) {
    if (!out) return -1;
    proto_buf_init(out);
    int ok = proto_put_u8(out, (uint8_t)type) && proto_put_u32(out, (uint32_t)error_code) &&
             proto_put_string(out, error_message ? error_message : "");
    return finish_buffer(out, ok);
}

int encodeApiVersionsResponse(ProtocolBuffer *out, uint16_t min_version, uint16_t max_version, uint8_t auth_required) {
    if (!out) return -1;
    proto_buf_init(out);
    int ok = proto_put_u8(out, SK_MSG_API_VERSIONS_RESP) && proto_put_u16(out, min_version) &&
             proto_put_u16(out, max_version) && proto_put_u8(out, auth_required);
    return finish_buffer(out, ok);
}

int encodeJoinGroupResponse(ProtocolBuffer *out, const int32_t *partitions, uint32_t count, int32_t error_code, const char *error_message) {
    if (!out) return -1;
    proto_buf_init(out);
    int ok = proto_put_u8(out, SK_MSG_JOIN_GROUP_RESP) && proto_put_u32(out, (uint32_t)error_code) &&
             proto_put_string(out, error_message ? error_message : "") && proto_put_u32(out, count);
    for (uint32_t i = 0; ok && i < count; ++i) ok = proto_put_u32(out, (uint32_t)partitions[i]);
    return finish_buffer(out, ok);
}

int encodeFetchOffsetResponse(ProtocolBuffer *out, int64_t offset, int32_t error_code, const char *error_message) {
    if (!out) return -1;
    proto_buf_init(out);
    int ok = proto_put_u8(out, SK_MSG_FETCH_OFFSET_RESP) && proto_put_u64(out, (uint64_t)offset) &&
             proto_put_u32(out, (uint32_t)error_code) && proto_put_string(out, error_message ? error_message : "");
    return finish_buffer(out, ok);
}

int encodeErrorResponse(ProtocolBuffer *out, int32_t error_code, const char *error_message) {
    return encodeStatusResponse(out, SK_MSG_ERROR_RESPONSE, error_code, error_message);
}
