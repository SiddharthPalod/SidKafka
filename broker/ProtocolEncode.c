#include "protocol.h"

static ProtocolBuffer finish_buffer(ProtocolBuffer b, int ok) {
    if (!ok) freeProtocolBuffer(&b);
    return b;
}

ProtocolBuffer encodeProduceRequest(const char *topic, int32_t partition, const uint8_t *message, uint32_t message_length) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = topic && (message || !message_length) &&
             proto_put_u8(&b, SK_MSG_PRODUCE) && proto_put_string(&b, topic) &&
             proto_put_u32(&b, (uint32_t)partition) && proto_put_u32(&b, message_length) &&
             proto_put_bytes(&b, message, message_length);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeProduceBatchRequest(const char *topic, int32_t partition,
                                         const uint8_t *const *messages, const uint32_t *lengths, uint32_t count) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = topic && messages && lengths &&
             proto_put_u8(&b, SK_MSG_PRODUCE_BATCH) && proto_put_string(&b, topic) &&
             proto_put_u32(&b, (uint32_t)partition) && proto_put_u32(&b, count);
    for (uint32_t i = 0; ok && i < count; ++i) {
        ok = (messages[i] || !lengths[i]) && proto_put_u32(&b, lengths[i]) && proto_put_bytes(&b, messages[i], lengths[i]);
    }
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeFetchRequest(const char *topic, int32_t partition, int64_t offset, int32_t max_bytes) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = topic && proto_put_u8(&b, SK_MSG_FETCH) && proto_put_string(&b, topic) &&
             proto_put_u32(&b, (uint32_t)partition) && proto_put_u64(&b, (uint64_t)offset) &&
             proto_put_u32(&b, (uint32_t)max_bytes);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeMetadataRequest(void) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    return finish_buffer(b, proto_put_u8(&b, SK_MSG_METADATA));
}

ProtocolBuffer encodeCreateTopicRequest(const char *topic, int32_t partitions, int16_t replication_factor) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = topic && proto_put_u8(&b, SK_MSG_CREATE_TOPIC) && proto_put_string(&b, topic) &&
             proto_put_u32(&b, (uint32_t)partitions) && proto_put_u16(&b, (uint16_t)replication_factor);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeReplicateRequest(const char *topic, int32_t partition, int64_t offset, const uint8_t *message, uint32_t message_length) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = topic && (message || !message_length) &&
             proto_put_u8(&b, SK_MSG_REPLICATE) && proto_put_string(&b, topic) &&
             proto_put_u32(&b, (uint32_t)partition) && proto_put_u64(&b, (uint64_t)offset) &&
             proto_put_u32(&b, message_length) && proto_put_bytes(&b, message, message_length);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeTopicNotification(const char *topic) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    return finish_buffer(b, topic && proto_put_u8(&b, SK_MSG_TOPIC_NOTIFICATION) && proto_put_string(&b, topic));
}

ProtocolBuffer encodeJoinGroupRequest(const char *group_id, const char *member_id, const char *topic) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = group_id && member_id && topic &&
             proto_put_u8(&b, SK_MSG_JOIN_GROUP) && proto_put_string(&b, group_id) &&
             proto_put_string(&b, member_id) && proto_put_string(&b, topic);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeLeaveGroupRequest(const char *group_id, const char *member_id) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = group_id && member_id &&
             proto_put_u8(&b, SK_MSG_LEAVE_GROUP) && proto_put_string(&b, group_id) && proto_put_string(&b, member_id);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeCommitOffsetRequest(const char *group_id, const char *topic, int32_t partition, int64_t offset) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = group_id && topic &&
             proto_put_u8(&b, SK_MSG_COMMIT_OFFSET) && proto_put_string(&b, group_id) &&
             proto_put_string(&b, topic) && proto_put_u32(&b, (uint32_t)partition) &&
             proto_put_u64(&b, (uint64_t)offset);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeFetchOffsetRequest(const char *group_id, const char *topic, int32_t partition) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = group_id && topic &&
             proto_put_u8(&b, SK_MSG_FETCH_OFFSET) && proto_put_string(&b, group_id) &&
             proto_put_string(&b, topic) && proto_put_u32(&b, (uint32_t)partition);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeApiVersionsRequest(void) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    return finish_buffer(b, proto_put_u8(&b, SK_MSG_API_VERSIONS));
}

ProtocolBuffer encodeAuthRequest(const char *token) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    return finish_buffer(b, proto_put_u8(&b, SK_MSG_AUTH) && proto_put_string(&b, token ? token : ""));
}

ProtocolBuffer encodeProduceResponse(int64_t offset, int32_t error_code, const char *error_message) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = proto_put_u8(&b, SK_MSG_PRODUCE_RESPONSE) && proto_put_u64(&b, (uint64_t)offset) &&
             proto_put_u32(&b, (uint32_t)error_code) && proto_put_string(&b, error_message ? error_message : "");
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeFetchResponse(const FetchMessage *messages, uint32_t count, int32_t error_code, const char *error_message) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = proto_put_u8(&b, SK_MSG_FETCH_RESPONSE) && proto_put_u32(&b, (uint32_t)error_code) &&
             proto_put_string(&b, error_message ? error_message : "") && proto_put_u32(&b, count);
    for (uint32_t i = 0; ok && i < count; ++i) {
        ok = proto_put_u64(&b, (uint64_t)messages[i].offset) && proto_put_u32(&b, messages[i].length) &&
             proto_put_bytes(&b, messages[i].data, messages[i].length);
    }
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeMetadataResponse(const BrokerMetadata *brokers, uint32_t broker_count,
                                      const TopicMetadata *topics, uint32_t topic_count,
                                      int32_t error_code, const char *error_message) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = proto_put_u8(&b, SK_MSG_METADATA_RESPONSE) && proto_put_u32(&b, (uint32_t)error_code) &&
             proto_put_string(&b, error_message ? error_message : "") && proto_put_u32(&b, broker_count);
    for (uint32_t i = 0; ok && i < broker_count; ++i) {
        ok = proto_put_u32(&b, (uint32_t)brokers[i].id) &&
             proto_put_string(&b, brokers[i].host ? brokers[i].host : "") && proto_put_u16(&b, brokers[i].port);
    }
    ok = ok && proto_put_u32(&b, topic_count);
    for (uint32_t i = 0; ok && i < topic_count; ++i) {
        ok = proto_put_string(&b, topics[i].name ? topics[i].name : "") && proto_put_u32(&b, topics[i].partition_count);
        for (uint32_t j = 0; ok && j < topics[i].partition_count; ++j) {
            const PartitionMetadata *p = &topics[i].partitions[j];
            ok = proto_put_u32(&b, (uint32_t)p->id) && proto_put_u32(&b, (uint32_t)p->leader_id) &&
                 proto_put_u64(&b, (uint64_t)p->high_watermark) && proto_put_u32(&b, p->replica_count);
            for (uint32_t k = 0; ok && k < p->replica_count; ++k) ok = proto_put_u32(&b, (uint32_t)p->replica_ids[k]);
        }
    }
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeStatusResponse(SkMsgType type, int32_t error_code, const char *error_message) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = proto_put_u8(&b, (uint8_t)type) && proto_put_u32(&b, (uint32_t)error_code) &&
             proto_put_string(&b, error_message ? error_message : "");
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeApiVersionsResponse(uint16_t min_version, uint16_t max_version, uint8_t auth_required) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = proto_put_u8(&b, SK_MSG_API_VERSIONS_RESP) && proto_put_u16(&b, min_version) &&
             proto_put_u16(&b, max_version) && proto_put_u8(&b, auth_required);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeJoinGroupResponse(const int32_t *partitions, uint32_t count, int32_t error_code, const char *error_message) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = proto_put_u8(&b, SK_MSG_JOIN_GROUP_RESP) && proto_put_u32(&b, (uint32_t)error_code) &&
             proto_put_string(&b, error_message ? error_message : "") && proto_put_u32(&b, count);
    for (uint32_t i = 0; ok && i < count; ++i) ok = proto_put_u32(&b, (uint32_t)partitions[i]);
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeFetchOffsetResponse(int64_t offset, int32_t error_code, const char *error_message) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    int ok = proto_put_u8(&b, SK_MSG_FETCH_OFFSET_RESP) && proto_put_u64(&b, (uint64_t)offset) &&
             proto_put_u32(&b, (uint32_t)error_code) && proto_put_string(&b, error_message ? error_message : "");
    return finish_buffer(b, ok);
}

ProtocolBuffer encodeErrorResponse(int32_t error_code, const char *error_message) {
    return encodeStatusResponse(SK_MSG_ERROR_RESPONSE, error_code, error_message);
}
