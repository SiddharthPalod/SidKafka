#ifndef SIDKAFKA_PROTOCOL_H
#define SIDKAFKA_PROTOCOL_H

#include "platform.h"
#include <stddef.h>
#include <stdint.h>

#define SK_PROTO_INLINE_CAP 512
#define SK_PROTO_MAX_FRAME (32U * 1024U * 1024U)

typedef enum {
    SK_MSG_PRODUCE = 0x01,
    SK_MSG_FETCH = 0x02,
    SK_MSG_METADATA = 0x03,
    SK_MSG_CREATE_TOPIC = 0x04,
    SK_MSG_REPLICATE = 0x05,
    SK_MSG_TOPIC_NOTIFICATION = 0x06,
    SK_MSG_PRODUCE_BATCH = 0x07,
    SK_MSG_JOIN_GROUP = 0x08,
    SK_MSG_LEAVE_GROUP = 0x09,
    SK_MSG_COMMIT_OFFSET = 0x0a,
    SK_MSG_FETCH_OFFSET = 0x0b,
    SK_MSG_API_VERSIONS = 0x0c,
    SK_MSG_AUTH = 0x0d,
    SK_MSG_REPLICATE_BATCH = 0x0e,
    SK_MSG_PRODUCE_RESPONSE = 0x11,
    SK_MSG_FETCH_RESPONSE = 0x12,
    SK_MSG_METADATA_RESPONSE = 0x13,
    SK_MSG_CREATE_TOPIC_RESPONSE = 0x14,
    SK_MSG_REPLICATE_RESPONSE = 0x15,
    SK_MSG_TOPIC_NOTIFICATION_RESPONSE = 0x16,
    SK_MSG_JOIN_GROUP_RESP = 0x18,
    SK_MSG_LEAVE_GROUP_RESP = 0x19,
    SK_MSG_COMMIT_OFFSET_RESP = 0x1a,
    SK_MSG_FETCH_OFFSET_RESP = 0x1b,
    SK_MSG_API_VERSIONS_RESP = 0x1c,
    SK_MSG_AUTH_RESP = 0x1d,
    SK_MSG_RAFT_VOTE_REQ = 0x21,
    SK_MSG_RAFT_VOTE_RESP = 0x22,
    SK_MSG_RAFT_APPEND_REQ = 0x23,
    SK_MSG_RAFT_APPEND_RESP = 0x24,
    SK_MSG_ERROR_RESPONSE = 0x7f
} SkMsgType;

/* Small-Buffer-Optimized buffer: avoids heap allocation for frames <= 512 bytes.
   Relocatable by value: when !heap_owned && !is_view, storage is inline_buf. */
typedef struct {
    uint8_t inline_buf[SK_PROTO_INLINE_CAP];
    uint8_t *data;
    size_t length;
    size_t capacity;
    size_t position;
    int heap_owned;
    int is_view;
} ProtocolBuffer;

static inline uint8_t *proto_buf_data(ProtocolBuffer *b) {
    return (b->heap_owned || b->is_view) ? b->data : b->inline_buf;
}
static inline const uint8_t *proto_buf_cdata(const ProtocolBuffer *b) {
    return (b->heap_owned || b->is_view) ? b->data : b->inline_buf;
}

typedef struct {
    int64_t offset;
    int32_t error_code;
    char *error_message;
} ProduceResult;

typedef struct {
    int64_t offset;
    uint8_t *data;
    uint32_t length;
} FetchMessage;

typedef struct {
    FetchMessage *messages;
    uint32_t message_count;
    int32_t error_code;
    char *error_message;
} FetchResult;

typedef struct {
    int32_t id;
    char *host;
    uint16_t port;
} BrokerMetadata;

typedef struct {
    int32_t id;
    int32_t leader_id;
    int32_t *replica_ids;
    uint32_t replica_count;
    int64_t high_watermark;
} PartitionMetadata;

typedef struct {
    char *name;
    PartitionMetadata *partitions;
    uint32_t partition_count;
} TopicMetadata;

typedef struct {
    BrokerMetadata *brokers;
    uint32_t broker_count;
    TopicMetadata *topics;
    uint32_t topic_count;
    int32_t error_code;
    char *error_message;
} MetadataResult;

typedef struct {
    int32_t error_code;
    char *error_message;
} StatusResult;

typedef struct {
    int32_t *partitions;
    uint32_t partition_count;
    int32_t error_code;
    char *error_message;
} JoinGroupResult;

typedef struct {
    int64_t offset;
    int32_t error_code;
    char *error_message;
} FetchOffsetResult;

/* Buffer lifecycle */
void proto_buf_init(ProtocolBuffer *b);
void proto_buf_init_view(ProtocolBuffer *b, const uint8_t *data, size_t len);
void freeProtocolBuffer(ProtocolBuffer *b);

/* Low-level big-endian primitives */
int proto_put_u8(ProtocolBuffer *b, uint8_t v);
int proto_put_u16(ProtocolBuffer *b, uint16_t v);
int proto_put_u32(ProtocolBuffer *b, uint32_t v);
int proto_put_u64(ProtocolBuffer *b, uint64_t v);
int proto_put_bytes(ProtocolBuffer *b, const void *p, size_t n);
int proto_put_string(ProtocolBuffer *b, const char *s);

int proto_get_u8(ProtocolBuffer *b, uint8_t *v);
int proto_get_u16(ProtocolBuffer *b, uint16_t *v);
int proto_get_u32(ProtocolBuffer *b, uint32_t *v);
int proto_get_u64(ProtocolBuffer *b, uint64_t *v);
int proto_get_bytes(ProtocolBuffer *b, void *out, size_t n);
char *proto_get_string(ProtocolBuffer *b);

/* Request encoders (0 on success, -1 on error) */
int encodeProduceRequest(ProtocolBuffer *out, const char *topic, int32_t partition, const uint8_t *message, uint32_t message_length);
int encodeProduceBatchRequest(ProtocolBuffer *out, const char *topic, int32_t partition,
                              const uint8_t *const *messages, const uint32_t *lengths, uint32_t count);
int encodeFetchRequest(ProtocolBuffer *out, const char *topic, int32_t partition, int64_t offset, int32_t max_bytes);
int encodeMetadataRequest(ProtocolBuffer *out);
int encodeCreateTopicRequest(ProtocolBuffer *out, const char *topic, int32_t partitions, int16_t replication_factor);
int encodeReplicateRequest(ProtocolBuffer *out, const char *topic, int32_t partition, int64_t offset, const uint8_t *message, uint32_t message_length);
int encodeTopicNotification(ProtocolBuffer *out, const char *topic);
int encodeJoinGroupRequest(ProtocolBuffer *out, const char *group_id, const char *member_id, const char *topic);
int encodeLeaveGroupRequest(ProtocolBuffer *out, const char *group_id, const char *member_id);
int encodeCommitOffsetRequest(ProtocolBuffer *out, const char *group_id, const char *topic, int32_t partition, int64_t offset);
int encodeFetchOffsetRequest(ProtocolBuffer *out, const char *group_id, const char *topic, int32_t partition);
int encodeApiVersionsRequest(ProtocolBuffer *out);
int encodeAuthRequest(ProtocolBuffer *out, const char *token);

/* Response encoders (0 on success, -1 on error) */
int encodeProduceResponse(ProtocolBuffer *out, int64_t offset, int32_t error_code, const char *error_message);
int encodeFetchResponse(ProtocolBuffer *out, const FetchMessage *messages, uint32_t count, int32_t error_code, const char *error_message);
int encodeMetadataResponse(ProtocolBuffer *out, const BrokerMetadata *brokers, uint32_t broker_count,
                           const TopicMetadata *topics, uint32_t topic_count,
                           int32_t error_code, const char *error_message);
int encodeStatusResponse(ProtocolBuffer *out, SkMsgType type, int32_t error_code, const char *error_message);
int encodeApiVersionsResponse(ProtocolBuffer *out, uint16_t min_version, uint16_t max_version, uint8_t auth_required);
int encodeJoinGroupResponse(ProtocolBuffer *out, const int32_t *partitions, uint32_t count, int32_t error_code, const char *error_message);
int encodeFetchOffsetResponse(ProtocolBuffer *out, int64_t offset, int32_t error_code, const char *error_message);
int encodeErrorResponse(ProtocolBuffer *out, int32_t error_code, const char *error_message);

/* Response decoders */
ProduceResult decodeProduceResponse(ProtocolBuffer *b);
FetchResult decodeFetchResponse(ProtocolBuffer *b);
MetadataResult decodeMetadataResponse(ProtocolBuffer *b);
StatusResult decodeStatusResponse(ProtocolBuffer *b, SkMsgType expected_type);
JoinGroupResult decodeJoinGroupResponse(ProtocolBuffer *b);
FetchOffsetResult decodeFetchOffsetResponse(ProtocolBuffer *b);

/* Frame transport: [4-byte big-endian length][payload] */
int proto_send_frame(sk_socket_t sock, const ProtocolBuffer *b);
int proto_recv_frame(sk_socket_t sock, ProtocolBuffer *out);
int sendErrorResponse(sk_socket_t sock, const char *error_message);

/* Cleanup */
void freeProduceResult(ProduceResult *r);
void freeFetchResult(FetchResult *r);
void freeMetadataResult(MetadataResult *r);
void freeStatusResult(StatusResult *r);
void freeJoinGroupResult(JoinGroupResult *r);
void freeFetchOffsetResult(FetchOffsetResult *r);

#endif /* SIDKAFKA_PROTOCOL_H */
