#include "protocol.h"
#include "test_framework.h"

#include <string.h>

static void test_sbo_small_produce_roundtrip(void) {
    const uint8_t payload[] = "hello-sidkafka";
    ProtocolBuffer req;
    ASSERT_EQ(encodeProduceRequest(&req, "events", 2, payload, (uint32_t)(sizeof(payload) - 1)), 0);
    ASSERT_TRUE(proto_buf_cdata(&req) != NULL);
    ASSERT_EQ(req.heap_owned, 0); /* Small Buffer Optimization: no malloc */

    uint8_t type = 0;
    uint32_t part = 0, len = 0;
    ASSERT_TRUE(proto_get_u8(&req, &type));
    ASSERT_EQ(type, SK_MSG_PRODUCE);
    char *topic = proto_get_string(&req);
    ASSERT_STR_EQ(topic, "events");
    ASSERT_TRUE(proto_get_u32(&req, &part));
    ASSERT_EQ(part, 2);
    ASSERT_TRUE(proto_get_u32(&req, &len));
    ASSERT_EQ(len, sizeof(payload) - 1);
    uint8_t out[64] = {0};
    ASSERT_TRUE(proto_get_bytes(&req, out, len));
    ASSERT_EQ(memcmp(out, payload, len), 0);

    free(topic);
    freeProtocolBuffer(&req);
}

static void test_heap_growth_large_payload(void) {
    uint8_t big[2048];
    for (size_t i = 0; i < sizeof(big); ++i) big[i] = (uint8_t)(i & 0xFF);

    ProtocolBuffer req;
    ASSERT_EQ(encodeProduceRequest(&req, "large-topic", 0, big, sizeof(big)), 0);
    ASSERT_TRUE(req.data != NULL);
    ASSERT_EQ(req.heap_owned, 1); /* Exceeds 512B inline buffer -> heap */

    uint8_t type = 0;
    ASSERT_TRUE(proto_get_u8(&req, &type));
    ASSERT_EQ(type, SK_MSG_PRODUCE);
    char *topic = proto_get_string(&req);
    ASSERT_STR_EQ(topic, "large-topic");
    uint32_t part = 99, len = 0;
    ASSERT_TRUE(proto_get_u32(&req, &part));
    ASSERT_EQ(part, 0);
    ASSERT_TRUE(proto_get_u32(&req, &len));
    ASSERT_EQ(len, sizeof(big));

    uint8_t out[2048];
    ASSERT_TRUE(proto_get_bytes(&req, out, len));
    ASSERT_EQ(memcmp(out, big, sizeof(big)), 0);

    free(topic);
    freeProtocolBuffer(&req);
}

static void test_fetch_and_metadata_responses(void) {
    FetchMessage msgs[2];
    msgs[0].offset = 10;
    msgs[0].data = (uint8_t *)"alpha";
    msgs[0].length = 5;
    msgs[1].offset = 11;
    msgs[1].data = (uint8_t *)"beta-msg";
    msgs[1].length = 8;

    ProtocolBuffer fbuf;
    ASSERT_EQ(encodeFetchResponse(&fbuf, msgs, 2, 0, ""), 0);
    ASSERT_TRUE(proto_buf_cdata(&fbuf) != NULL);
    FetchResult fr = decodeFetchResponse(&fbuf);
    ASSERT_EQ(fr.error_code, 0);
    ASSERT_EQ(fr.message_count, 2);
    ASSERT_EQ(fr.messages[0].offset, 10);
    ASSERT_EQ(fr.messages[0].length, 5);
    ASSERT_EQ(memcmp(fr.messages[0].data, "alpha", 5), 0);
    ASSERT_EQ(fr.messages[1].offset, 11);
    ASSERT_EQ(fr.messages[1].length, 8);
    ASSERT_EQ(memcmp(fr.messages[1].data, "beta-msg", 8), 0);
    freeFetchResult(&fr);
    freeProtocolBuffer(&fbuf);

    BrokerMetadata bm[2] = {
        {1, "127.0.0.1", 9092},
        {2, "127.0.0.1", 9093}
    };
    int32_t reps[2] = {1, 2};
    PartitionMetadata pm[1] = {
        {0, 1, reps, 2}
    };
    TopicMetadata tm[1] = {
        {"orders", pm, 1}
    };
    ProtocolBuffer mbuf;
    ASSERT_EQ(encodeMetadataResponse(&mbuf, bm, 2, tm, 1, 0, ""), 0);
    MetadataResult mr = decodeMetadataResponse(&mbuf);
    ASSERT_EQ(mr.error_code, 0);
    ASSERT_EQ(mr.broker_count, 2);
    ASSERT_EQ(mr.brokers[0].id, 1);
    ASSERT_EQ(mr.brokers[1].port, 9093);
    ASSERT_EQ(mr.topic_count, 1);
    ASSERT_STR_EQ(mr.topics[0].name, "orders");
    ASSERT_EQ(mr.topics[0].partition_count, 1);
    ASSERT_EQ(mr.topics[0].partitions[0].leader_id, 1);
    ASSERT_EQ(mr.topics[0].partitions[0].replica_count, 2);
    freeMetadataResult(&mr);
    freeProtocolBuffer(&mbuf);
}

static void test_truncated_buffer_safety(void) {
    uint8_t bad[4] = {SK_MSG_FETCH_RESPONSE, 0, 0, 0};
    ProtocolBuffer view;
    proto_buf_init_view(&view, bad, sizeof(bad));
    FetchResult fr = decodeFetchResponse(&view);
    ASSERT_TRUE(fr.error_code != 0);
    freeFetchResult(&fr);

    ProtocolBuffer pview;
    uint8_t bad_p[3] = {SK_MSG_PRODUCE_RESPONSE, 0, 1};
    proto_buf_init_view(&pview, bad_p, sizeof(bad_p));
    ProduceResult pr = decodeProduceResponse(&pview);
    ASSERT_TRUE(pr.error_code != 0);
    freeProduceResult(&pr);
}

int main(void) {
    RUN_TEST(test_sbo_small_produce_roundtrip);
    RUN_TEST(test_heap_growth_large_payload);
    RUN_TEST(test_fetch_and_metadata_responses);
    RUN_TEST(test_truncated_buffer_safety);
    TEST_SUMMARY();
}
