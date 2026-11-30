#include "broker.h"
#include "client.h"
#include "zookeeper.h"
#include "test_framework.h"

#include <stdio.h>
#include <string.h>

typedef struct {
    volatile int count;
    int64_t last_offset;
    char last_msg[128];
} AsyncCtx;

static void on_async_msg(const uint8_t *data, uint32_t length, int64_t offset, void *ctx) {
    AsyncCtx *ac = (AsyncCtx *)ctx;
    size_t n = length < sizeof(ac->last_msg) - 1 ? length : sizeof(ac->last_msg) - 1;
    memcpy(ac->last_msg, data, n);
    ac->last_msg[n] = '\0';
    ac->last_offset = offset;
    ac->count++;
}

static int count_controllers(SimpleKafkaBroker **brokers, int n) {
    int c = 0;
    for (int i = 0; i < n; ++i) {
        if (brokers[i] && broker_is_running(brokers[i]) && broker_is_controller(brokers[i])) c++;
    }
    return c;
}

static int find_controller_idx(SimpleKafkaBroker **brokers, int n) {
    for (int i = 0; i < n; ++i) {
        if (brokers[i] && broker_is_running(brokers[i]) && broker_is_controller(brokers[i])) return i;
    }
    return -1;
}

static void test_cluster_partitioning_replication_and_failover(void) {
    const char *data_root = "test_cluster_data";
    sk_remove_tree(data_root);

    ZkServer *zk = zk_server_create("127.0.0.1", 0);
    ASSERT_TRUE(zk != NULL);
    ASSERT_EQ(zk_server_start(zk), 0);
    uint16_t zk_port = zk_server_port(zk);

    SimpleKafkaBroker *brokers[3] = {NULL, NULL, NULL};
    for (int i = 0; i < 3; ++i) {
        char dir[128];
        snprintf(dir, sizeof(dir), "%s/broker-%d", data_root, i + 1);
        BrokerConfig cfg = broker_default_config(i + 1, "127.0.0.1", 0, "127.0.0.1", zk_port, dir);
        cfg.partition_config.fsync_on_append = 0;
        brokers[i] = broker_create(&cfg);
        ASSERT_TRUE(brokers[i] != NULL);
        ASSERT_EQ(broker_start(brokers[i]), 0);
    }

    /* Wait for all 3 brokers to discover each other */
    for (int t = 0; t < 40; ++t) {
        if (broker_known_broker_count(brokers[0]) == 3) break;
        sk_sleep_ms(25);
    }
    ASSERT_EQ(broker_known_broker_count(brokers[0]), 3);
    ASSERT_EQ(count_controllers(brokers, 3), 1);

    /* Create topic via a non-controller broker to test forwarding to controller */
    int ctrl_idx = find_controller_idx(brokers, 3);
    int non_ctrl_idx = (ctrl_idx + 1) % 3;
    SimpleKafkaClient *client = kafka_client_create("127.0.0.1", broker_port(brokers[non_ctrl_idx]));
    ASSERT_EQ(kafka_client_initialize(client), 0);
    ASSERT_EQ(kafka_client_create_topic(client, "orders", 6, 2), 0);
    ASSERT_EQ(kafka_client_partition_count(client, "orders"), 6);

    /* Produce messages to partition 0 and verify */
    int64_t off0 = kafka_client_send(client, "orders", 0, (const uint8_t *)"msg-0", 5);
    int64_t off1 = kafka_client_send(client, "orders", 0, (const uint8_t *)"msg-1", 5);
    ASSERT_EQ(off0, 0);
    ASSERT_EQ(off1, 1);

    /* Fetch from partition 0 */
    FetchResult fr = kafka_client_fetch(client, "orders", 0, 0, 65536);
    ASSERT_EQ(fr.error_code, 0);
    ASSERT_EQ(fr.message_count, 2);
    ASSERT_EQ(memcmp(fr.messages[0].data, "msg-0", 5), 0);
    ASSERT_EQ(memcmp(fr.messages[1].data, "msg-1", 5), 0);
    freeFetchResult(&fr);

    /* Test Controller Failover: stop current controller and verify new controller elected */
    broker_stop(brokers[ctrl_idx]);
    for (int t = 0; t < 60 && count_controllers(brokers, 3) != 1; ++t) sk_sleep_ms(25);
    ASSERT_EQ(count_controllers(brokers, 3), 1);
    int new_ctrl_idx = find_controller_idx(brokers, 3);
    ASSERT_TRUE(new_ctrl_idx != -1 && new_ctrl_idx != ctrl_idx);

    /* Also test Partition Leader Failover: if partition 0's leader was ctrl_idx,
       a surviving replica must now be leader and still hold replicated msg-0, msg-1! */
    for (int t = 0; t < 40; ++t) {
        int lid = broker_get_partition_leader(brokers[new_ctrl_idx], "orders", 0);
        if (lid != broker_id(brokers[ctrl_idx])) break;
        sk_sleep_ms(25);
    }
    int new_leader = broker_get_partition_leader(brokers[new_ctrl_idx], "orders", 0);
    ASSERT_TRUE(new_leader != broker_id(brokers[ctrl_idx]));

    /* Refresh client metadata and fetch previously replicated messages + produce new one */
    ASSERT_EQ(kafka_client_refresh_metadata(client), 0);
    FetchResult fr2 = kafka_client_fetch(client, "orders", 0, 0, 65536);
    ASSERT_EQ(fr2.error_code, 0);
    ASSERT_EQ(fr2.message_count, 2);
    freeFetchResult(&fr2);

    int64_t off2 = kafka_client_send(client, "orders", 0, (const uint8_t *)"msg-2-after-failover", 20);
    ASSERT_EQ(off2, 2);

    kafka_client_destroy(client);
    for (int i = 0; i < 3; ++i) broker_destroy(brokers[i]);
    zk_server_destroy(zk);
    sk_remove_tree(data_root);
}

static void test_producer_and_consumer_apis(void) {
    const char *data_root = "test_prod_cons_data";
    sk_remove_tree(data_root);

    ZkServer *zk = zk_server_create("127.0.0.1", 0);
    ASSERT_EQ(zk_server_start(zk), 0);
    uint16_t zk_port = zk_server_port(zk);

    BrokerConfig cfg = broker_default_config(1, "127.0.0.1", 0, "127.0.0.1", zk_port, data_root);
    cfg.partition_config.fsync_on_append = 0;
    SimpleKafkaBroker *broker = broker_create(&cfg);
    ASSERT_EQ(broker_start(broker), 0);
    uint16_t bport = broker_port(broker);

    SimpleKafkaClient *admin = kafka_client_create("127.0.0.1", bport);
    ASSERT_EQ(kafka_client_initialize(admin), 0);
    ASSERT_EQ(kafka_client_create_topic(admin, "stream", 2, 1), 0);
    kafka_client_destroy(admin);

    SimpleKafkaProducer *prod = kafka_producer_create("127.0.0.1", bport, "stream");
    ASSERT_EQ(kafka_producer_initialize(prod), 0);
    ASSERT_EQ(kafka_producer_send_partition(prod, "p0-a", 0), 0);
    ASSERT_EQ(kafka_producer_send_partition(prod, "p0-b", 0), 1);
    ASSERT_EQ(kafka_producer_send(prod, "rr-0"), 2); /* partition 0 */
    ASSERT_EQ(kafka_producer_send(prod, "rr-1"), 0); /* partition 1 */

    SimpleKafkaConsumer *cons = kafka_consumer_create("127.0.0.1", bport, "stream", 0);
    ASSERT_EQ(kafka_consumer_initialize(cons), 0);
    FetchResult r1 = kafka_consumer_poll(cons, 65536);
    ASSERT_EQ(r1.message_count, 3);
    ASSERT_EQ(kafka_consumer_current_offset(cons), 3);
    freeFetchResult(&r1);

    /* Seek back to offset 1 and re-poll */
    kafka_consumer_seek(cons, 1);
    FetchResult r2 = kafka_consumer_poll(cons, 65536);
    ASSERT_EQ(r2.message_count, 2);
    ASSERT_EQ(r2.messages[0].offset, 1);
    freeFetchResult(&r2);

    /* Test async consumer loop */
    AsyncCtx ac = {0};
    ASSERT_EQ(kafka_consumer_start(cons, on_async_msg, &ac), 0);
    ASSERT_EQ(kafka_producer_send_partition(prod, "live-msg", 0), 3);
    for (int t = 0; t < 40 && ac.count == 0; ++t) sk_sleep_ms(25);
    ASSERT_EQ(ac.count, 1);
    ASSERT_EQ(ac.last_offset, 3);
    ASSERT_STR_EQ(ac.last_msg, "live-msg");

    kafka_consumer_stop(cons);
    kafka_consumer_destroy(cons);
    kafka_producer_destroy(prod);
    broker_destroy(broker);
    zk_server_destroy(zk);
    sk_remove_tree(data_root);
}

typedef struct {
    uint16_t bootstrap_port;
    int worker_id;
    int msg_count;
    int failures;
} MultiProdArgs;

static void *multi_prod_worker(void *arg) {
    MultiProdArgs *a = (MultiProdArgs *)arg;
    SimpleKafkaProducer *p = kafka_producer_create("127.0.0.1", a->bootstrap_port, "multi-client-topic");
    if (!p || kafka_producer_initialize(p) != 0) {
        a->failures = a->msg_count;
        kafka_producer_destroy(p);
        return NULL;
    }
    for (int i = 0; i < a->msg_count; ++i) {
        char msg[64];
        snprintf(msg, sizeof(msg), "worker-%d-msg-%d", a->worker_id, i);
        if (kafka_producer_send(p, msg) < 0) a->failures++;
    }
    kafka_producer_destroy(p);
    return NULL;
}

typedef struct {
    uint16_t bootstrap_port;
    int part_a;
    int part_b;
    int consumed;
} MultiConsArgs;

static void *multi_cons_worker(void *arg) {
    MultiConsArgs *a = (MultiConsArgs *)arg;
    int parts[2] = {a->part_a, a->part_b};
    for (int idx = 0; idx < 2; ++idx) {
        SimpleKafkaConsumer *c = kafka_consumer_create("127.0.0.1", a->bootstrap_port, "multi-client-topic", parts[idx]);
        if (!c || kafka_consumer_initialize(c) != 0) {
            kafka_consumer_destroy(c);
            continue;
        }
        FetchResult fr = kafka_consumer_poll(c, 1024 * 1024);
        if (fr.error_code == 0) a->consumed += (int)fr.message_count;
        freeFetchResult(&fr);
        kafka_consumer_destroy(c);
    }
    return NULL;
}

static void test_multi_client_multi_broker_concurrency(void) {
    const char *data_root = "test_multi_cb_data";
    sk_remove_tree(data_root);

    ZkServer *zk = zk_server_create("127.0.0.1", 0);
    ASSERT_EQ(zk_server_start(zk), 0);
    uint16_t zk_port = zk_server_port(zk);

    SimpleKafkaBroker *brokers[3] = {NULL, NULL, NULL};
    for (int i = 0; i < 3; ++i) {
        char dir[128];
        snprintf(dir, sizeof(dir), "%s/broker-%d", data_root, i + 1);
        BrokerConfig cfg = broker_default_config(i + 1, "127.0.0.1", 0, "127.0.0.1", zk_port, dir);
        cfg.partition_config.fsync_on_append = 0;
        brokers[i] = broker_create(&cfg);
        ASSERT_EQ(broker_start(brokers[i]), 0);
    }

    for (int t = 0; t < 40 && broker_known_broker_count(brokers[0]) < 3; ++t) sk_sleep_ms(25);
    ASSERT_EQ(broker_known_broker_count(brokers[0]), 3);

    SimpleKafkaClient *admin = kafka_client_create("127.0.0.1", broker_port(brokers[0]));
    ASSERT_EQ(kafka_client_initialize(admin), 0);
    ASSERT_EQ(kafka_client_create_topic(admin, "multi-client-topic", 6, 2), 0);
    kafka_client_destroy(admin);

    /* 4 concurrent producer clients hitting different bootstrap brokers */
    sk_thread_t pthreads[4];
    MultiProdArgs pargs[4];
    for (int i = 0; i < 4; ++i) {
        pargs[i].bootstrap_port = broker_port(brokers[i % 3]);
        pargs[i].worker_id = i;
        pargs[i].msg_count = 50;
        pargs[i].failures = 0;
        ASSERT_EQ(sk_thread_create(&pthreads[i], multi_prod_worker, &pargs[i]), 0);
    }
    for (int i = 0; i < 4; ++i) {
        sk_thread_join(pthreads[i]);
        ASSERT_EQ(pargs[i].failures, 0);
    }

    /* 3 concurrent consumer clients reading all 6 partitions */
    sk_thread_t cthreads[3];
    MultiConsArgs cargs[3];
    int total_consumed = 0;
    for (int i = 0; i < 3; ++i) {
        cargs[i].bootstrap_port = broker_port(brokers[i]);
        cargs[i].part_a = i * 2;
        cargs[i].part_b = i * 2 + 1;
        cargs[i].consumed = 0;
        ASSERT_EQ(sk_thread_create(&cthreads[i], multi_cons_worker, &cargs[i]), 0);
    }
    for (int i = 0; i < 3; ++i) {
        sk_thread_join(cthreads[i]);
        total_consumed += cargs[i].consumed;
    }
    ASSERT_EQ(total_consumed, 200);

    for (int i = 0; i < 3; ++i) broker_destroy(brokers[i]);
    zk_server_destroy(zk);
    sk_remove_tree(data_root);
}

int main(void) {
    setbuf(stdout, NULL);
    setbuf(stderr, NULL);
    sk_net_init();
    RUN_TEST(test_cluster_partitioning_replication_and_failover);
    RUN_TEST(test_producer_and_consumer_apis);
    RUN_TEST(test_multi_client_multi_broker_concurrency);
    sk_net_cleanup();
    TEST_SUMMARY();
}
