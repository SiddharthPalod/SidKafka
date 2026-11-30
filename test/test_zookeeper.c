#include "zookeeper.h"
#include "zk_client.h"
#include "test_framework.h"

#include <string.h>

typedef struct {
    volatile int node_events;
    volatile ZkEventType last_evt;
    volatile int children_events;
    volatile size_t last_child_count;
} WatchCounter;

static void on_node_watch(ZkEventType evt, const char *path, void *ctx) {
    (void)path;
    WatchCounter *wc = (WatchCounter *)ctx;
    wc->last_evt = evt;
    wc->node_events++;
}

static void on_children_watch(const char *path, char **children, size_t count, void *ctx) {
    (void)path;
    (void)children;
    WatchCounter *wc = (WatchCounter *)ctx;
    wc->last_child_count = count;
    wc->children_events++;
}

static void test_znode_crud_and_ephemeral_cleanup(void) {
    ZkServer *srv = zk_server_create("127.0.0.1", 0);
    ASSERT_TRUE(srv != NULL);
    ASSERT_EQ(zk_server_start(srv), 0);
    uint16_t port = zk_server_port(srv);
    ASSERT_TRUE(port > 0);

    ZkClient *c1 = zk_client_create("127.0.0.1", port);
    ZkClient *c2 = zk_client_create("127.0.0.1", port);
    ASSERT_EQ(zk_client_connect(c1), 0);
    ASSERT_EQ(zk_client_connect(c2), 0);

    ASSERT_EQ(zk_create_persistent(c1, "/topics/orders", "partitions=3;replication=2"), 0);
    char *data = NULL;
    ASSERT_EQ(zk_get_data(c2, "/topics/orders", &data), 0);
    ASSERT_STR_EQ(data, "partitions=3;replication=2");
    free(data);

    /* Ephemeral contention: only one client can claim /controller */
    ASSERT_EQ(zk_create_ephemeral(c1, "/controller", "1"), 0);
    ASSERT_TRUE(zk_create_ephemeral(c2, "/controller", "2") != 0);

    /* Watch /controller from c2 */
    WatchCounter wc = {0};
    ASSERT_EQ(zk_watch_node(c2, "/controller", on_node_watch, &wc), 0);

    /* Disconnect c1 -> ephemeral /controller disappears and c2 watch fires */
    zk_client_close(c1);
    for (int i = 0; i < 40 && wc.node_events == 0; ++i) sk_sleep_ms(25);
    ASSERT_TRUE(wc.node_events >= 1);
    ASSERT_EQ(wc.last_evt, ZK_EVT_NODE_DELETED);
    ASSERT_EQ(zk_exists(c2, "/controller"), 0);

    /* c2 can now claim /controller */
    ASSERT_EQ(zk_create_ephemeral(c2, "/controller", "2"), 0);

    zk_client_destroy(c1);
    zk_client_destroy(c2);
    zk_server_destroy(srv);
}

static void test_children_watch(void) {
    ZkServer *srv = zk_server_create("127.0.0.1", 0);
    ASSERT_EQ(zk_server_start(srv), 0);
    uint16_t port = zk_server_port(srv);

    ZkClient *watcher = zk_client_create("127.0.0.1", port);
    ZkClient *worker = zk_client_create("127.0.0.1", port);
    ASSERT_EQ(zk_client_connect(watcher), 0);
    ASSERT_EQ(zk_client_connect(worker), 0);

    WatchCounter wc = {0};
    ASSERT_EQ(zk_watch_children(watcher, "/brokers/ids", on_children_watch, &wc), 0);

    ASSERT_EQ(zk_create_ephemeral(worker, "/brokers/ids/1", "127.0.0.1:9092"), 0);
    for (int i = 0; i < 40 && wc.children_events == 0; ++i) sk_sleep_ms(25);
    ASSERT_TRUE(wc.children_events >= 1);
    ASSERT_EQ(wc.last_child_count, 1);

    zk_client_close(worker);
    for (int i = 0; i < 40 && wc.children_events < 2; ++i) sk_sleep_ms(25);
    ASSERT_TRUE(wc.children_events >= 2);
    ASSERT_EQ(wc.last_child_count, 0);

    zk_client_destroy(watcher);
    zk_client_destroy(worker);
    zk_server_destroy(srv);
}

static void test_dynamic_reconfiguration(void) {
    ZkServer *srv = zk_server_create("127.0.0.1", 0);
    ASSERT_EQ(zk_server_start(srv), 0);
    uint16_t port = zk_server_port(srv);

    ZkClient *c = zk_client_create("127.0.0.1", port);
    ASSERT_EQ(zk_client_connect(c), 0);

    WatchCounter wc = {0};
    ASSERT_EQ(zk_watch_node(c, "/zookeeper/config", on_node_watch, &wc), 0);

    const char *new_cfg = "server.1=127.0.0.1:2181:participant;server.2=127.0.0.1:2182:participant;server.3=127.0.0.1:2183:participant";
    ASSERT_EQ(zk_reconfig(c, new_cfg), 0);

    for (int i = 0; i < 40 && wc.node_events == 0; ++i) sk_sleep_ms(25);
    ASSERT_TRUE(wc.node_events >= 1);

    char *actual = NULL;
    ASSERT_EQ(zk_get_config(c, &actual), 0);
    ASSERT_STR_EQ(actual, new_cfg);
    free(actual);

    zk_client_destroy(c);
    zk_server_destroy(srv);
}

static void test_container_and_ttl_znodes(void) {
    ZkServer *srv = zk_server_create("127.0.0.1", 0);
    ASSERT_EQ(zk_server_start(srv), 0);
    uint16_t port = zk_server_port(srv);

    ZkClient *c1 = zk_client_create("127.0.0.1", port);
    ZkClient *c2 = zk_client_create("127.0.0.1", port);
    ASSERT_EQ(zk_client_connect(c1), 0);
    ASSERT_EQ(zk_client_connect(c2), 0);

    /* Container znode: auto-deleted when last ephemeral child disappears */
    ASSERT_EQ(zk_create_container(c1, "/locks", "queue"), 0);
    ASSERT_EQ(zk_create_ephemeral(c2, "/locks/lock-1", "owner-2"), 0);
    ASSERT_EQ(zk_exists(c1, "/locks"), 1);

    zk_client_close(c2);
    for (int i = 0; i < 40 && zk_exists(c1, "/locks") != 0; ++i) sk_sleep_ms(25);
    ASSERT_EQ(zk_exists(c1, "/locks"), 0);

    /* TTL znode: refreshed on SET, then expires when idle */
    ASSERT_EQ(zk_create_ttl(c1, "/ttl_item", "v1", 120), 0);
    sk_sleep_ms(70);
    ASSERT_EQ(zk_set_data(c1, "/ttl_item", "v2"), 0);
    ASSERT_EQ(zk_exists(c1, "/ttl_item"), 1);

    for (int i = 0; i < 30 && zk_exists(c1, "/ttl_item") != 0; ++i) sk_sleep_ms(25);
    ASSERT_EQ(zk_exists(c1, "/ttl_item"), 0);

    zk_client_destroy(c1);
    zk_client_destroy(c2);
    zk_server_destroy(srv);
}

static void test_persistent_and_recursive_watches(void) {
    ZkServer *srv = zk_server_create("127.0.0.1", 0);
    ASSERT_EQ(zk_server_start(srv), 0);
    uint16_t port = zk_server_port(srv);

    ZkClient *watcher = zk_client_create("127.0.0.1", port);
    ZkClient *writer = zk_client_create("127.0.0.1", port);
    ASSERT_EQ(zk_client_connect(watcher), 0);
    ASSERT_EQ(zk_client_connect(writer), 0);

    WatchCounter wc = {0};
    ASSERT_EQ(zk_add_watch(watcher, "/services", ZK_WATCH_PERSISTENT_RECURSIVE, on_node_watch, &wc), 0);

    ASSERT_EQ(zk_create_persistent(writer, "/services", "root"), 0);
    ASSERT_EQ(zk_create_persistent(writer, "/services/api", "v1"), 0);
    ASSERT_EQ(zk_create_persistent(writer, "/services/api/node1", "10.0.0.1"), 0);
    ASSERT_EQ(zk_set_data(writer, "/services/api/node1", "10.0.0.2"), 0);
    ASSERT_EQ(zk_delete_node(writer, "/services/api/node1"), 0);

    for (int i = 0; i < 40 && wc.node_events < 5; ++i) sk_sleep_ms(25);
    ASSERT_EQ(wc.node_events, 5);

    ASSERT_EQ(zk_remove_watch(watcher, "/services"), 0);
    ASSERT_EQ(zk_set_data(writer, "/services/api", "v2"), 0);
    sk_sleep_ms(60);
    ASSERT_EQ(wc.node_events, 5);

    zk_client_destroy(watcher);
    zk_client_destroy(writer);
    zk_server_destroy(srv);
}

static void test_local_session_and_ping(void) {
    ZkServer *srv = zk_server_create("127.0.0.1", 0);
    ASSERT_EQ(zk_server_start(srv), 0);
    uint16_t port = zk_server_port(srv);

    ZkClient *local = zk_client_create_local("127.0.0.1", port);
    ASSERT_EQ(zk_client_is_local_session(local), 1);
    ASSERT_EQ(zk_client_connect(local), 0);
    ASSERT_EQ(zk_ping(local), 0);

    char *cfg = NULL;
    ASSERT_EQ(zk_get_config(local, &cfg), 0);
    ASSERT_TRUE(cfg != NULL && strlen(cfg) > 0);
    free(cfg);

    zk_client_destroy(local);
    zk_server_destroy(srv);
}

static void test_wal_persistence_and_recovery(void) {
    const char *wal_path = "test_zk_recovery.wal";
    remove(wal_path);

    /* Phase 1: write persistent, reconfig, set, delete, and ephemeral nodes */
    ZkServer *srv1 = zk_server_create("127.0.0.1", 0);
    ASSERT_EQ(zk_server_set_wal(srv1, wal_path), 0);
    ASSERT_EQ(zk_server_start(srv1), 0);

    ZkClient *c1 = zk_client_create("127.0.0.1", zk_server_port(srv1));
    ASSERT_EQ(zk_client_connect(c1), 0);
    ASSERT_EQ(zk_create_persistent(c1, "/topics/wal-topic", "p=3"), 0);
    ASSERT_EQ(zk_set_data(c1, "/topics/wal-topic", "p=6"), 0);
    ASSERT_EQ(zk_create_persistent(c1, "/topics/temp", "del"), 0);
    ASSERT_EQ(zk_delete_node(c1, "/topics/temp"), 0);
    ASSERT_EQ(zk_create_ephemeral(c1, "/brokers/ids/99", "ephemeral"), 0);
    ASSERT_EQ(zk_reconfig(c1, "server.1=127.0.0.1:2181:participant;server.2=127.0.0.1:2182:participant"), 0);

    zk_client_destroy(c1);
    zk_server_destroy(srv1);

    /* Phase 2: restart a brand-new ZkServer from the same WAL file */
    ZkServer *srv2 = zk_server_create("127.0.0.1", 0);
    ASSERT_EQ(zk_server_set_wal(srv2, wal_path), 0);
    ASSERT_EQ(zk_server_start(srv2), 0);

    ZkClient *c2 = zk_client_create("127.0.0.1", zk_server_port(srv2));
    ASSERT_EQ(zk_client_connect(c2), 0);

    char *val = NULL;
    ASSERT_EQ(zk_get_data(c2, "/topics/wal-topic", &val), 0);
    ASSERT_STR_EQ(val, "p=6");
    free(val);

    ASSERT_EQ(zk_exists(c2, "/topics/temp"), 0);
    ASSERT_EQ(zk_exists(c2, "/brokers/ids/99"), 0); /* Ephemeral must NOT survive restart */

    char *cfg = NULL;
    ASSERT_EQ(zk_get_config(c2, &cfg), 0);
    ASSERT_STR_EQ(cfg, "server.1=127.0.0.1:2181:participant;server.2=127.0.0.1:2182:participant");
    free(cfg);

    /* Test pipelined batch GET */
    const char *bpaths[2] = {"/topics/wal-topic", "/zookeeper/config"};
    char *bvals[2] = {NULL, NULL};
    ASSERT_EQ(zk_get_data_batch(c2, bpaths, bvals, 2), 0);
    ASSERT_STR_EQ(bvals[0], "p=6");
    ASSERT_STR_EQ(bvals[1], "server.1=127.0.0.1:2181:participant;server.2=127.0.0.1:2182:participant");
    free(bvals[0]);
    free(bvals[1]);

    zk_client_destroy(c2);
    zk_server_destroy(srv2);
    remove(wal_path);
}

int main(void) {
    sk_net_init();
    RUN_TEST(test_znode_crud_and_ephemeral_cleanup);
    RUN_TEST(test_children_watch);
    RUN_TEST(test_dynamic_reconfiguration);
    RUN_TEST(test_container_and_ttl_znodes);
    RUN_TEST(test_persistent_and_recursive_watches);
    RUN_TEST(test_local_session_and_ping);
    RUN_TEST(test_wal_persistence_and_recovery);
    sk_net_cleanup();
    TEST_SUMMARY();
}
