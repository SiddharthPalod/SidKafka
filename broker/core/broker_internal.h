#ifndef SIDKAFKA_BROKER_INTERNAL_H
#define SIDKAFKA_BROKER_INTERNAL_H

#include "broker.h"

#define BROKER_WORKER_THREADS 8
#define BROKER_CONN_QUEUE_CAP 256
#define BROKER_PEER_POOL_CAP 32

typedef struct {
    char host[128];
    uint16_t port;
    sk_socket_t sock;
    sk_mutex_t io_lock;
    int in_use;
} BrokerPeerConn;

typedef struct {
    int32_t id;
    int32_t leader_id;
    int32_t *replica_ids;
    size_t replica_count;
    Partition *local_part; /* Non-NULL if this broker hosts a replica */
} BrokerPartitionEntry;

typedef struct {
    char name[128];
    BrokerPartitionEntry *partitions;
    size_t partition_count;
} BrokerTopic;

typedef struct {
    char member_id[128];
    char topic[128];
} GroupMember;

typedef struct {
    char topic[128];
    int32_t partition;
    int64_t offset;
} GroupOffset;

typedef struct {
    char group_id[128];
    GroupMember members[64];
    size_t member_count;
    GroupOffset *offsets;
    size_t offset_count;
    size_t offset_cap;
} ConsumerGroup;

struct SimpleKafkaBroker {
    BrokerConfig cfg;
    uint16_t bound_port;
    sk_socket_t server_fd;
    ZkClient *zk;
    KRaftNode *kraft;

    volatile int running;
    volatile int is_controller;
    int started;

    sk_mutex_t meta_lock;
    BrokerInfo *cluster_brokers;
    size_t cluster_broker_count;
    BrokerTopic *topics;
    size_t topic_count;
    int32_t controller_id;

    sk_mutex_t group_lock;
    ConsumerGroup *groups;
    size_t group_count;
    size_t group_cap;

    sk_thread_t accept_thread;
    sk_thread_t workers[BROKER_WORKER_THREADS];
    sk_socket_t conn_queue[BROKER_CONN_QUEUE_CAP];
    size_t q_head;
    size_t q_tail;
    size_t q_count;
    sk_mutex_t q_lock;
    sk_cond_t q_not_empty;
    sk_mutex_t peer_lock;
    BrokerPeerConn peer_conns[BROKER_PEER_POOL_CAP];
    BrokerMetrics metrics;
};

/* Shared metadata lookup helpers (SimpleKafkaBroker.c) */
BrokerTopic *bk_find_topic_locked(SimpleKafkaBroker *b, const char *name);
const BrokerInfo *bk_find_broker_locked(const SimpleKafkaBroker *b, int32_t id);
const char *bk_effective_advertise_host(const SimpleKafkaBroker *b);

/* ZooKeeper metadata & controller coordination (BrokerMetaZk.c) */
int bk_parse_partition_state(const char *data, int32_t *out_leader, int32_t **out_replicas, size_t *out_count);
void bk_format_partition_state(char *buf, size_t cap, int32_t leader, const int32_t *reps, size_t count);
void bk_zk_refresh_brokers(SimpleKafkaBroker *b);
void bk_zk_load_topic(SimpleKafkaBroker *b, const char *topic_name);
void bk_zk_load_all_topics(SimpleKafkaBroker *b);
void bk_zk_notify_others(SimpleKafkaBroker *b, const char *topic_name);
void bk_zk_on_brokers_changed(const char *path, char **children, size_t count, void *ctx);
void bk_zk_elect_controller(SimpleKafkaBroker *b);

/* KRaft metadata callbacks (BrokerMetaKraft.c) */
void bk_kraft_on_role_change(KRaftRole role, int32_t leader_id, void *ctx);
void bk_kraft_on_apply(const KRaftLogEntry *entry, void *ctx);

/* Data-plane & metadata RPC handlers (BrokerDataRpc.c) */
void bk_handle_produce(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req, const ProtocolBuffer *raw);
uint32_t bk_handle_produce_batch(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req, const ProtocolBuffer *raw);
void bk_handle_fetch(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req);
void bk_handle_metadata(SimpleKafkaBroker *b, sk_socket_t sock);
void bk_handle_create_topic(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req, const ProtocolBuffer *raw);
void bk_handle_replicate(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req);
void bk_handle_replicate_batch(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req);
void bk_handle_topic_notification(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req);

/* Consumer Group Coordinator (BrokerGroup.c) */
void bk_load_consumer_offsets(SimpleKafkaBroker *b);
void bk_handle_join_group(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req);
void bk_handle_leave_group(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req);
void bk_handle_commit_offset(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req);
void bk_handle_fetch_offset(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req);

#endif /* SIDKAFKA_BROKER_INTERNAL_H */
