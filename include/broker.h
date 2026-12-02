#ifndef SIDKAFKA_BROKER_H
#define SIDKAFKA_BROKER_H

#include "broker_info.h"
#include "kraft.h"
#include "metrics.h"
#include "partition.h"
#include "protocol.h"
#include "zk_client.h"

typedef struct SimpleKafkaBroker SimpleKafkaBroker;

typedef enum {
    BROKER_MODE_ZOOKEEPER = 0,
    BROKER_MODE_KRAFT = 1
} BrokerMetadataMode;

typedef struct {
    int32_t broker_id;
    char host[128];
    char advertise_host[128];
    uint16_t port;
    BrokerMetadataMode mode;
    char zk_host[128];
    uint16_t zk_port;
    KRaftPeer kraft_peers[32];
    size_t kraft_peer_count;
    char data_dir[512];
    char auth_token[128];
    PartitionConfig partition_config;
} BrokerConfig;

BrokerConfig broker_default_config(int32_t broker_id, const char *host, uint16_t port,
                                   const char *zk_host, uint16_t zk_port, const char *data_dir);
BrokerConfig broker_kraft_config(int32_t broker_id, const char *host, uint16_t port,
                                 const KRaftPeer *peers, size_t peer_count, const char *data_dir);

SimpleKafkaBroker *broker_create(const BrokerConfig *cfg);
int broker_bind(SimpleKafkaBroker *b);
void broker_set_kraft_peers(SimpleKafkaBroker *b, const KRaftPeer *peers, size_t count);
int broker_start(SimpleKafkaBroker *b);
void broker_stop(SimpleKafkaBroker *b);
void broker_destroy(SimpleKafkaBroker *b);

int32_t broker_id(const SimpleKafkaBroker *b);
uint16_t broker_port(const SimpleKafkaBroker *b);
int broker_is_controller(const SimpleKafkaBroker *b);
int broker_is_running(const SimpleKafkaBroker *b);
size_t broker_known_broker_count(SimpleKafkaBroker *b);
int broker_get_partition_leader(SimpleKafkaBroker *b, const char *topic, int32_t partition_id);
BrokerMetricsSnapshot broker_get_metrics(SimpleKafkaBroker *b);

#endif /* SIDKAFKA_BROKER_H */
