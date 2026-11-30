#ifndef SIDKAFKA_ZOOKEEPER_H
#define SIDKAFKA_ZOOKEEPER_H

#include "platform.h"
#include <stdint.h>

typedef enum {
    ZK_OP_CREATE = 1,
    ZK_OP_CREATE_PATH = 2,
    ZK_OP_EXISTS = 3,
    ZK_OP_GET = 4,
    ZK_OP_SET = 5,
    ZK_OP_DELETE = 6,
    ZK_OP_CHILDREN = 7,
    ZK_OP_ADD_WATCH = 8,
    ZK_OP_REMOVE_WATCH = 9,
    ZK_OP_RECONFIG = 10,
    ZK_OP_PING = 11,
    ZK_OP_RESPONSE = 0x80,
    ZK_OP_EVENT = 0x81
} ZkOpType;

typedef enum {
    ZK_MODE_PERSISTENT = 0,
    ZK_MODE_EPHEMERAL = 1,
    ZK_MODE_CONTAINER = 2,
    ZK_MODE_TTL = 3
} ZkCreateMode;

typedef enum {
    ZK_WATCH_ONESHOT = 0,
    ZK_WATCH_PERSISTENT = 1,
    ZK_WATCH_PERSISTENT_RECURSIVE = 2
} ZkWatchMode;

typedef enum {
    ZK_OK = 0,
    ZK_ERR_NO_NODE = -1,
    ZK_ERR_EXISTS = -2,
    ZK_ERR_NO_PARENT = -3,
    ZK_ERR_INVALID = -4
} ZkStatus;

typedef enum {
    ZK_EVT_NONE = 0,
    ZK_EVT_NODE_CREATED = 1,
    ZK_EVT_NODE_DELETED = 2,
    ZK_EVT_NODE_CHANGED = 3,
    ZK_EVT_CHILDREN_CHANGED = 4
} ZkEventType;

typedef struct ZkServer ZkServer;

ZkServer *zk_server_create(const char *host, uint16_t port);
int zk_server_set_wal(ZkServer *srv, const char *wal_path);
int zk_server_start(ZkServer *srv);
void zk_server_stop(ZkServer *srv);
void zk_server_destroy(ZkServer *srv);
uint16_t zk_server_port(const ZkServer *srv);

#endif /* SIDKAFKA_ZOOKEEPER_H */
