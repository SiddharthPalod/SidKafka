#ifndef SIDKAFKA_ZK_CLIENT_H
#define SIDKAFKA_ZK_CLIENT_H

#include "zookeeper.h"
#include <stddef.h>
#include <stdint.h>

typedef void (*ZkNodeWatchCb)(ZkEventType evt, const char *path, void *ctx);
typedef void (*ZkChildrenWatchCb)(const char *path, char **children, size_t count, void *ctx);

typedef struct ZkClient ZkClient;

ZkClient *zk_client_create(const char *host, uint16_t port);
ZkClient *zk_client_create_local(const char *host, uint16_t port);
int zk_client_connect(ZkClient *c);
void zk_client_close(ZkClient *c);
void zk_client_destroy(ZkClient *c);
int zk_client_is_connected(const ZkClient *c);
int zk_client_is_local_session(const ZkClient *c);
int zk_ping(ZkClient *c);

int zk_create_path(ZkClient *c, const char *path);
int zk_create_persistent(ZkClient *c, const char *path, const char *data);
int zk_create_ephemeral(ZkClient *c, const char *path, const char *data);
int zk_create_container(ZkClient *c, const char *path, const char *data);
int zk_create_ttl(ZkClient *c, const char *path, const char *data, uint64_t ttl_ms);
int zk_exists(ZkClient *c, const char *path);
int zk_get_data(ZkClient *c, const char *path, char **out_data);
int zk_get_data_batch(ZkClient *c, const char **paths, char **out_values, size_t count);
int zk_set_data(ZkClient *c, const char *path, const char *data);
int zk_delete_node(ZkClient *c, const char *path);
int zk_get_children(ZkClient *c, const char *path, char ***out_children, size_t *out_count);
void zk_free_children(char **children, size_t count);

int zk_watch_node(ZkClient *c, const char *path, ZkNodeWatchCb cb, void *ctx);
int zk_watch_children(ZkClient *c, const char *path, ZkChildrenWatchCb cb, void *ctx);
int zk_add_watch(ZkClient *c, const char *path, ZkWatchMode mode, ZkNodeWatchCb cb, void *ctx);
int zk_remove_watch(ZkClient *c, const char *path);

int zk_reconfig(ZkClient *c, const char *ensemble_config);
int zk_get_config(ZkClient *c, char **out_config);

#endif /* SIDKAFKA_ZK_CLIENT_H */
