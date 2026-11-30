#ifndef SIDKAFKA_BROKER_INFO_H
#define SIDKAFKA_BROKER_INFO_H

#include <stdint.h>

typedef struct {
    int32_t id;
    char host[128];
    uint16_t port;
} BrokerInfo;

BrokerInfo broker_info_create(int32_t id, const char *host, uint16_t port);
int32_t broker_info_get_id(const BrokerInfo *info);
const char *broker_info_get_host(const BrokerInfo *info);
uint16_t broker_info_get_port(const BrokerInfo *info);
int broker_info_equals(const BrokerInfo *left, const BrokerInfo *right);
int32_t broker_info_hash_code(const BrokerInfo *info);

#endif /* SIDKAFKA_BROKER_INFO_H */
