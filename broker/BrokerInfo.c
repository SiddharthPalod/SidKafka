#include "broker_info.h"
#include <string.h>

BrokerInfo broker_info_create(int32_t id, const char *host, uint16_t port) {
    BrokerInfo info;
    memset(&info, 0, sizeof(info));
    info.id = id;
    if (host) {
        strncpy(info.host, host, sizeof(info.host) - 1);
    }
    info.port = port;
    return info;
}

int32_t broker_info_get_id(const BrokerInfo *info) {
    return info != NULL ? info->id : 0;
}

const char *broker_info_get_host(const BrokerInfo *info) {
    return info != NULL ? info->host : NULL;
}

uint16_t broker_info_get_port(const BrokerInfo *info) {
    return info != NULL ? info->port : 0;
}

int broker_info_equals(const BrokerInfo *left, const BrokerInfo *right) {
    return left != NULL && right != NULL && left->id == right->id;
}

int32_t broker_info_hash_code(const BrokerInfo *info) {
    return info != NULL ? info->id : 0;
}
