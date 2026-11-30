#include "client.h"

#include <stdlib.h>
#include <string.h>

struct SimpleKafkaProducer {
    SimpleKafkaClient *client;
    char topic[128];
    uint32_t rr_counter;
};

SimpleKafkaProducer *kafka_producer_create(const char *bootstrap_host, uint16_t bootstrap_port, const char *topic) {
    if (!topic || !topic[0]) return NULL;
    SimpleKafkaProducer *p = (SimpleKafkaProducer *)calloc(1, sizeof(*p));
    if (!p) return NULL;
    p->client = kafka_client_create(bootstrap_host, bootstrap_port);
    if (!p->client) {
        free(p);
        return NULL;
    }
    strncpy(p->topic, topic, sizeof(p->topic) - 1);
    return p;
}

void kafka_producer_destroy(SimpleKafkaProducer *p) {
    if (!p) return;
    kafka_client_destroy(p->client);
    free(p);
}

int kafka_producer_initialize(SimpleKafkaProducer *p) {
    return p ? kafka_client_initialize(p->client) : -1;
}

int64_t kafka_producer_send(SimpleKafkaProducer *p, const char *message) {
    if (!p || !message) return -1;
    int parts = kafka_client_partition_count(p->client, p->topic);
    if (parts <= 0) return -1;
    int32_t part = (int32_t)(p->rr_counter++ % (uint32_t)parts);
    return kafka_client_send(p->client, p->topic, part, (const uint8_t *)message, (uint32_t)strlen(message));
}

int64_t kafka_producer_send_partition(SimpleKafkaProducer *p, const char *message, int32_t partition) {
    if (!p || !message) return -1;
    return kafka_client_send(p->client, p->topic, partition, (const uint8_t *)message, (uint32_t)strlen(message));
}
