#ifndef SIDKAFKA_CLIENT_H
#define SIDKAFKA_CLIENT_H

#include "platform.h"
#include "protocol.h"
#include <stddef.h>
#include <stdint.h>

typedef struct SimpleKafkaClient SimpleKafkaClient;
typedef struct SimpleKafkaProducer SimpleKafkaProducer;
typedef struct SimpleKafkaConsumer SimpleKafkaConsumer;
typedef struct SimpleKafkaGroupConsumer SimpleKafkaGroupConsumer;

typedef void (*SkMessageHandler)(const uint8_t *data, uint32_t length, int64_t offset, void *ctx);

/* Core client */
SimpleKafkaClient *kafka_client_create(const char *bootstrap_host, uint16_t bootstrap_port);
void kafka_client_destroy(SimpleKafkaClient *c);
int kafka_client_initialize(SimpleKafkaClient *c);
int kafka_client_refresh_metadata(SimpleKafkaClient *c);
int kafka_client_create_topic(SimpleKafkaClient *c, const char *topic, int32_t partitions, int16_t replication_factor);
int kafka_client_partition_count(SimpleKafkaClient *c, const char *topic);
void kafka_client_print_metadata(SimpleKafkaClient *c);
int64_t kafka_client_send(SimpleKafkaClient *c, const char *topic, int32_t partition,
                          const uint8_t *message, uint32_t length);
int64_t kafka_client_send_batch(SimpleKafkaClient *c, const char *topic, int32_t partition,
                                const uint8_t *const *messages, const uint32_t *lengths, uint32_t count);
FetchResult kafka_client_fetch(SimpleKafkaClient *c, const char *topic, int32_t partition,
                               int64_t offset, int32_t max_bytes);

/* Consumer Group RPCs */
JoinGroupResult kafka_client_join_group(SimpleKafkaClient *c, const char *group_id,
                                        const char *member_id, const char *topic);
int kafka_client_leave_group(SimpleKafkaClient *c, const char *group_id, const char *member_id);
int kafka_client_commit_offset(SimpleKafkaClient *c, const char *group_id, const char *topic,
                               int32_t partition, int64_t offset);
int64_t kafka_client_fetch_offset(SimpleKafkaClient *c, const char *group_id, const char *topic,
                                  int32_t partition);

/* Producer API */
SimpleKafkaProducer *kafka_producer_create(const char *bootstrap_host, uint16_t bootstrap_port, const char *topic);
void kafka_producer_destroy(SimpleKafkaProducer *p);
int kafka_producer_initialize(SimpleKafkaProducer *p);
int64_t kafka_producer_send(SimpleKafkaProducer *p, const char *message);
int64_t kafka_producer_send_partition(SimpleKafkaProducer *p, const char *message, int32_t partition);

/* Consumer API */
SimpleKafkaConsumer *kafka_consumer_create(const char *bootstrap_host, uint16_t bootstrap_port,
                                           const char *topic, int32_t partition);
void kafka_consumer_destroy(SimpleKafkaConsumer *c);
int kafka_consumer_initialize(SimpleKafkaConsumer *c);
FetchResult kafka_consumer_poll(SimpleKafkaConsumer *c, int32_t max_bytes);
void kafka_consumer_seek(SimpleKafkaConsumer *c, int64_t offset);
int64_t kafka_consumer_current_offset(const SimpleKafkaConsumer *c);
int kafka_consumer_start(SimpleKafkaConsumer *c, SkMessageHandler handler, void *ctx);
void kafka_consumer_stop(SimpleKafkaConsumer *c);

/* Consumer Group API (auto partition assignment + committed offsets) */
SimpleKafkaGroupConsumer *kafka_group_consumer_create(const char *bootstrap_host, uint16_t bootstrap_port,
                                                      const char *group_id, const char *member_id,
                                                      const char *topic);
void kafka_group_consumer_destroy(SimpleKafkaGroupConsumer *gc);
int kafka_group_consumer_join(SimpleKafkaGroupConsumer *gc);
FetchResult kafka_group_consumer_poll(SimpleKafkaGroupConsumer *gc, int32_t max_bytes);
int kafka_group_consumer_commit(SimpleKafkaGroupConsumer *gc);
size_t kafka_group_consumer_assigned_count(const SimpleKafkaGroupConsumer *gc);
const int32_t *kafka_group_consumer_assigned_partitions(const SimpleKafkaGroupConsumer *gc);

#endif /* SIDKAFKA_CLIENT_H */
