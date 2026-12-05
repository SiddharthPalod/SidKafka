#include "broker_internal.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

void bk_kraft_on_role_change(KRaftRole role, int32_t leader_id, void *ctx) {
    SimpleKafkaBroker *b = (SimpleKafkaBroker *)ctx;
    b->is_controller = (role == KRAFT_LEADER) ? 1 : 0;
    sk_mutex_lock(&b->meta_lock);
    b->controller_id = leader_id;
    sk_mutex_unlock(&b->meta_lock);
}

static void apply_topic_create(SimpleKafkaBroker *b, char *payload) {
    char *sep = strchr(payload, '|');
    if (!sep) return;
    *sep = '\0';
    int num_parts = atoi(sep + 1);
    if (num_parts <= 0) return;

    sk_mutex_lock(&b->meta_lock);
    if (!bk_find_topic_locked(b, payload)) {
        BrokerTopic *arr = (BrokerTopic *)realloc(b->topics, (b->topic_count + 1) * sizeof(*arr));
        if (arr) {
            b->topics = arr;
            BrokerTopic *t = &b->topics[b->topic_count++];
            memset(t, 0, sizeof(*t));
            strncpy(t->name, payload, sizeof(t->name) - 1);
            t->partitions = (BrokerPartitionEntry *)calloc((size_t)num_parts, sizeof(BrokerPartitionEntry));
            if (t->partitions) {
                t->partition_count = (size_t)num_parts;
                for (int i = 0; i < num_parts; ++i) t->partitions[i].id = i;
            } else {
                b->topic_count--;
            }
        }
    }
    sk_mutex_unlock(&b->meta_lock);
}

static void apply_part_state(SimpleKafkaBroker *b, char *topic) {
    char *s1 = strchr(topic, '|');
    if (!s1) return;
    *s1 = '\0';
    char *part_str = s1 + 1;
    char *s2 = strchr(part_str, '|');
    if (!s2) return;
    *s2 = '\0';
    int part_id = atoi(part_str);

    int32_t leader = -1;
    int32_t *reps = NULL;
    size_t rep_cnt = 0;
    if (bk_parse_partition_state(s2 + 1, &leader, &reps, &rep_cnt) != 0) return;

    int hosts_replica = 0;
    int32_t followers[64];
    size_t fcnt = 0;
    for (size_t r = 0; r < rep_cnt; ++r) {
        if (reps[r] == b->cfg.broker_id) hosts_replica = 1;
        if (reps[r] != leader && fcnt < 64) followers[fcnt++] = reps[r];
    }

    sk_mutex_lock(&b->meta_lock);
    BrokerTopic *t = bk_find_topic_locked(b, topic);
    if (t && part_id >= 0 && (size_t)part_id < t->partition_count) {
        BrokerPartitionEntry *pe = &t->partitions[part_id];
        free(pe->replica_ids);
        pe->replica_ids = reps;
        pe->replica_count = rep_cnt;
        pe->leader_id = leader;
        if (hosts_replica) {
            if (!pe->local_part) {
                char pdir[768];
                snprintf(pdir, sizeof(pdir), "%s/%s-%d", b->cfg.data_dir, topic, part_id);
                PartitionConfig pcfg = b->cfg.partition_config;
                snprintf(pcfg.tier_namespace, sizeof(pcfg.tier_namespace), "broker-%d/%s-%d",
                         b->cfg.broker_id, topic, part_id);
                pe->local_part = partition_create(part_id, leader, followers, fcnt, pdir, &pcfg);
            } else {
                partition_set_replication(pe->local_part, leader, followers, fcnt);
            }
        }
    } else {
        free(reps);
    }
    sk_mutex_unlock(&b->meta_lock);
}

void bk_kraft_on_apply(const KRaftLogEntry *entry, void *ctx) {
    SimpleKafkaBroker *b = (SimpleKafkaBroker *)ctx;
    char buf[512];
    strncpy(buf, entry->command, sizeof(buf) - 1);
    buf[sizeof(buf) - 1] = '\0';

    if (strncmp(buf, "TOPIC_CREATE|", 13) == 0) {
        apply_topic_create(b, buf + 13);
    } else if (strncmp(buf, "PART_STATE|", 11) == 0) {
        apply_part_state(b, buf + 11);
    }
}
