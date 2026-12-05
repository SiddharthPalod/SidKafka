#include "broker_internal.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static ConsumerGroup *find_or_create_group_locked(SimpleKafkaBroker *b, const char *group_id) {
    for (size_t i = 0; i < b->group_count; ++i) {
        if (strcmp(b->groups[i].group_id, group_id) == 0) return &b->groups[i];
    }
    if (b->group_count == b->group_cap) {
        size_t cap = b->group_cap ? b->group_cap * 2 : 8;
        ConsumerGroup *arr = (ConsumerGroup *)realloc(b->groups, cap * sizeof(*arr));
        if (!arr) return NULL;
        b->groups = arr;
        b->group_cap = cap;
    }
    ConsumerGroup *g = &b->groups[b->group_count++];
    memset(g, 0, sizeof(*g));
    strncpy(g->group_id, group_id, sizeof(g->group_id) - 1);
    return g;
}

static int upsert_group_offset_locked(ConsumerGroup *g, const char *topic, int32_t part, int64_t off) {
    for (size_t i = 0; i < g->offset_count; ++i) {
        if (g->offsets[i].partition == part && strcmp(g->offsets[i].topic, topic) == 0) {
            g->offsets[i].offset = off;
            return 1;
        }
    }
    if (g->offset_count == g->offset_cap) {
        size_t cap = g->offset_cap ? g->offset_cap * 2 : 8;
        GroupOffset *arr = (GroupOffset *)realloc(g->offsets, cap * sizeof(*arr));
        if (!arr) return 0;
        g->offsets = arr;
        g->offset_cap = cap;
    }
    GroupOffset *go = &g->offsets[g->offset_count++];
    memset(go, 0, sizeof(*go));
    strncpy(go->topic, topic, sizeof(go->topic) - 1);
    go->partition = part;
    go->offset = off;
    return 1;
}

static int cmp_group_member(const void *a, const void *b) {
    const GroupMember *ma = (const GroupMember *)a;
    const GroupMember *mb = (const GroupMember *)b;
    return strcmp(ma->member_id, mb->member_id);
}

static void save_consumer_offsets_locked(SimpleKafkaBroker *b) {
    char path[600];
    snprintf(path, sizeof(path), "%s/__consumer_offsets.dat", b->cfg.data_dir);
    FILE *f = fopen(path, "wb");
    if (!f) return;
    for (size_t i = 0; i < b->group_count; ++i) {
        const ConsumerGroup *g = &b->groups[i];
        for (size_t j = 0; j < g->offset_count; ++j) {
            fprintf(f, "%s|%s|%d|%lld\n", g->group_id, g->offsets[j].topic,
                    g->offsets[j].partition, (long long)g->offsets[j].offset);
        }
    }
    fclose(f);
}

void bk_load_consumer_offsets(SimpleKafkaBroker *b) {
    char path[600];
    snprintf(path, sizeof(path), "%s/__consumer_offsets.dat", b->cfg.data_dir);
    FILE *f = fopen(path, "rb");
    if (!f) return;
    char line[512];
    sk_mutex_lock(&b->group_lock);
    while (fgets(line, sizeof(line), f)) {
        char *s1 = strchr(line, '|');
        char *s2 = s1 ? strchr(s1 + 1, '|') : NULL;
        char *s3 = s2 ? strchr(s2 + 1, '|') : NULL;
        if (!s1 || !s2 || !s3) continue;
        *s1 = *s2 = *s3 = '\0';
        ConsumerGroup *g = find_or_create_group_locked(b, line);
        if (g) upsert_group_offset_locked(g, s1 + 1, (int32_t)atoi(s2 + 1), (int64_t)strtoll(s3 + 1, NULL, 10));
    }
    sk_mutex_unlock(&b->group_lock);
    fclose(f);
}

void bk_handle_join_group(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req) {
    char *group_id = proto_get_string(req);
    char *member_id = proto_get_string(req);
    char *topic = proto_get_string(req);
    if (!group_id || !member_id || !topic) {
        free(group_id); free(member_id); free(topic);
        ProtocolBuffer resp;
        if (encodeJoinGroupResponse(&resp, NULL, 0, -1, "Invalid join group request") == 0) {
            proto_send_frame(sock, &resp);
            freeProtocolBuffer(&resp);
        }
        return;
    }
    if (b->cfg.mode == BROKER_MODE_ZOOKEEPER) bk_zk_load_all_topics(b);
    sk_mutex_lock(&b->meta_lock);
    BrokerTopic *t = bk_find_topic_locked(b, topic);
    size_t num_parts = t ? t->partition_count : 0;
    sk_mutex_unlock(&b->meta_lock);

    if (num_parts == 0) {
        free(group_id); free(member_id); free(topic);
        ProtocolBuffer resp;
        if (encodeJoinGroupResponse(&resp, NULL, 0, -1, "Unknown topic") == 0) {
            proto_send_frame(sock, &resp);
            freeProtocolBuffer(&resp);
        }
        return;
    }

    sk_mutex_lock(&b->group_lock);
    ConsumerGroup *g = find_or_create_group_locked(b, group_id);
    int32_t *assigned = (int32_t *)malloc(num_parts * sizeof(int32_t));
    uint32_t acnt = 0;
    if (g && assigned) {
        int found = 0;
        for (size_t i = 0; i < g->member_count; ++i) {
            if (strcmp(g->members[i].member_id, member_id) == 0) {
                strncpy(g->members[i].topic, topic, sizeof(g->members[i].topic) - 1);
                found = 1;
                break;
            }
        }
        if (!found && g->member_count < 64) {
            GroupMember *m = &g->members[g->member_count++];
            memset(m, 0, sizeof(*m));
            strncpy(m->member_id, member_id, sizeof(m->member_id) - 1);
            strncpy(m->topic, topic, sizeof(m->topic) - 1);
        }
        qsort(g->members, g->member_count, sizeof(GroupMember), cmp_group_member);

        size_t topic_members = 0, my_rank = 0;
        for (size_t i = 0; i < g->member_count; ++i) {
            if (strcmp(g->members[i].topic, topic) == 0) {
                if (strcmp(g->members[i].member_id, member_id) == 0) my_rank = topic_members;
                topic_members++;
            }
        }
        for (size_t p = 0; topic_members > 0 && p < num_parts; ++p) {
            if ((p % topic_members) == my_rank) assigned[acnt++] = (int32_t)p;
        }
    }
    sk_mutex_unlock(&b->group_lock);

    ProtocolBuffer resp;
    if (encodeJoinGroupResponse(&resp, assigned, acnt, g ? 0 : -1, g ? "" : "Group error") == 0) {
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
    }
    free(assigned); free(group_id); free(member_id); free(topic);
}

void bk_handle_leave_group(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req) {
    char *group_id = proto_get_string(req);
    char *member_id = proto_get_string(req);
    if (group_id && member_id) {
        sk_mutex_lock(&b->group_lock);
        for (size_t i = 0; i < b->group_count; ++i) {
            if (strcmp(b->groups[i].group_id, group_id) == 0) {
                ConsumerGroup *g = &b->groups[i];
                for (size_t j = 0; j < g->member_count; ++j) {
                    if (strcmp(g->members[j].member_id, member_id) == 0) {
                        g->members[j] = g->members[--g->member_count];
                        break;
                    }
                }
                break;
            }
        }
        sk_mutex_unlock(&b->group_lock);
    }
    free(group_id); free(member_id);
    ProtocolBuffer resp;
    if (encodeStatusResponse(&resp, SK_MSG_LEAVE_GROUP_RESP, 0, "") == 0) {
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
    }
}

void bk_handle_commit_offset(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req) {
    char *group_id = proto_get_string(req);
    char *topic = proto_get_string(req);
    uint32_t part_u = 0;
    uint64_t off_u = 0;
    if (!group_id || !topic || !proto_get_u32(req, &part_u) || !proto_get_u64(req, &off_u)) {
        free(group_id); free(topic);
        ProtocolBuffer resp;
        if (encodeStatusResponse(&resp, SK_MSG_COMMIT_OFFSET_RESP, -1, "Invalid commit offset") == 0) {
            proto_send_frame(sock, &resp);
            freeProtocolBuffer(&resp);
        }
        return;
    }
    int ok = 0;
    sk_mutex_lock(&b->group_lock);
    ConsumerGroup *g = find_or_create_group_locked(b, group_id);
    if (g && upsert_group_offset_locked(g, topic, (int32_t)part_u, (int64_t)off_u)) {
        save_consumer_offsets_locked(b);
        ok = 1;
    }
    sk_mutex_unlock(&b->group_lock);
    free(group_id); free(topic);
    ProtocolBuffer resp;
    if (encodeStatusResponse(&resp, SK_MSG_COMMIT_OFFSET_RESP, ok ? 0 : -1, ok ? "" : "Commit failed") == 0) {
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
    }
}

void bk_handle_fetch_offset(SimpleKafkaBroker *b, sk_socket_t sock, ProtocolBuffer *req) {
    char *group_id = proto_get_string(req);
    char *topic = proto_get_string(req);
    uint32_t part_u = 0;
    if (!group_id || !topic || !proto_get_u32(req, &part_u)) {
        free(group_id); free(topic);
        ProtocolBuffer resp;
        if (encodeFetchOffsetResponse(&resp, -1, -1, "Invalid fetch offset") == 0) {
            proto_send_frame(sock, &resp);
            freeProtocolBuffer(&resp);
        }
        return;
    }
    int64_t found_off = -1;
    sk_mutex_lock(&b->group_lock);
    for (size_t i = 0; i < b->group_count; ++i) {
        if (strcmp(b->groups[i].group_id, group_id) == 0) {
            const ConsumerGroup *g = &b->groups[i];
            for (size_t j = 0; j < g->offset_count; ++j) {
                if (g->offsets[j].partition == (int32_t)part_u && strcmp(g->offsets[j].topic, topic) == 0) {
                    found_off = g->offsets[j].offset;
                    break;
                }
            }
            break;
        }
    }
    sk_mutex_unlock(&b->group_lock);
    free(group_id); free(topic);
    ProtocolBuffer resp;
    if (encodeFetchOffsetResponse(&resp, found_off, 0, "") == 0) {
        proto_send_frame(sock, &resp);
        freeProtocolBuffer(&resp);
    }
}
