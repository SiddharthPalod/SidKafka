#ifndef SIDKAFKA_KRAFT_INTERNAL_H
#define SIDKAFKA_KRAFT_INTERNAL_H

#include "kraft.h"

#define KRAFT_HEARTBEAT_MS 45
#define KRAFT_ELECTION_MIN_MS 180
#define KRAFT_ELECTION_MAX_MS 340

struct KRaftNode {
    int32_t node_id;
    KRaftPeer *peers;
    size_t peer_count;
    uint64_t *next_index;
    uint64_t *match_index;

    KRaftRole role;
    uint64_t current_term;
    int32_t voted_for;
    int32_t leader_id;

    KRaftLogEntry *log;
    size_t log_count;
    size_t log_cap;
    uint64_t commit_index;
    uint64_t last_applied;

    uint64_t election_deadline_ms;
    uint64_t last_heartbeat_ms;
    uint32_t rng_state;

    KRaftApplyCb on_apply;
    KRaftRoleCb on_role_change;
    void *cb_ctx;

    sk_mutex_t lock;
    sk_cond_t commit_cond;
    sk_thread_t ticker_thread;
    FILE *wal_file;
    volatile int running;
    int started;
};

static inline uint64_t kraft_last_log_index_locked(const KRaftNode *k) {
    return k->log_count > 0 ? k->log[k->log_count - 1].index : 0;
}

static inline uint64_t kraft_last_log_term_locked(const KRaftNode *k) {
    return k->log_count > 0 ? k->log[k->log_count - 1].term : 0;
}

static inline uint64_t kraft_term_at_locked(const KRaftNode *k, uint64_t index) {
    return (index == 0 || index > k->log_count) ? 0 : k->log[index - 1].term;
}

uint64_t kraft_next_election_timeout(KRaftNode *k);
int kraft_append_log_entry_locked(KRaftNode *k, uint64_t term, const char *cmd);
void kraft_apply_committed_locked(KRaftNode *k, KRaftLogEntry *out_entries, size_t *out_cnt, size_t max_cnt);
void kraft_become_follower_locked(KRaftNode *k, uint64_t new_term, int32_t leader_id);
void kraft_replicate_to_peers(KRaftNode *k);
void kraft_start_election(KRaftNode *k);

#endif /* SIDKAFKA_KRAFT_INTERNAL_H */
