#include "kraft_internal.h"

#include <stdlib.h>
#include <string.h>

static void kraft_put_u32(uint8_t *p, uint32_t v) {
    p[0] = (uint8_t)(v >> 24); p[1] = (uint8_t)(v >> 16); p[2] = (uint8_t)(v >> 8); p[3] = (uint8_t)v;
}
static void kraft_put_u64(uint8_t *p, uint64_t v) {
    for (int i = 7; i >= 0; --i) { p[i] = (uint8_t)v; v >>= 8; }
}
static uint32_t kraft_get_u32(const uint8_t *p) {
    return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) | ((uint32_t)p[2] << 8) | p[3];
}
static uint64_t kraft_get_u64(const uint8_t *p) {
    uint64_t v = 0; for (int i = 0; i < 8; ++i) v = (v << 8) | p[i]; return v;
}

uint64_t kraft_next_election_timeout(KRaftNode *k) {
    k->rng_state = k->rng_state * 1664525U + 1013904223U;
    uint32_t span = KRAFT_ELECTION_MAX_MS - KRAFT_ELECTION_MIN_MS;
    return sk_now_ms() + KRAFT_ELECTION_MIN_MS + ((k->rng_state >> 16) % span);
}

int kraft_append_log_entry_locked(KRaftNode *k, uint64_t term, const char *cmd) {
    if (k->log_count == k->log_cap) {
        size_t cap = k->log_cap ? k->log_cap * 2 : 16;
        KRaftLogEntry *arr = (KRaftLogEntry *)realloc(k->log, cap * sizeof(*arr));
        if (!arr) return -1;
        k->log = arr;
        k->log_cap = cap;
    }
    KRaftLogEntry *e = &k->log[k->log_count++];
    memset(e, 0, sizeof(*e));
    e->term = term;
    e->index = k->log_count;
    if (cmd) strncpy(e->command, cmd, sizeof(e->command) - 1);

    if (k->wal_file) {
        uint32_t clen = (uint32_t)strlen(e->command);
        uint8_t hdr[24];
        kraft_put_u64(hdr, e->term);
        kraft_put_u64(hdr + 8, e->index);
        kraft_put_u32(hdr + 16, clen);
        kraft_put_u32(hdr + 20, sk_crc32(e->command, clen));
        fwrite(hdr, 1, sizeof(hdr), k->wal_file);
        if (clen > 0) fwrite(e->command, 1, clen, k->wal_file);
        fflush(k->wal_file);
    }
    return 0;
}

void kraft_apply_committed_locked(KRaftNode *k, KRaftLogEntry *out_entries, size_t *out_cnt, size_t max_cnt) {
    *out_cnt = 0;
    while (k->last_applied < k->commit_index && k->last_applied < k->log_count && *out_cnt < max_cnt) {
        k->last_applied++;
        out_entries[(*out_cnt)++] = k->log[k->last_applied - 1];
    }
}

void kraft_become_follower_locked(KRaftNode *k, uint64_t new_term, int32_t leader_id) {
    k->role = KRAFT_FOLLOWER;
    k->current_term = new_term;
    k->voted_for = -1;
    k->leader_id = leader_id;
    k->election_deadline_ms = kraft_next_election_timeout(k);
}

static void *kraft_ticker_loop(void *arg) {
    KRaftNode *k = (KRaftNode *)arg;
    while (k->running) {
        sk_sleep_ms(20);
        if (!k->running) break;
        uint64_t now = sk_now_ms();
        int do_heartbeat = 0, do_election = 0;
        sk_mutex_lock(&k->lock);
        if (k->role == KRAFT_LEADER) {
            if (now - k->last_heartbeat_ms >= KRAFT_HEARTBEAT_MS) { k->last_heartbeat_ms = now; do_heartbeat = 1; }
        } else if (now >= k->election_deadline_ms) {
            do_election = 1;
        }
        sk_mutex_unlock(&k->lock);
        if (do_heartbeat) kraft_replicate_to_peers(k);
        else if (do_election) kraft_start_election(k);
    }
    return NULL;
}

int kraft_propose(KRaftNode *k, const char *command, uint32_t timeout_ms) {
    if (!k || !command) return -1;
    sk_mutex_lock(&k->lock);
    if (k->role != KRAFT_LEADER || kraft_append_log_entry_locked(k, k->current_term, command) != 0) {
        sk_mutex_unlock(&k->lock);
        return -1;
    }
    uint64_t target_idx = kraft_last_log_index_locked(k);
    if (k->peer_count <= 1) {
        k->commit_index = target_idx;
        KRaftLogEntry to_apply[8];
        size_t apply_cnt = 0;
        kraft_apply_committed_locked(k, to_apply, &apply_cnt, 8);
        sk_mutex_unlock(&k->lock);
        for (size_t a = 0; a < apply_cnt; ++a) { if (k->on_apply) k->on_apply(&to_apply[a], k->cb_ctx); }
        return 0;
    }
    sk_mutex_unlock(&k->lock);

    uint64_t deadline = sk_now_ms() + (timeout_ms > 0 ? timeout_ms : 2000);
    while (sk_now_ms() < deadline) {
        kraft_replicate_to_peers(k);
        sk_mutex_lock(&k->lock);
        if (k->commit_index >= target_idx) { sk_mutex_unlock(&k->lock); return 0; }
        if (k->role != KRAFT_LEADER) { sk_mutex_unlock(&k->lock); return -1; }
        sk_cond_timedwait(&k->commit_cond, &k->lock, 25);
        sk_mutex_unlock(&k->lock);
    }
    return -1;
}

KRaftNode *kraft_create(int32_t node_id, const KRaftPeer *peers, size_t peer_count,
                        KRaftApplyCb on_apply, KRaftRoleCb on_role_change, void *ctx) {
    KRaftNode *k = (KRaftNode *)calloc(1, sizeof(*k));
    if (!k) return NULL;
    k->node_id = node_id; k->role = KRAFT_FOLLOWER; k->voted_for = -1; k->leader_id = -1;
    k->on_apply = on_apply; k->on_role_change = on_role_change; k->cb_ctx = ctx;
    k->rng_state = (uint32_t)(node_id * 2654435761U + 17U);
    sk_mutex_init(&k->lock);
    sk_cond_init(&k->commit_cond);
    kraft_set_peers(k, peers, peer_count);
    return k;
}

int kraft_set_wal(KRaftNode *k, const char *wal_path) {
    if (!k || !wal_path || !wal_path[0]) return -1;
    sk_mutex_lock(&k->lock);
    if (k->wal_file) { fclose(k->wal_file); k->wal_file = NULL; }
    FILE *rf = fopen(wal_path, "rb");
    if (rf) {
        uint8_t hdr[24];
        while (fread(hdr, 1, sizeof(hdr), rf) == sizeof(hdr)) {
            uint64_t term = kraft_get_u64(hdr);
            uint32_t clen = kraft_get_u32(hdr + 16), crc = kraft_get_u32(hdr + 20);
            if (clen >= 512) break;
            char cmd[512] = {0};
            if (clen > 0 && fread(cmd, 1, clen, rf) != clen) break;
            if (sk_crc32(cmd, clen) != crc) break;
            kraft_append_log_entry_locked(k, term, cmd);
            if (term > k->current_term) k->current_term = term;
        }
        fclose(rf);
    }
    k->wal_file = fopen(wal_path, "ab");
    sk_mutex_unlock(&k->lock);
    return k->wal_file ? 0 : -1;
}

void kraft_set_peers(KRaftNode *k, const KRaftPeer *peers, size_t peer_count) {
    if (!k) return;
    sk_mutex_lock(&k->lock);
    free(k->peers); free(k->next_index); free(k->match_index);
    k->peers = peer_count ? (KRaftPeer *)calloc(peer_count, sizeof(KRaftPeer)) : NULL;
    k->next_index = peer_count ? (uint64_t *)calloc(peer_count, sizeof(uint64_t)) : NULL;
    k->match_index = peer_count ? (uint64_t *)calloc(peer_count, sizeof(uint64_t)) : NULL;
    if (peer_count && k->peers && peers) { memcpy(k->peers, peers, peer_count * sizeof(KRaftPeer)); k->peer_count = peer_count; }
    else k->peer_count = 0;
    sk_mutex_unlock(&k->lock);
}

int kraft_start(KRaftNode *k) {
    if (!k || k->started) return -1;
    sk_mutex_lock(&k->lock);
    k->election_deadline_ms = kraft_next_election_timeout(k);
    sk_mutex_unlock(&k->lock);
    k->running = 1; k->started = 1;
    if (sk_thread_create(&k->ticker_thread, kraft_ticker_loop, k) != 0) { k->running = 0; k->started = 0; return -1; }
    return 0;
}

void kraft_stop(KRaftNode *k) {
    if (!k || !k->started) return;
    k->running = 0;
    sk_mutex_lock(&k->lock); sk_cond_broadcast(&k->commit_cond); sk_mutex_unlock(&k->lock);
    sk_thread_join(k->ticker_thread);
    k->started = 0;
}

void kraft_destroy(KRaftNode *k) {
    if (!k) return;
    kraft_stop(k);
    if (k->wal_file) { fclose(k->wal_file); k->wal_file = NULL; }
    free(k->peers); free(k->next_index); free(k->match_index); free(k->log);
    sk_mutex_destroy(&k->lock); sk_cond_destroy(&k->commit_cond);
    free(k);
}

KRaftRole kraft_role(KRaftNode *k) {
    if (!k) return KRAFT_FOLLOWER;
    sk_mutex_lock(&k->lock); KRaftRole r = k->role; sk_mutex_unlock(&k->lock);
    return r;
}

int32_t kraft_leader_id(KRaftNode *k) {
    if (!k) return -1;
    sk_mutex_lock(&k->lock); int32_t id = k->leader_id; sk_mutex_unlock(&k->lock);
    return id;
}

uint64_t kraft_current_term(KRaftNode *k) {
    if (!k) return 0;
    sk_mutex_lock(&k->lock); uint64_t t = k->current_term; sk_mutex_unlock(&k->lock);
    return t;
}

uint64_t kraft_commit_index(KRaftNode *k) {
    if (!k) return 0;
    sk_mutex_lock(&k->lock); uint64_t idx = k->commit_index; sk_mutex_unlock(&k->lock);
    return idx;
}
