#include "kraft.h"

#include <stdlib.h>
#include <string.h>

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

static uint64_t next_election_timeout(KRaftNode *k) {
    k->rng_state = k->rng_state * 1664525U + 1013904223U;
    uint32_t span = KRAFT_ELECTION_MAX_MS - KRAFT_ELECTION_MIN_MS;
    uint32_t jitter = (k->rng_state >> 16) % span;
    return sk_now_ms() + KRAFT_ELECTION_MIN_MS + jitter;
}

static uint64_t last_log_index_locked(const KRaftNode *k) {
    return k->log_count > 0 ? k->log[k->log_count - 1].index : 0;
}

static uint64_t last_log_term_locked(const KRaftNode *k) {
    return k->log_count > 0 ? k->log[k->log_count - 1].term : 0;
}

static uint64_t term_at_locked(const KRaftNode *k, uint64_t index) {
    if (index == 0 || index > k->log_count) return 0;
    return k->log[index - 1].term;
}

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

static int append_log_entry_locked(KRaftNode *k, uint64_t term, const char *cmd) {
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

static void apply_committed_locked(KRaftNode *k, KRaftLogEntry *out_entries, size_t *out_cnt, size_t max_cnt) {
    *out_cnt = 0;
    while (k->last_applied < k->commit_index && k->last_applied < k->log_count && *out_cnt < max_cnt) {
        k->last_applied++;
        out_entries[(*out_cnt)++] = k->log[k->last_applied - 1];
    }
}

static void become_follower_locked(KRaftNode *k, uint64_t new_term, int32_t leader_id) {
    int changed = (k->role != KRAFT_FOLLOWER || k->leader_id != leader_id);
    k->role = KRAFT_FOLLOWER;
    k->current_term = new_term;
    k->voted_for = -1;
    k->leader_id = leader_id;
    k->election_deadline_ms = next_election_timeout(k);
    if (changed && k->on_role_change) {
        /* Note: role callback is lightweight; invoked outside lock by callers when needed. */
    }
}

static int rpc_kraft(const KRaftPeer *peer, const ProtocolBuffer *req, ProtocolBuffer *resp) {
    sk_socket_t s = sk_tcp_connect(peer->host, peer->port, 120);
    if (s == SK_INVALID_SOCKET) return -1;
    int rc = (proto_send_frame(s, req) == 0 && proto_recv_frame(s, resp) == 0) ? 0 : -1;
    sk_socket_close(s);
    return rc;
}

static void replicate_to_peers(KRaftNode *k) {
    KRaftPeer peers_copy[32];
    size_t pcnt = 0;
    uint64_t term = 0, commit_idx = 0;

    sk_mutex_lock(&k->lock);
    if (k->role != KRAFT_LEADER) {
        sk_mutex_unlock(&k->lock);
        return;
    }
    term = k->current_term;
    commit_idx = k->commit_index;
    pcnt = k->peer_count < 32 ? k->peer_count : 32;
    if (pcnt > 0) memcpy(peers_copy, k->peers, pcnt * sizeof(KRaftPeer));
    sk_mutex_unlock(&k->lock);

    for (size_t i = 0; i < pcnt; ++i) {
        if (peers_copy[i].id == k->node_id || peers_copy[i].port == 0) continue;

        ProtocolBuffer req;
        proto_buf_init(&req);
        uint64_t prev_idx = 0, prev_term = 0, sent_last_idx = 0;

        sk_mutex_lock(&k->lock);
        if (k->role != KRAFT_LEADER) {
            sk_mutex_unlock(&k->lock);
            freeProtocolBuffer(&req);
            return;
        }
        uint64_t ni = k->next_index[i] > 0 ? k->next_index[i] : 1;
        prev_idx = ni - 1;
        prev_term = term_at_locked(k, prev_idx);
        uint32_t entry_cnt = (uint32_t)(k->log_count >= ni ? (k->log_count - ni + 1) : 0);
        if (entry_cnt > 16) entry_cnt = 16;
        sent_last_idx = prev_idx + entry_cnt;

        proto_put_u8(&req, SK_MSG_RAFT_APPEND_REQ);
        proto_put_u64(&req, term);
        proto_put_u32(&req, (uint32_t)k->node_id);
        proto_put_u64(&req, prev_idx);
        proto_put_u64(&req, prev_term);
        proto_put_u64(&req, commit_idx);
        proto_put_u32(&req, entry_cnt);
        for (uint32_t e = 0; e < entry_cnt; ++e) {
            const KRaftLogEntry *le = &k->log[ni - 1 + e];
            proto_put_u64(&req, le->term);
            proto_put_string(&req, le->command);
        }
        sk_mutex_unlock(&k->lock);

        ProtocolBuffer resp;
        if (rpc_kraft(&peers_copy[i], &req, &resp) == 0) {
            uint8_t rtype = 0, success = 0;
            uint64_t rterm = 0;
            if (proto_get_u8(&resp, &rtype) && rtype == SK_MSG_RAFT_APPEND_RESP &&
                proto_get_u64(&resp, &rterm) && proto_get_u8(&resp, &success)) {
                KRaftLogEntry to_apply[32];
                size_t apply_cnt = 0;
                int lost_leadership = 0;

                sk_mutex_lock(&k->lock);
                if (rterm > k->current_term) {
                    become_follower_locked(k, rterm, -1);
                    lost_leadership = 1;
                } else if (k->role == KRAFT_LEADER && rterm == k->current_term) {
                    if (success) {
                        k->match_index[i] = sent_last_idx;
                        k->next_index[i] = sent_last_idx + 1;

                        /* Advance commit_index if majority has replicated an entry in current term */
                        for (uint64_t N = k->log_count; N > k->commit_index; --N) {
                            if (term_at_locked(k, N) != k->current_term) continue;
                            size_t votes = 1; /* self */
                            for (size_t j = 0; j < k->peer_count; ++j) {
                                if (k->peers[j].id != k->node_id && k->match_index[j] >= N) votes++;
                            }
                            if (votes >= (k->peer_count / 2) + 1) {
                                k->commit_index = N;
                                sk_cond_broadcast(&k->commit_cond);
                                break;
                            }
                        }
                        apply_committed_locked(k, to_apply, &apply_cnt, 32);
                    } else if (k->next_index[i] > 1) {
                        k->next_index[i]--;
                    }
                }
                sk_mutex_unlock(&k->lock);

                if (lost_leadership && k->on_role_change) {
                    k->on_role_change(KRAFT_FOLLOWER, -1, k->cb_ctx);
                }
                for (size_t a = 0; a < apply_cnt; ++a) {
                    if (k->on_apply) k->on_apply(&to_apply[a], k->cb_ctx);
                }
            }
            freeProtocolBuffer(&resp);
        }
        freeProtocolBuffer(&req);
    }
}

static void start_election(KRaftNode *k) {
    KRaftPeer peers_copy[32];
    size_t pcnt = 0;
    uint64_t term = 0, lli = 0, llt = 0;

    sk_mutex_lock(&k->lock);
    k->role = KRAFT_CANDIDATE;
    k->current_term++;
    k->voted_for = k->node_id;
    k->leader_id = -1;
    k->election_deadline_ms = next_election_timeout(k);
    term = k->current_term;
    lli = last_log_index_locked(k);
    llt = last_log_term_locked(k);
    pcnt = k->peer_count < 32 ? k->peer_count : 32;
    if (pcnt > 0) memcpy(peers_copy, k->peers, pcnt * sizeof(KRaftPeer));
    sk_mutex_unlock(&k->lock);

    size_t votes = 1;
    size_t quorum = (pcnt / 2) + 1;

    for (size_t i = 0; i < pcnt && k->running; ++i) {
        if (peers_copy[i].id == k->node_id || peers_copy[i].port == 0) continue;

        ProtocolBuffer req;
        proto_buf_init(&req);
        proto_put_u8(&req, SK_MSG_RAFT_VOTE_REQ);
        proto_put_u64(&req, term);
        proto_put_u32(&req, (uint32_t)k->node_id);
        proto_put_u64(&req, lli);
        proto_put_u64(&req, llt);

        ProtocolBuffer resp;
        if (rpc_kraft(&peers_copy[i], &req, &resp) == 0) {
            uint8_t rtype = 0, granted = 0;
            uint64_t rterm = 0;
            if (proto_get_u8(&resp, &rtype) && rtype == SK_MSG_RAFT_VOTE_RESP &&
                proto_get_u64(&resp, &rterm) && proto_get_u8(&resp, &granted)) {
                sk_mutex_lock(&k->lock);
                if (rterm > k->current_term) {
                    become_follower_locked(k, rterm, -1);
                    sk_mutex_unlock(&k->lock);
                    freeProtocolBuffer(&resp);
                    freeProtocolBuffer(&req);
                    return;
                }
                sk_mutex_unlock(&k->lock);
                if (granted) votes++;
            }
            freeProtocolBuffer(&resp);
        }
        freeProtocolBuffer(&req);
    }

    int became_leader = 0;
    sk_mutex_lock(&k->lock);
    if (k->role == KRAFT_CANDIDATE && k->current_term == term && votes >= quorum) {
        k->role = KRAFT_LEADER;
        k->leader_id = k->node_id;
        for (size_t i = 0; i < k->peer_count; ++i) {
            k->next_index[i] = k->log_count + 1;
            k->match_index[i] = 0;
        }
        became_leader = 1;
    }
    sk_mutex_unlock(&k->lock);

    if (became_leader) {
        if (k->on_role_change) k->on_role_change(KRAFT_LEADER, k->node_id, k->cb_ctx);
        replicate_to_peers(k);
    }
}

static void *kraft_ticker_loop(void *arg) {
    KRaftNode *k = (KRaftNode *)arg;
    while (k->running) {
        sk_sleep_ms(20);
        if (!k->running) break;

        uint64_t now = sk_now_ms();
        int do_heartbeat = 0;
        int do_election = 0;

        sk_mutex_lock(&k->lock);
        if (k->role == KRAFT_LEADER) {
            if (now - k->last_heartbeat_ms >= KRAFT_HEARTBEAT_MS) {
                k->last_heartbeat_ms = now;
                do_heartbeat = 1;
            }
        } else {
            if (now >= k->election_deadline_ms) {
                do_election = 1;
            }
        }
        sk_mutex_unlock(&k->lock);

        if (do_heartbeat) replicate_to_peers(k);
        else if (do_election) start_election(k);
    }
    return NULL;
}

void kraft_handle_rpc(KRaftNode *k, uint8_t msg_type, ProtocolBuffer *req, sk_socket_t reply_sock) {
    if (!k) return;

    if (msg_type == SK_MSG_RAFT_VOTE_REQ) {
        uint64_t term = 0, lli = 0, llt = 0;
        uint32_t cand_id = 0;
        if (!proto_get_u64(req, &term) || !proto_get_u32(req, &cand_id) ||
            !proto_get_u64(req, &lli) || !proto_get_u64(req, &llt)) {
            return;
        }
        uint8_t granted = 0;
        uint64_t resp_term = 0;

        sk_mutex_lock(&k->lock);
        if (term > k->current_term) {
            become_follower_locked(k, term, -1);
        }
        resp_term = k->current_term;
        if (term == k->current_term &&
            (k->voted_for == -1 || k->voted_for == (int32_t)cand_id)) {
            uint64_t my_llt = last_log_term_locked(k);
            uint64_t my_lli = last_log_index_locked(k);
            int up_to_date = (llt > my_llt) || (llt == my_llt && lli >= my_lli);
            if (up_to_date) {
                k->voted_for = (int32_t)cand_id;
                k->election_deadline_ms = next_election_timeout(k);
                granted = 1;
            }
        }
        sk_mutex_unlock(&k->lock);

        ProtocolBuffer resp;
        proto_buf_init(&resp);
        proto_put_u8(&resp, SK_MSG_RAFT_VOTE_RESP);
        proto_put_u64(&resp, resp_term);
        proto_put_u8(&resp, granted);
        proto_send_frame(reply_sock, &resp);
        freeProtocolBuffer(&resp);
        return;
    }

    if (msg_type == SK_MSG_RAFT_APPEND_REQ) {
        uint64_t term = 0, prev_idx = 0, prev_term = 0, leader_commit = 0;
        uint32_t leader_id = 0, entry_cnt = 0;
        if (!proto_get_u64(req, &term) || !proto_get_u32(req, &leader_id) ||
            !proto_get_u64(req, &prev_idx) || !proto_get_u64(req, &prev_term) ||
            !proto_get_u64(req, &leader_commit) || !proto_get_u32(req, &entry_cnt)) {
            return;
        }

        uint8_t success = 0;
        uint64_t resp_term = 0;
        KRaftLogEntry to_apply[32];
        size_t apply_cnt = 0;
        int role_changed = 0;
        int32_t new_leader = -1;

        sk_mutex_lock(&k->lock);
        if (term >= k->current_term) {
            if (term > k->current_term || k->role != KRAFT_FOLLOWER || k->leader_id != (int32_t)leader_id) {
                role_changed = 1;
            }
            k->role = KRAFT_FOLLOWER;
            k->current_term = term;
            k->leader_id = (int32_t)leader_id;
            new_leader = (int32_t)leader_id;
            k->election_deadline_ms = next_election_timeout(k);

            if (prev_idx == 0 || (prev_idx <= k->log_count && term_at_locked(k, prev_idx) == prev_term)) {
                success = 1;
                size_t insert_pos = (size_t)prev_idx;
                for (uint32_t i = 0; i < entry_cnt; ++i) {
                    uint64_t eterm = 0;
                    char *cmd = NULL;
                    if (!proto_get_u64(req, &eterm) || !(cmd = proto_get_string(req))) {
                        free(cmd);
                        success = 0;
                        break;
                    }
                    if (insert_pos < k->log_count) {
                        if (k->log[insert_pos].term != eterm) {
                            k->log_count = insert_pos;
                            append_log_entry_locked(k, eterm, cmd);
                        }
                    } else {
                        append_log_entry_locked(k, eterm, cmd);
                    }
                    insert_pos++;
                    free(cmd);
                }
                if (success && leader_commit > k->commit_index) {
                    uint64_t last_idx = last_log_index_locked(k);
                    k->commit_index = leader_commit < last_idx ? leader_commit : last_idx;
                    apply_committed_locked(k, to_apply, &apply_cnt, 32);
                }
            }
        }
        resp_term = k->current_term;
        sk_mutex_unlock(&k->lock);

        if (role_changed && k->on_role_change) {
            k->on_role_change(KRAFT_FOLLOWER, new_leader, k->cb_ctx);
        }
        for (size_t a = 0; a < apply_cnt; ++a) {
            if (k->on_apply) k->on_apply(&to_apply[a], k->cb_ctx);
        }

        ProtocolBuffer resp;
        proto_buf_init(&resp);
        proto_put_u8(&resp, SK_MSG_RAFT_APPEND_RESP);
        proto_put_u64(&resp, resp_term);
        proto_put_u8(&resp, success);
        proto_send_frame(reply_sock, &resp);
        freeProtocolBuffer(&resp);
    }
}

int kraft_propose(KRaftNode *k, const char *command, uint32_t timeout_ms) {
    if (!k || !command) return -1;

    sk_mutex_lock(&k->lock);
    if (k->role != KRAFT_LEADER) {
        sk_mutex_unlock(&k->lock);
        return -1;
    }
    if (append_log_entry_locked(k, k->current_term, command) != 0) {
        sk_mutex_unlock(&k->lock);
        return -1;
    }
    uint64_t target_idx = last_log_index_locked(k);
    if (k->peer_count <= 1) {
        k->commit_index = target_idx;
        KRaftLogEntry to_apply[8];
        size_t apply_cnt = 0;
        apply_committed_locked(k, to_apply, &apply_cnt, 8);
        sk_mutex_unlock(&k->lock);
        for (size_t a = 0; a < apply_cnt; ++a) {
            if (k->on_apply) k->on_apply(&to_apply[a], k->cb_ctx);
        }
        return 0;
    }
    sk_mutex_unlock(&k->lock);

    uint64_t deadline = sk_now_ms() + (timeout_ms > 0 ? timeout_ms : 2000);
    while (sk_now_ms() < deadline) {
        replicate_to_peers(k);
        sk_mutex_lock(&k->lock);
        if (k->commit_index >= target_idx) {
            sk_mutex_unlock(&k->lock);
            return 0;
        }
        if (k->role != KRAFT_LEADER) {
            sk_mutex_unlock(&k->lock);
            return -1;
        }
        sk_cond_timedwait(&k->commit_cond, &k->lock, 25);
        sk_mutex_unlock(&k->lock);
    }
    return -1;
}

KRaftNode *kraft_create(int32_t node_id, const KRaftPeer *peers, size_t peer_count,
                        KRaftApplyCb on_apply, KRaftRoleCb on_role_change, void *ctx) {
    KRaftNode *k = (KRaftNode *)calloc(1, sizeof(*k));
    if (!k) return NULL;
    k->node_id = node_id;
    k->role = KRAFT_FOLLOWER;
    k->voted_for = -1;
    k->leader_id = -1;
    k->on_apply = on_apply;
    k->on_role_change = on_role_change;
    k->cb_ctx = ctx;
    k->rng_state = (uint32_t)(node_id * 2654435761U + 17U);
    sk_mutex_init(&k->lock);
    sk_cond_init(&k->commit_cond);
    kraft_set_peers(k, peers, peer_count);
    return k;
}

int kraft_set_wal(KRaftNode *k, const char *wal_path) {
    if (!k || !wal_path || !wal_path[0]) return -1;
    sk_mutex_lock(&k->lock);
    if (k->wal_file) {
        fclose(k->wal_file);
        k->wal_file = NULL;
    }
    FILE *rf = fopen(wal_path, "rb");
    if (rf) {
        uint8_t hdr[24];
        while (fread(hdr, 1, sizeof(hdr), rf) == sizeof(hdr)) {
            uint64_t term = kraft_get_u64(hdr);
            uint64_t idx = kraft_get_u64(hdr + 8);
            uint32_t clen = kraft_get_u32(hdr + 16);
            uint32_t crc = kraft_get_u32(hdr + 20);
            if (clen >= 512) break;
            char cmd[512] = {0};
            if (clen > 0 && fread(cmd, 1, clen, rf) != clen) break;
            if (sk_crc32(cmd, clen) != crc) break;
            (void)idx;
            append_log_entry_locked(k, term, cmd);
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
    free(k->peers);
    free(k->next_index);
    free(k->match_index);
    k->peers = peer_count ? (KRaftPeer *)calloc(peer_count, sizeof(KRaftPeer)) : NULL;
    k->next_index = peer_count ? (uint64_t *)calloc(peer_count, sizeof(uint64_t)) : NULL;
    k->match_index = peer_count ? (uint64_t *)calloc(peer_count, sizeof(uint64_t)) : NULL;
    if (peer_count && k->peers && peers) {
        memcpy(k->peers, peers, peer_count * sizeof(KRaftPeer));
        k->peer_count = peer_count;
    } else {
        k->peer_count = 0;
    }
    sk_mutex_unlock(&k->lock);
}

int kraft_start(KRaftNode *k) {
    if (!k || k->started) return -1;
    sk_mutex_lock(&k->lock);
    k->election_deadline_ms = next_election_timeout(k);
    sk_mutex_unlock(&k->lock);
    k->running = 1;
    k->started = 1;
    if (sk_thread_create(&k->ticker_thread, kraft_ticker_loop, k) != 0) {
        k->running = 0;
        k->started = 0;
        return -1;
    }
    return 0;
}

void kraft_stop(KRaftNode *k) {
    if (!k || !k->started) return;
    k->running = 0;
    sk_mutex_lock(&k->lock);
    sk_cond_broadcast(&k->commit_cond);
    sk_mutex_unlock(&k->lock);
    sk_thread_join(k->ticker_thread);
    k->started = 0;
}

void kraft_destroy(KRaftNode *k) {
    if (!k) return;
    kraft_stop(k);
    if (k->wal_file) {
        fclose(k->wal_file);
        k->wal_file = NULL;
    }
    free(k->peers);
    free(k->next_index);
    free(k->match_index);
    free(k->log);
    sk_mutex_destroy(&k->lock);
    sk_cond_destroy(&k->commit_cond);
    free(k);
}

KRaftRole kraft_role(KRaftNode *k) {
    if (!k) return KRAFT_FOLLOWER;
    sk_mutex_lock(&k->lock);
    KRaftRole r = k->role;
    sk_mutex_unlock(&k->lock);
    return r;
}

int32_t kraft_leader_id(KRaftNode *k) {
    if (!k) return -1;
    sk_mutex_lock(&k->lock);
    int32_t id = k->leader_id;
    sk_mutex_unlock(&k->lock);
    return id;
}

uint64_t kraft_current_term(KRaftNode *k) {
    if (!k) return 0;
    sk_mutex_lock(&k->lock);
    uint64_t t = k->current_term;
    sk_mutex_unlock(&k->lock);
    return t;
}

uint64_t kraft_commit_index(KRaftNode *k) {
    if (!k) return 0;
    sk_mutex_lock(&k->lock);
    uint64_t idx = k->commit_index;
    sk_mutex_unlock(&k->lock);
    return idx;
}
