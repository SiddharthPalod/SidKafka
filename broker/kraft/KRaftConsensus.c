#include "kraft_internal.h"

#include <stdlib.h>
#include <string.h>

static int rpc_kraft(const KRaftPeer *peer, const ProtocolBuffer *req, ProtocolBuffer *resp) {
    sk_socket_t s = sk_tcp_connect(peer->host, peer->port, 40);
    if (s == SK_INVALID_SOCKET) return -1;
    sk_socket_set_nodelay(s, 1);
    int rc = (proto_send_frame(s, req) == 0 && proto_recv_frame(s, resp) == 0) ? 0 : -1;
    sk_socket_close(s);
    return rc;
}

void kraft_replicate_to_peers(KRaftNode *k) {
    KRaftPeer peers_copy[32];
    size_t pcnt = 0;
    uint64_t term = 0, commit_idx = 0;

    sk_mutex_lock(&k->lock);
    if (k->role != KRAFT_LEADER) { sk_mutex_unlock(&k->lock); return; }
    term = k->current_term;
    commit_idx = k->commit_index;
    pcnt = k->peer_count < 32 ? k->peer_count : 32;
    if (pcnt > 0) memcpy(peers_copy, k->peers, pcnt * sizeof(KRaftPeer));
    sk_mutex_unlock(&k->lock);

    for (size_t i = 0; i < pcnt; ++i) {
        if (peers_copy[i].id == k->node_id || peers_copy[i].port == 0) continue;

        ProtocolBuffer req;
        proto_buf_init(&req);
        sk_mutex_lock(&k->lock);
        if (k->role != KRAFT_LEADER) { sk_mutex_unlock(&k->lock); freeProtocolBuffer(&req); return; }
        uint64_t ni = k->next_index[i] > 0 ? k->next_index[i] : 1;
        uint64_t prev_idx = ni - 1, prev_term = kraft_term_at_locked(k, prev_idx);
        uint32_t entry_cnt = (uint32_t)(k->log_count >= ni ? (k->log_count - ni + 1) : 0);
        if (entry_cnt > 16) entry_cnt = 16;
        uint64_t sent_last_idx = prev_idx + entry_cnt;

        proto_put_u8(&req, SK_MSG_RAFT_APPEND_REQ);
        proto_put_u64(&req, term); proto_put_u32(&req, (uint32_t)k->node_id);
        proto_put_u64(&req, prev_idx); proto_put_u64(&req, prev_term);
        proto_put_u64(&req, commit_idx); proto_put_u32(&req, entry_cnt);
        for (uint32_t e = 0; e < entry_cnt; ++e) {
            const KRaftLogEntry *le = &k->log[ni - 1 + e];
            proto_put_u64(&req, le->term); proto_put_string(&req, le->command);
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
                    kraft_become_follower_locked(k, rterm, -1);
                    lost_leadership = 1;
                } else if (k->role == KRAFT_LEADER && rterm == k->current_term) {
                    if (success) {
                        k->match_index[i] = sent_last_idx;
                        k->next_index[i] = sent_last_idx + 1;
                        for (uint64_t N = k->log_count; N > k->commit_index; --N) {
                            if (kraft_term_at_locked(k, N) != k->current_term) continue;
                            size_t votes = 1;
                            for (size_t j = 0; j < k->peer_count; ++j) {
                                if (k->peers[j].id != k->node_id && k->match_index[j] >= N) votes++;
                            }
                            if (votes >= (k->peer_count / 2) + 1) {
                                k->commit_index = N;
                                sk_cond_broadcast(&k->commit_cond);
                                break;
                            }
                        }
                        kraft_apply_committed_locked(k, to_apply, &apply_cnt, 32);
                    } else if (k->next_index[i] > 1) {
                        k->next_index[i]--;
                    }
                }
                sk_mutex_unlock(&k->lock);
                if (lost_leadership && k->on_role_change) k->on_role_change(KRAFT_FOLLOWER, -1, k->cb_ctx);
                for (size_t a = 0; a < apply_cnt; ++a) { if (k->on_apply) k->on_apply(&to_apply[a], k->cb_ctx); }
            }
            freeProtocolBuffer(&resp);
        }
        freeProtocolBuffer(&req);
    }
}

void kraft_start_election(KRaftNode *k) {
    KRaftPeer peers_copy[32];
    size_t pcnt = 0;
    uint64_t term = 0, lli = 0, llt = 0;

    int32_t prev_leader = -1;
    sk_mutex_lock(&k->lock);
    prev_leader = k->leader_id;
    k->role = KRAFT_CANDIDATE;
    k->current_term++;
    k->voted_for = k->node_id;
    k->leader_id = -1;
    k->election_deadline_ms = kraft_next_election_timeout(k);
    term = k->current_term;
    lli = kraft_last_log_index_locked(k);
    llt = kraft_last_log_term_locked(k);
    pcnt = k->peer_count < 32 ? k->peer_count : 32;
    if (pcnt > 0) memcpy(peers_copy, k->peers, pcnt * sizeof(KRaftPeer));
    sk_mutex_unlock(&k->lock);

    size_t votes = 1, quorum = (pcnt / 2) + 1;
    for (int pass = 0; pass < 2 && votes < quorum && k->running; ++pass) {
        for (size_t i = 0; i < pcnt && votes < quorum && k->running; ++i) {
            if (peers_copy[i].id == k->node_id || peers_copy[i].port == 0) continue;
            /* Query live followers before the previous (likely dead) leader */
            if ((pass == 0 && peers_copy[i].id == prev_leader) ||
                (pass == 1 && peers_copy[i].id != prev_leader)) continue;
            ProtocolBuffer req, resp;
            proto_buf_init(&req);
            proto_put_u8(&req, SK_MSG_RAFT_VOTE_REQ);
            proto_put_u64(&req, term); proto_put_u32(&req, (uint32_t)k->node_id);
            proto_put_u64(&req, lli); proto_put_u64(&req, llt);
            if (rpc_kraft(&peers_copy[i], &req, &resp) == 0) {
                uint8_t rtype = 0, granted = 0;
                uint64_t rterm = 0;
                if (proto_get_u8(&resp, &rtype) && rtype == SK_MSG_RAFT_VOTE_RESP &&
                    proto_get_u64(&resp, &rterm) && proto_get_u8(&resp, &granted)) {
                    sk_mutex_lock(&k->lock);
                    if (rterm > k->current_term) {
                        kraft_become_follower_locked(k, rterm, -1);
                        sk_mutex_unlock(&k->lock);
                        freeProtocolBuffer(&resp); freeProtocolBuffer(&req);
                        return;
                    }
                    sk_mutex_unlock(&k->lock);
                    if (granted) votes++;
                }
                freeProtocolBuffer(&resp);
            }
            freeProtocolBuffer(&req);
        }
    }

    int became_leader = 0;
    sk_mutex_lock(&k->lock);
    if (k->role == KRAFT_CANDIDATE && k->current_term == term && votes >= quorum) {
        k->role = KRAFT_LEADER;
        k->leader_id = k->node_id;
        for (size_t i = 0; i < k->peer_count; ++i) { k->next_index[i] = k->log_count + 1; k->match_index[i] = 0; }
        became_leader = 1;
    }
    sk_mutex_unlock(&k->lock);
    if (became_leader) {
        if (k->on_role_change) k->on_role_change(KRAFT_LEADER, k->node_id, k->cb_ctx);
        kraft_replicate_to_peers(k);
    }
}

static void handle_vote_req(KRaftNode *k, ProtocolBuffer *req, sk_socket_t reply_sock) {
    uint64_t term = 0, lli = 0, llt = 0;
    uint32_t cand_id = 0;
    if (!proto_get_u64(req, &term) || !proto_get_u32(req, &cand_id) ||
        !proto_get_u64(req, &lli) || !proto_get_u64(req, &llt)) return;
    uint8_t granted = 0;
    uint64_t resp_term = 0;
    sk_mutex_lock(&k->lock);
    if (term > k->current_term) kraft_become_follower_locked(k, term, -1);
    resp_term = k->current_term;
    if (term == k->current_term && (k->voted_for == -1 || k->voted_for == (int32_t)cand_id)) {
        uint64_t my_llt = kraft_last_log_term_locked(k), my_lli = kraft_last_log_index_locked(k);
        if (llt > my_llt || (llt == my_llt && lli >= my_lli)) {
            k->voted_for = (int32_t)cand_id;
            k->election_deadline_ms = kraft_next_election_timeout(k);
            granted = 1;
        }
    }
    sk_mutex_unlock(&k->lock);

    ProtocolBuffer resp;
    proto_buf_init(&resp);
    proto_put_u8(&resp, SK_MSG_RAFT_VOTE_RESP); proto_put_u64(&resp, resp_term); proto_put_u8(&resp, granted);
    proto_send_frame(reply_sock, &resp);
    freeProtocolBuffer(&resp);
}

static void handle_append_req(KRaftNode *k, ProtocolBuffer *req, sk_socket_t reply_sock) {
    uint64_t term = 0, prev_idx = 0, prev_term = 0, leader_commit = 0;
    uint32_t leader_id = 0, entry_cnt = 0;
    if (!proto_get_u64(req, &term) || !proto_get_u32(req, &leader_id) ||
        !proto_get_u64(req, &prev_idx) || !proto_get_u64(req, &prev_term) ||
        !proto_get_u64(req, &leader_commit) || !proto_get_u32(req, &entry_cnt)) return;

    uint8_t success = 0;
    uint64_t resp_term = 0;
    KRaftLogEntry to_apply[32];
    size_t apply_cnt = 0;
    int role_changed = 0;
    int32_t new_leader = -1;

    sk_mutex_lock(&k->lock);
    if (term >= k->current_term) {
        if (term > k->current_term || k->role != KRAFT_FOLLOWER || k->leader_id != (int32_t)leader_id) role_changed = 1;
        k->role = KRAFT_FOLLOWER; k->current_term = term;
        k->leader_id = (int32_t)leader_id; new_leader = (int32_t)leader_id;
        k->election_deadline_ms = kraft_next_election_timeout(k);

        if (prev_idx == 0 || (prev_idx <= k->log_count && kraft_term_at_locked(k, prev_idx) == prev_term)) {
            success = 1;
            size_t insert_pos = (size_t)prev_idx;
            for (uint32_t i = 0; i < entry_cnt; ++i) {
                uint64_t eterm = 0;
                char *cmd = NULL;
                if (!proto_get_u64(req, &eterm) || !(cmd = proto_get_string(req))) { free(cmd); success = 0; break; }
                if (insert_pos < k->log_count) {
                    if (k->log[insert_pos].term != eterm) { k->log_count = insert_pos; kraft_append_log_entry_locked(k, eterm, cmd); }
                } else {
                    kraft_append_log_entry_locked(k, eterm, cmd);
                }
                insert_pos++;
                free(cmd);
            }
            if (success && leader_commit > k->commit_index) {
                uint64_t last_idx = kraft_last_log_index_locked(k);
                k->commit_index = leader_commit < last_idx ? leader_commit : last_idx;
                kraft_apply_committed_locked(k, to_apply, &apply_cnt, 32);
            }
        }
    }
    resp_term = k->current_term;
    sk_mutex_unlock(&k->lock);

    if (role_changed && k->on_role_change) k->on_role_change(KRAFT_FOLLOWER, new_leader, k->cb_ctx);
    for (size_t a = 0; a < apply_cnt; ++a) { if (k->on_apply) k->on_apply(&to_apply[a], k->cb_ctx); }

    ProtocolBuffer resp;
    proto_buf_init(&resp);
    proto_put_u8(&resp, SK_MSG_RAFT_APPEND_RESP); proto_put_u64(&resp, resp_term); proto_put_u8(&resp, success);
    proto_send_frame(reply_sock, &resp);
    freeProtocolBuffer(&resp);
}

void kraft_handle_rpc(KRaftNode *k, uint8_t msg_type, ProtocolBuffer *req, sk_socket_t reply_sock) {
    if (!k) return;
    if (msg_type == SK_MSG_RAFT_VOTE_REQ) handle_vote_req(k, req, reply_sock);
    else if (msg_type == SK_MSG_RAFT_APPEND_REQ) handle_append_req(k, req, reply_sock);
}
