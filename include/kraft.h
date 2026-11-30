#ifndef SIDKAFKA_KRAFT_H
#define SIDKAFKA_KRAFT_H

#include "platform.h"
#include "protocol.h"
#include <stddef.h>
#include <stdint.h>

typedef enum {
    KRAFT_FOLLOWER = 0,
    KRAFT_CANDIDATE = 1,
    KRAFT_LEADER = 2
} KRaftRole;

typedef struct {
    int32_t id;
    char host[128];
    uint16_t port;
} KRaftPeer;

typedef struct {
    uint64_t term;
    uint64_t index;
    char command[512];
} KRaftLogEntry;

typedef void (*KRaftApplyCb)(const KRaftLogEntry *entry, void *ctx);
typedef void (*KRaftRoleCb)(KRaftRole role, int32_t leader_id, void *ctx);

typedef struct KRaftNode KRaftNode;

KRaftNode *kraft_create(int32_t node_id, const KRaftPeer *peers, size_t peer_count,
                        KRaftApplyCb on_apply, KRaftRoleCb on_role_change, void *ctx);
int kraft_set_wal(KRaftNode *k, const char *wal_path);
void kraft_destroy(KRaftNode *k);

int kraft_start(KRaftNode *k);
void kraft_stop(KRaftNode *k);

/* Update peer list dynamically (e.g. after ephemeral ports are bound). */
void kraft_set_peers(KRaftNode *k, const KRaftPeer *peers, size_t peer_count);

/* Propose a metadata command on the leader; waits until quorum commit. */
int kraft_propose(KRaftNode *k, const char *command, uint32_t timeout_ms);

/* Handle incoming Raft RPC frame on the shared broker socket. */
void kraft_handle_rpc(KRaftNode *k, uint8_t msg_type, ProtocolBuffer *req, sk_socket_t reply_sock);

KRaftRole kraft_role(KRaftNode *k);
int32_t kraft_leader_id(KRaftNode *k);
uint64_t kraft_current_term(KRaftNode *k);
uint64_t kraft_commit_index(KRaftNode *k);

#endif /* SIDKAFKA_KRAFT_H */
