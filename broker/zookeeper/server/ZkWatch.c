#include "zk_internal.h"

#include <stdlib.h>
#include <string.h>

int zk_znode_add_watch(ZNode *n, sk_socket_t fd, int is_child_watch) {
    if (!n) return -1;
    for (size_t i = 0; i < n->watch_count; ++i) {
        if (n->watches[i].fd == fd && n->watches[i].is_child_watch == is_child_watch) return 0;
    }
    if (n->watch_count == n->watch_cap) {
        size_t cap = n->watch_cap ? n->watch_cap * 2 : 4;
        ZkWatch *w = (ZkWatch *)realloc(n->watches, cap * sizeof(*w));
        if (!w) return -1;
        n->watches = w;
        n->watch_cap = cap;
    }
    n->watches[n->watch_count++] = (ZkWatch){ fd, is_child_watch };
    return 0;
}

static int send_frame_to_fd(ZkServer *srv, sk_socket_t fd, const ProtocolBuffer *b) {
    ZkClientConn *target = NULL;
    sk_mutex_lock(&srv->conn_lock);
    for (int i = 0; i < ZK_MAX_CLIENTS; ++i) {
        if (srv->conns[i].in_use && srv->conns[i].fd == fd) { target = &srv->conns[i]; break; }
    }
    sk_mutex_unlock(&srv->conn_lock);
    if (!target) return -1;
    sk_mutex_lock(&target->write_lock);
    int rc = proto_send_frame(fd, b);
    sk_mutex_unlock(&target->write_lock);
    return rc;
}

static void send_watch_event(ZkServer *srv, sk_socket_t fd, ZkEventType evt, const char *path) {
    ProtocolBuffer b;
    proto_buf_init(&b);
    if (proto_put_u8(&b, ZK_OP_EVENT) &&
        proto_put_u8(&b, (uint8_t)evt) &&
        proto_put_string(&b, path ? path : "/")) {
        send_frame_to_fd(srv, fd, &b);
    }
    freeProtocolBuffer(&b);
}

static int is_path_match_or_descendant(const char *watch_path, const char *target_path, int recursive) {
    if (strcmp(watch_path, target_path) == 0) return 1;
    if (!recursive) return 0;
    if (strcmp(watch_path, "/") == 0) return 1;
    size_t wlen = strlen(watch_path);
    return strncmp(target_path, watch_path, wlen) == 0 && target_path[wlen] == '/';
}

void zk_notify_persistent_watches(ZkServer *srv, const char *target_path, ZkEventType evt) {
    if (!srv || !target_path) return;
    for (size_t i = 0; i < srv->pwatch_count; ++i) {
        const ZkPersistentWatch *pw = &srv->pwatches[i];
        if (is_path_match_or_descendant(pw->path, target_path, pw->recursive)) {
            send_watch_event(srv, pw->fd, evt, target_path);
        }
    }
}

void zk_trigger_watches(ZkServer *srv, ZNode *n, int is_child_watch, ZkEventType evt, sk_socket_t exclude_fd) {
    if (!n || n->watch_count == 0) return;
    size_t kept = 0;
    for (size_t i = 0; i < n->watch_count; ++i) {
        if (n->watches[i].is_child_watch == is_child_watch) {
            if (n->watches[i].fd != exclude_fd) send_watch_event(srv, n->watches[i].fd, evt, n->full_path);
        } else {
            n->watches[kept++] = n->watches[i];
        }
    }
    n->watch_count = kept;
}

void zk_remove_watches_for_fd(ZkServer *srv, ZNode *n, sk_socket_t fd) {
    if (srv && n == srv->root) {
        size_t pkept = 0;
        for (size_t i = 0; i < srv->pwatch_count; ++i) {
            if (srv->pwatches[i].fd != fd) srv->pwatches[pkept++] = srv->pwatches[i];
        }
        srv->pwatch_count = pkept;
    }
    if (!n) return;
    size_t kept = 0;
    for (size_t i = 0; i < n->watch_count; ++i) {
        if (n->watches[i].fd != fd) n->watches[kept++] = n->watches[i];
    }
    n->watch_count = kept;
    for (ZNode *c = n->child; c != NULL; c = c->sibling) zk_remove_watches_for_fd(NULL, c, fd);
}

void zk_maybe_cleanup_container(ZkServer *srv, ZNode *node) {
    while (node && node->parent && node->mode == ZK_MODE_CONTAINER &&
           node->had_children && node->child == NULL) {
        ZNode *parent = node->parent;
        char cpath[512];
        strncpy(cpath, node->full_path, sizeof(cpath) - 1);
        cpath[sizeof(cpath) - 1] = '\0';

        zk_unlink_from_parent(parent, node);
        zk_trigger_watches(srv, node, 0, ZK_EVT_NODE_DELETED, SK_INVALID_SOCKET);
        zk_notify_persistent_watches(srv, cpath, ZK_EVT_NODE_DELETED);
        zk_znode_free_tree(srv, node);
        zk_trigger_watches(srv, parent, 1, ZK_EVT_CHILDREN_CHANGED, SK_INVALID_SOCKET);
        node = parent;
    }
}

void zk_cleanup_ephemeral_recursive(ZkServer *srv, ZNode *parent, sk_socket_t owner) {
    if (!parent) return;
    ZNode *prev = NULL, *curr = parent->child;
    int removed_child = 0;
    while (curr) {
        ZNode *next = curr->sibling;
        if (curr->ephemeral_owner == owner) {
            if (prev) prev->sibling = next; else parent->child = next;
            curr->sibling = NULL;
            char cpath[512];
            strncpy(cpath, curr->full_path, sizeof(cpath) - 1);
            cpath[sizeof(cpath) - 1] = '\0';
            zk_trigger_watches(srv, curr, 0, ZK_EVT_NODE_DELETED, owner);
            zk_notify_persistent_watches(srv, cpath, ZK_EVT_NODE_DELETED);
            zk_znode_free_tree(srv, curr);
            removed_child = 1;
        } else {
            int was_container = (curr->mode == ZK_MODE_CONTAINER);
            zk_cleanup_ephemeral_recursive(srv, curr, owner);
            if (was_container) {
                int still_there = 0;
                for (ZNode *s = parent->child; s; s = s->sibling) { if (s == curr) { still_there = 1; break; } }
                if (still_there) prev = curr;
            } else {
                prev = curr;
            }
        }
        curr = next;
    }
    if (removed_child) {
        zk_trigger_watches(srv, parent, 1, ZK_EVT_CHILDREN_CHANGED, owner);
        zk_maybe_cleanup_container(srv, parent);
    }
}

void zk_sweep_expired_ttl_nodes(ZkServer *srv, uint64_t now_ms) {
    size_t i = 0;
    while (i < srv->ttl_count) {
        ZNode *n = srv->ttl_nodes[i];
        if (n->ttl_ms > 0 && (now_ms - n->last_modified_ms) >= n->ttl_ms) {
            ZNode *parent = n->parent;
            char cpath[512];
            strncpy(cpath, n->full_path, sizeof(cpath) - 1);
            cpath[sizeof(cpath) - 1] = '\0';

            if (parent) zk_unlink_from_parent(parent, n);
            zk_trigger_watches(srv, n, 0, ZK_EVT_NODE_DELETED, SK_INVALID_SOCKET);
            zk_notify_persistent_watches(srv, cpath, ZK_EVT_NODE_DELETED);
            zk_znode_free_tree(srv, n);
            if (parent) {
                zk_trigger_watches(srv, parent, 1, ZK_EVT_CHILDREN_CHANGED, SK_INVALID_SOCKET);
                zk_maybe_cleanup_container(srv, parent);
            }
        } else {
            i++;
        }
    }
}
