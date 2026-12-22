#include "zk_internal.h"

#include <stdlib.h>
#include <string.h>

#define ZK_WAL_HDR_SIZE 28U

static void wal_put_u16(uint8_t *p, uint16_t v) { p[0] = (uint8_t)(v >> 8); p[1] = (uint8_t)v; }
static void wal_put_u32(uint8_t *p, uint32_t v) {
    p[0] = (uint8_t)(v >> 24); p[1] = (uint8_t)(v >> 16); p[2] = (uint8_t)(v >> 8); p[3] = (uint8_t)v;
}
static void wal_put_u64(uint8_t *p, uint64_t v) {
    for (int i = 0; i < 8; ++i) p[i] = (uint8_t)((v >> ((7 - i) * 8)) & 0xff);
}
static uint16_t wal_get_u16(const uint8_t *p) { return (uint16_t)(((uint16_t)p[0] << 8) | p[1]); }
static uint32_t wal_get_u32(const uint8_t *p) {
    return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) | ((uint32_t)p[2] << 8) | p[3];
}
static uint64_t wal_get_u64(const uint8_t *p) {
    uint64_t v = 0; for (int i = 0; i < 8; ++i) v = (v << 8) | p[i]; return v;
}

void zk_wal_append_locked(ZkServer *srv, uint8_t op, uint8_t mode, uint64_t ttl_ms,
                          const char *path, const char *data, uint32_t dlen) {
    if (!srv->wal_file || !path) return;
    uint16_t plen = (uint16_t)strlen(path);
    size_t body_len = 1 + 1 + 8 + 2 + 4 + plen + dlen;
    uint8_t *buf = (uint8_t *)malloc(8 + 4 + body_len);
    if (!buf) return;

    uint64_t zxid = ++srv->next_zxid;
    wal_put_u64(buf, zxid);
    uint8_t *body = buf + 8;
    body[0] = op;
    body[1] = mode;
    wal_put_u64(body + 2, ttl_ms);
    wal_put_u16(body + 10, plen);
    wal_put_u32(body + 12, dlen);
    memcpy(body + 16, path, plen);
    if (dlen > 0 && data) memcpy(body + 16 + plen, data, dlen);

    uint32_t crc = sk_crc32(body, 16 + plen + dlen);
    uint8_t hdr[ZK_WAL_HDR_SIZE];
    memcpy(hdr, buf, 24);
    wal_put_u32(hdr + 24, crc);
    fwrite(hdr, 1, ZK_WAL_HDR_SIZE, srv->wal_file);
    if (plen > 0) fwrite(path, 1, plen, srv->wal_file);
    if (dlen > 0 && data) fwrite(data, 1, dlen, srv->wal_file);
    fflush(srv->wal_file);
    free(buf);
}

static void replay_wal_entry(ZkServer *srv, uint8_t op, uint8_t mode, uint64_t ttl_ms,
                             const char *path, const char *data, uint32_t dlen) {
    if (op == ZK_OP_CREATE) {
        char ppath[512], leaf[128];
        if (zk_split_parent_leaf(path, ppath, sizeof(ppath), leaf, sizeof(leaf)) == 0) {
            ZNode *parent = zk_znode_find(srv, ppath);
            if (parent && !zk_znode_find(srv, path)) {
                zk_znode_create(srv, leaf, path, data, dlen, (ZkCreateMode)mode, ttl_ms, SK_INVALID_SOCKET, parent);
            }
        }
    } else if (op == ZK_OP_CREATE_PATH) {
        zk_create_path_locked(srv, path, 0);
    } else if (op == ZK_OP_SET) {
        ZNode *n = zk_znode_find(srv, path);
        if (n) zk_znode_set_payload(n, data, dlen);
    } else if (op == ZK_OP_DELETE) {
        ZNode *n = zk_znode_find(srv, path);
        if (n && n->parent) {
            zk_unlink_from_parent(n->parent, n);
            zk_znode_free_tree(srv, n);
        }
    } else if (op == ZK_OP_RECONFIG) {
        ZNode *cfg = zk_znode_find(srv, "/zookeeper/config");
        if (cfg) zk_znode_set_payload(cfg, data, dlen);
    }
}

int zk_server_set_wal(ZkServer *srv, const char *wal_path) {
    if (!srv || !wal_path || !wal_path[0]) return -1;
    sk_rwlock_wrlock(&srv->rwlock);
    if (srv->wal_file) { fclose(srv->wal_file); srv->wal_file = NULL; }

    FILE *rf = fopen(wal_path, "rb");
    if (rf) {
        uint8_t hdr[ZK_WAL_HDR_SIZE];
        while (fread(hdr, 1, ZK_WAL_HDR_SIZE, rf) == ZK_WAL_HDR_SIZE) {
            uint64_t zxid = wal_get_u64(hdr);
            uint8_t op = hdr[8], mode = hdr[9];
            uint64_t ttl_ms = wal_get_u64(hdr + 10);
            uint16_t plen = wal_get_u16(hdr + 18);
            uint32_t dlen = wal_get_u32(hdr + 20);
            uint32_t expected_crc = wal_get_u32(hdr + 24);
            if (plen == 0 || plen > 1024 || dlen > 1024 * 1024) break;

            uint8_t *verify = (uint8_t *)malloc(16 + plen + dlen);
            if (!verify) break;
            memcpy(verify, hdr + 8, 16);
            if (fread(verify + 16, 1, plen + dlen, rf) != (size_t)(plen + dlen) ||
                sk_crc32(verify, 16 + plen + dlen) != expected_crc) {
                free(verify);
                break;
            }
            char *path = (char *)malloc((size_t)plen + 1);
            if (!path) { free(verify); break; }
            memcpy(path, verify + 16, plen);
            path[plen] = '\0';
            replay_wal_entry(srv, op, mode, ttl_ms, path, (const char *)(verify + 16 + plen), dlen);
            if (zxid > srv->next_zxid) srv->next_zxid = zxid;
            free(path);
            free(verify);
        }
        fclose(rf);
    }

    srv->wal_file = fopen(wal_path, "ab");
    sk_rwlock_wrunlock(&srv->rwlock);
    return srv->wal_file ? 0 : -1;
}
