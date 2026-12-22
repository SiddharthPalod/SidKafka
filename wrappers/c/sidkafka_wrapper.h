/*
 * sidkafka_wrapper.h - Single-header zero-dependency C/C++ wrapper for SidKafka (:9092).
 *
 * Usage in ONE .c/.cpp file:
 *   #define SIDKAFKA_IMPLEMENTATION
 *   #include "sidkafka_wrapper.h"
 *
 * On Windows, link with ws2_32.lib (e.g. #pragma comment(lib, "ws2_32.lib")).
 */
#ifndef SIDKAFKA_WRAPPER_H
#define SIDKAFKA_WRAPPER_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct SidKafkaClient SidKafkaClient;

SidKafkaClient *skw_connect(const char *host, uint16_t port, const char *token, const char *ns);
void skw_close(SidKafkaClient *c);
int skw_create_topic(SidKafkaClient *c, const char *topic, int32_t partitions, int16_t rf);
int64_t skw_produce(SidKafkaClient *c, const char *topic, int32_t partition, const void *data, uint32_t len);
int64_t skw_produce_batch(SidKafkaClient *c, const char *topic, int32_t partition,
                          const void *const *ptrs, const uint32_t *lens, uint32_t count);
/* Fetches up to 1 message starting at offset (convenience wrapper). Caller must free(*out_data). */
int skw_fetch_one(SidKafkaClient *c, const char *topic, int32_t partition, int64_t offset,
                  int64_t *out_offset, void **out_data, uint32_t *out_len);
int skw_commit_offset(SidKafkaClient *c, const char *group, const char *topic, int32_t partition, int64_t offset);
int64_t skw_fetch_offset(SidKafkaClient *c, const char *group, const char *topic, int32_t partition);
int skw_leave_group(SidKafkaClient *c, const char *group, const char *member_id);

#ifdef __cplusplus
}
#endif

#ifdef SIDKAFKA_IMPLEMENTATION

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#pragma comment(lib, "ws2_32.lib")
typedef SOCKET skw_sock_t;
#define SKW_INV_SOCK INVALID_SOCKET
#define skw_sock_close(s) closesocket(s)
#else
#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
typedef int skw_sock_t;
#define SKW_INV_SOCK (-1)
#define skw_sock_close(s) close(s)
#endif

struct SidKafkaClient {
    skw_sock_t sock;
    char ns[128];
};

static int skw_send_all(skw_sock_t s, const void *buf, size_t len) {
    const char *p = (const char *)buf;
    size_t sent = 0;
    while (sent < len) {
        int n = send(s, p + sent, (int)(len - sent), 0);
        if (n <= 0) return -1;
        sent += (size_t)n;
    }
    return 0;
}

static int skw_recv_all(skw_sock_t s, void *buf, size_t len) {
    char *p = (char *)buf;
    size_t got = 0;
    while (got < len) {
        int n = recv(s, p + got, (int)(len - got), 0);
        if (n <= 0) return -1;
        got += (size_t)n;
    }
    return 0;
}

static void skw_put_u16(uint8_t *p, uint16_t v) { p[0] = (uint8_t)(v >> 8); p[1] = (uint8_t)(v & 0xff); }
static void skw_put_u32(uint8_t *p, uint32_t v) {
    p[0] = (uint8_t)(v >> 24); p[1] = (uint8_t)(v >> 16); p[2] = (uint8_t)(v >> 8); p[3] = (uint8_t)(v & 0xff);
}
static void skw_put_u64(uint8_t *p, uint64_t v) {
    for (int i = 0; i < 8; ++i) p[i] = (uint8_t)((v >> ((7 - i) * 8)) & 0xff);
}
static uint16_t skw_get_u16(const uint8_t *p) { return (uint16_t)(((uint16_t)p[0] << 8) | p[1]); }
static uint32_t skw_get_u32(const uint8_t *p) {
    return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) | ((uint32_t)p[2] << 8) | p[3];
}
static uint64_t skw_get_u64(const uint8_t *p) {
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) v = (v << 8) | p[i];
    return v;
}

static void skw_full_topic(const SidKafkaClient *c, const char *topic, char *out, size_t cap) {
    size_t nlen = strlen(c->ns);
    if (nlen > 0 && !(strncmp(topic, c->ns, nlen) == 0 && topic[nlen] == '.')) {
        snprintf(out, cap, "%s.%s", c->ns, topic);
    } else {
        snprintf(out, cap, "%s", topic);
    }
}

static int skw_rpc(SidKafkaClient *c, const uint8_t *req, uint32_t req_len, uint8_t **out_resp, uint32_t *out_len) {
    uint8_t hdr[4];
    skw_put_u32(hdr, req_len);
    if (skw_send_all(c->sock, hdr, 4) != 0) return -1;
    if (skw_send_all(c->sock, req, req_len) != 0) return -1;
    if (skw_recv_all(c->sock, hdr, 4) != 0) return -1;
    uint32_t rlen = skw_get_u32(hdr);
    if (rlen > (32U * 1024U * 1024U)) return -1;
    uint8_t *rbuf = (uint8_t *)malloc(rlen + 1);
    if (!rbuf) return -1;
    if (rlen > 0 && skw_recv_all(c->sock, rbuf, rlen) != 0) {
        free(rbuf);
        return -1;
    }
    rbuf[rlen] = 0;
    if (out_resp) *out_resp = rbuf; else free(rbuf);
    if (out_len) *out_len = rlen;
    return 0;
}

SidKafkaClient *skw_connect(const char *host, uint16_t port, const char *token, const char *ns) {
#ifdef _WIN32
    WSADATA wsa;
    WSAStartup(MAKEWORD(2, 2), &wsa);
#endif
    struct addrinfo hints, *res = NULL;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%u", (unsigned)(port ? port : 9092));
    if (getaddrinfo((host && host[0]) ? host : "127.0.0.1", port_str, &hints, &res) != 0) return NULL;

    skw_sock_t s = SKW_INV_SOCK;
    for (struct addrinfo *p = res; p; p = p->ai_next) {
        s = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
        if (s == SKW_INV_SOCK) continue;
        if (connect(s, p->ai_addr, (int)p->ai_addrlen) == 0) break;
        skw_sock_close(s);
        s = SKW_INV_SOCK;
    }
    freeaddrinfo(res);
    if (s == SKW_INV_SOCK) return NULL;

    int flag = 1;
    setsockopt(s, IPPROTO_TCP, TCP_NODELAY, (const char *)&flag, sizeof(flag));

    SidKafkaClient *c = (SidKafkaClient *)calloc(1, sizeof(SidKafkaClient));
    if (!c) { skw_sock_close(s); return NULL; }
    c->sock = s;
    if (ns && ns[0]) snprintf(c->ns, sizeof(c->ns), "%s", ns);

    if (token && token[0]) {
        uint16_t tlen = (uint16_t)strlen(token);
        uint8_t *req = (uint8_t *)malloc(3 + tlen);
        req[0] = 0x0d;
        skw_put_u16(req + 1, tlen);
        memcpy(req + 3, token, tlen);
        uint8_t *resp = NULL;
        uint32_t rlen = 0;
        int rc = skw_rpc(c, req, 3 + tlen, &resp, &rlen);
        free(req);
        int ok = (rc == 0 && rlen >= 5 && resp[0] == 0x1d && (int32_t)skw_get_u32(resp + 1) == 0);
        free(resp);
        if (!ok) { skw_close(c); return NULL; }
    }
    return c;
}

void skw_close(SidKafkaClient *c) {
    if (!c) return;
    if (c->sock != SKW_INV_SOCK) skw_sock_close(c->sock);
    free(c);
}

int skw_create_topic(SidKafkaClient *c, const char *topic, int32_t partitions, int16_t rf) {
    if (!c || !topic) return -1;
    char full[256];
    skw_full_topic(c, topic, full, sizeof(full));
    uint16_t tlen = (uint16_t)strlen(full);
    uint8_t *req = (uint8_t *)malloc(1 + 2 + tlen + 4 + 2);
    req[0] = 0x04;
    skw_put_u16(req + 1, tlen);
    memcpy(req + 3, full, tlen);
    skw_put_u32(req + 3 + tlen, (uint32_t)partitions);
    skw_put_u16(req + 7 + tlen, (uint16_t)rf);
    uint8_t *resp = NULL;
    uint32_t rlen = 0;
    int rc = skw_rpc(c, req, 9 + tlen, &resp, &rlen);
    free(req);
    int ok = (rc == 0 && rlen >= 5 && resp[0] == 0x14 && (int32_t)skw_get_u32(resp + 1) == 0) ? 0 : -1;
    free(resp);
    return ok;
}

int64_t skw_produce(SidKafkaClient *c, const char *topic, int32_t partition, const void *data, uint32_t len) {
    if (!c || !topic) return -1;
    char full[256];
    skw_full_topic(c, topic, full, sizeof(full));
    uint16_t tlen = (uint16_t)strlen(full);
    uint32_t req_len = 1 + 2 + tlen + 4 + 4 + len;
    uint8_t *req = (uint8_t *)malloc(req_len);
    req[0] = 0x01;
    skw_put_u16(req + 1, tlen);
    memcpy(req + 3, full, tlen);
    skw_put_u32(req + 3 + tlen, (uint32_t)partition);
    skw_put_u32(req + 7 + tlen, len);
    if (len > 0 && data) memcpy(req + 11 + tlen, data, len);
    uint8_t *resp = NULL;
    uint32_t rlen = 0;
    int rc = skw_rpc(c, req, req_len, &resp, &rlen);
    free(req);
    int64_t off = -1;
    if (rc == 0 && rlen >= 13 && resp[0] == 0x11 && (int32_t)skw_get_u32(resp + 9) == 0) {
        off = (int64_t)skw_get_u64(resp + 1);
    }
    free(resp);
    return off;
}

int skw_fetch_one(SidKafkaClient *c, const char *topic, int32_t partition, int64_t offset,
                  int64_t *out_offset, void **out_data, uint32_t *out_len) {
    if (!c || !topic) return -1;
    if (out_data) *out_data = NULL;
    if (out_len) *out_len = 0;
    char full[256];
    skw_full_topic(c, topic, full, sizeof(full));
    uint16_t tlen = (uint16_t)strlen(full);
    uint32_t req_len = 1 + 2 + tlen + 4 + 8 + 4;
    uint8_t *req = (uint8_t *)malloc(req_len);
    req[0] = 0x02;
    skw_put_u16(req + 1, tlen);
    memcpy(req + 3, full, tlen);
    skw_put_u32(req + 3 + tlen, (uint32_t)partition);
    skw_put_u64(req + 7 + tlen, (uint64_t)offset);
    skw_put_u32(req + 15 + tlen, 65536);
    uint8_t *resp = NULL;
    uint32_t rlen = 0;
    int rc = skw_rpc(c, req, req_len, &resp, &rlen);
    free(req);
    if (rc != 0 || rlen < 11 || resp[0] != 0x12 || (int32_t)skw_get_u32(resp + 1) != 0) {
        free(resp);
        return -1;
    }
    uint16_t err_msg_len = skw_get_u16(resp + 5);
    size_t pos = 7 + err_msg_len;
    if (pos + 4 > rlen) { free(resp); return -1; }
    uint32_t cnt = skw_get_u32(resp + pos);
    pos += 4;
    if (cnt == 0) { free(resp); return 0; }
    if (pos + 12 > rlen) { free(resp); return -1; }
    int64_t moff = (int64_t)skw_get_u64(resp + pos);
    uint32_t mlen = skw_get_u32(resp + pos + 8);
    pos += 12;
    if (pos + mlen > rlen) { free(resp); return -1; }
    if (out_offset) *out_offset = moff;
    if (out_len) *out_len = mlen;
    if (out_data) {
        char *buf = (char *)malloc(mlen + 1);
        memcpy(buf, resp + pos, mlen);
        buf[mlen] = '\0';
        *out_data = buf;
    }
    free(resp);
    return 1;
}

int64_t skw_produce_batch(SidKafkaClient *c, const char *topic, int32_t partition,
                          const void *const *ptrs, const uint32_t *lens, uint32_t count) {
    if (!c || !topic || !ptrs || !lens || count == 0) return -1;
    char full[256];
    skw_full_topic(c, topic, full, sizeof(full));
    uint16_t tlen = (uint16_t)strlen(full);
    size_t req_len = 1 + 2 + tlen + 4 + 4;
    for (uint32_t i = 0; i < count; ++i) req_len += 4 + lens[i];
    uint8_t *req = (uint8_t *)malloc(req_len);
    if (!req) return -1;
    size_t pos = 0;
    req[pos++] = 0x07;
    skw_put_u16(req + pos, tlen); pos += 2;
    memcpy(req + pos, full, tlen); pos += tlen;
    skw_put_u32(req + pos, (uint32_t)partition); pos += 4;
    skw_put_u32(req + pos, count); pos += 4;
    for (uint32_t i = 0; i < count; ++i) {
        skw_put_u32(req + pos, lens[i]); pos += 4;
        if (lens[i] > 0 && ptrs[i]) memcpy(req + pos, ptrs[i], lens[i]);
        pos += lens[i];
    }
    uint8_t *resp = NULL; uint32_t rlen = 0;
    int rc = skw_rpc(c, req, (uint32_t)req_len, &resp, &rlen);
    free(req);
    int64_t off = -1;
    if (rc == 0 && rlen >= 13 && resp[0] == 0x11 && (int32_t)skw_get_u32(resp + 9) == 0) {
        off = (int64_t)skw_get_u64(resp + 1);
    }
    free(resp);
    return off;
}

int skw_commit_offset(SidKafkaClient *c, const char *group, const char *topic, int32_t partition, int64_t offset) {
    if (!c || !group || !topic) return -1;
    char full[256];
    skw_full_topic(c, topic, full, sizeof(full));
    uint16_t glen = (uint16_t)strlen(group), tlen = (uint16_t)strlen(full);
    uint32_t req_len = 1 + 2 + glen + 2 + tlen + 4 + 8;
    uint8_t *req = (uint8_t *)malloc(req_len);
    if (!req) return -1;
    size_t pos = 0;
    req[pos++] = 0x0a;
    skw_put_u16(req + pos, glen); pos += 2; memcpy(req + pos, group, glen); pos += glen;
    skw_put_u16(req + pos, tlen); pos += 2; memcpy(req + pos, full, tlen); pos += tlen;
    skw_put_u32(req + pos, (uint32_t)partition); pos += 4;
    skw_put_u64(req + pos, (uint64_t)offset);
    uint8_t *resp = NULL; uint32_t rlen = 0;
    int rc = skw_rpc(c, req, req_len, &resp, &rlen);
    free(req);
    int ok = (rc == 0 && rlen >= 5 && resp[0] == 0x1a && (int32_t)skw_get_u32(resp + 1) == 0) ? 0 : -1;
    free(resp);
    return ok;
}

int64_t skw_fetch_offset(SidKafkaClient *c, const char *group, const char *topic, int32_t partition) {
    if (!c || !group || !topic) return -1;
    char full[256];
    skw_full_topic(c, topic, full, sizeof(full));
    uint16_t glen = (uint16_t)strlen(group), tlen = (uint16_t)strlen(full);
    uint32_t req_len = 1 + 2 + glen + 2 + tlen + 4;
    uint8_t *req = (uint8_t *)malloc(req_len);
    if (!req) return -1;
    size_t pos = 0;
    req[pos++] = 0x0b;
    skw_put_u16(req + pos, glen); pos += 2; memcpy(req + pos, group, glen); pos += glen;
    skw_put_u16(req + pos, tlen); pos += 2; memcpy(req + pos, full, tlen); pos += tlen;
    skw_put_u32(req + pos, (uint32_t)partition);
    uint8_t *resp = NULL; uint32_t rlen = 0;
    int rc = skw_rpc(c, req, req_len, &resp, &rlen);
    free(req);
    int64_t off = 0;
    if (rc == 0 && rlen >= 13 && resp[0] == 0x1b && (int32_t)skw_get_u32(resp + 9) == 0) {
        off = (int64_t)skw_get_u64(resp + 1);
    }
    free(resp);
    return off >= 0 ? off : 0;
}

int skw_leave_group(SidKafkaClient *c, const char *group, const char *member_id) {
    if (!c || !group || !member_id) return -1;
    uint16_t glen = (uint16_t)strlen(group), mlen = (uint16_t)strlen(member_id);
    uint32_t req_len = 1 + 2 + glen + 2 + mlen;
    uint8_t *req = (uint8_t *)malloc(req_len);
    if (!req) return -1;
    size_t pos = 0;
    req[pos++] = 0x09;
    skw_put_u16(req + pos, glen); pos += 2; memcpy(req + pos, group, glen); pos += glen;
    skw_put_u16(req + pos, mlen); pos += 2; memcpy(req + pos, member_id, mlen);
    uint8_t *resp = NULL; uint32_t rlen = 0;
    int rc = skw_rpc(c, req, req_len, &resp, &rlen);
    free(req);
    int ok = (rc == 0 && rlen >= 5 && resp[0] == 0x19 && (int32_t)skw_get_u32(resp + 1) == 0) ? 0 : -1;
    free(resp);
    return ok;
}

#endif /* SIDKAFKA_IMPLEMENTATION */
#endif /* SIDKAFKA_WRAPPER_H */
