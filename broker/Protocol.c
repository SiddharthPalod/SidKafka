#include "protocol.h"

#include <stdlib.h>
#include <string.h>

void proto_buf_init(ProtocolBuffer *b) {
    memset(b, 0, sizeof(*b));
    b->capacity = SK_PROTO_INLINE_CAP;
}

void proto_buf_init_view(ProtocolBuffer *b, const uint8_t *data, size_t len) {
    memset(b, 0, sizeof(*b));
    b->data = (uint8_t *)data;
    b->length = len;
    b->capacity = len;
    b->is_view = 1;
}

void freeProtocolBuffer(ProtocolBuffer *b) {
    if (!b) return;
    if (b->heap_owned && b->data) free(b->data);
    memset(b, 0, sizeof(*b));
}

static int reserve(ProtocolBuffer *b, size_t extra) {
    if (b->is_view) return 0;
    if (!b->heap_owned && b->capacity == 0) b->capacity = SK_PROTO_INLINE_CAP;
    if (extra > SIZE_MAX - b->length) return 0;
    size_t need = b->length + extra;
    if (need <= b->capacity) return 1;

    size_t cap = b->capacity ? b->capacity : SK_PROTO_INLINE_CAP;
    while (cap < need) {
        if (cap > SIZE_MAX / 2) { cap = need; break; }
        cap *= 2;
    }

    uint8_t *p = NULL;
    if (b->heap_owned) {
        p = (uint8_t *)realloc(b->data, cap);
        if (!p) return 0;
    } else {
        p = (uint8_t *)malloc(cap);
        if (!p) return 0;
        if (b->length > 0) memcpy(p, b->inline_buf, b->length);
        b->heap_owned = 1;
    }
    b->data = p;
    b->capacity = cap;
    return 1;
}

int proto_put_bytes(ProtocolBuffer *b, const void *p, size_t n) {
    if (!reserve(b, n)) return 0;
    if (n > 0 && p) memcpy(proto_buf_data(b) + b->length, p, n);
    b->length += n;
    return 1;
}

int proto_put_u8(ProtocolBuffer *b, uint8_t v) { return proto_put_bytes(b, &v, 1); }

int proto_put_u16(ProtocolBuffer *b, uint16_t v) {
    uint8_t p[2] = {(uint8_t)(v >> 8), (uint8_t)v};
    return proto_put_bytes(b, p, 2);
}

int proto_put_u32(ProtocolBuffer *b, uint32_t v) {
    uint8_t p[4] = {(uint8_t)(v >> 24), (uint8_t)(v >> 16), (uint8_t)(v >> 8), (uint8_t)v};
    return proto_put_bytes(b, p, 4);
}

int proto_put_u64(ProtocolBuffer *b, uint64_t v) {
    uint8_t p[8];
    for (int i = 7; i >= 0; --i) { p[i] = (uint8_t)v; v >>= 8; }
    return proto_put_bytes(b, p, 8);
}

int proto_put_string(ProtocolBuffer *b, const char *s) {
    size_t n = s ? strlen(s) : 0;
    return n <= UINT16_MAX && proto_put_u16(b, (uint16_t)n) && proto_put_bytes(b, s, n);
}

int proto_get_bytes(ProtocolBuffer *b, void *out, size_t n) {
    if (!b || b->position > b->length || n > b->length - b->position) return 0;
    if (n > 0 && out) memcpy(out, proto_buf_cdata(b) + b->position, n);
    b->position += n;
    return 1;
}

int proto_get_u8(ProtocolBuffer *b, uint8_t *v) { return proto_get_bytes(b, v, 1); }

int proto_get_u16(ProtocolBuffer *b, uint16_t *v) {
    uint8_t p[2];
    if (!proto_get_bytes(b, p, 2)) return 0;
    *v = (uint16_t)(((uint16_t)p[0] << 8) | p[1]);
    return 1;
}

int proto_get_u32(ProtocolBuffer *b, uint32_t *v) {
    uint8_t p[4];
    if (!proto_get_bytes(b, p, 4)) return 0;
    *v = ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) | ((uint32_t)p[2] << 8) | p[3];
    return 1;
}

int proto_get_u64(ProtocolBuffer *b, uint64_t *v) {
    uint8_t p[8];
    if (!proto_get_bytes(b, p, 8)) return 0;
    uint64_t acc = 0;
    for (int i = 0; i < 8; ++i) acc = (acc << 8) | p[i];
    *v = acc;
    return 1;
}

char *proto_get_string(ProtocolBuffer *b) {
    uint16_t n;
    if (!proto_get_u16(b, &n) || (size_t)n > b->length - b->position) return NULL;
    char *s = (char *)malloc((size_t)n + 1);
    if (!s) return NULL;
    if (!proto_get_bytes(b, s, n)) { free(s); return NULL; }
    s[n] = '\0';
    return s;
}

int proto_send_frame(sk_socket_t sock, const ProtocolBuffer *b) {
    if (!b || b->length > SK_PROTO_MAX_FRAME) return -1;
    const uint8_t *ptr = proto_buf_cdata(b);
    if (b->length > 0 && !ptr) return -1;
    uint32_t len = (uint32_t)b->length;
    if (len <= SK_PROTO_INLINE_CAP) {
        uint8_t pkt[4 + SK_PROTO_INLINE_CAP];
        pkt[0] = (uint8_t)(len >> 24); pkt[1] = (uint8_t)(len >> 16);
        pkt[2] = (uint8_t)(len >> 8);  pkt[3] = (uint8_t)len;
        if (len > 0) memcpy(pkt + 4, ptr, len);
        return sk_send_all(sock, pkt, 4 + len);
    }
    uint8_t hdr[4] = {(uint8_t)(len >> 24), (uint8_t)(len >> 16), (uint8_t)(len >> 8), (uint8_t)len};
    if (sk_send_all(sock, hdr, 4) != 0) return -1;
    if (len > 0 && sk_send_all(sock, ptr, len) != 0) return -1;
    return 0;
}

int proto_recv_frame(sk_socket_t sock, ProtocolBuffer *out) {
    if (!out) return -1;
    proto_buf_init(out);
    uint8_t hdr[4] = {0};
    if (sk_recv_all(sock, hdr, 4) != 0) { freeProtocolBuffer(out); return -1; }
    uint32_t len = ((uint32_t)hdr[0] << 24) | ((uint32_t)hdr[1] << 16) | ((uint32_t)hdr[2] << 8) | hdr[3];
    if (len == 0 || len > SK_PROTO_MAX_FRAME || !reserve(out, len) ||
        sk_recv_all(sock, proto_buf_data(out), len) != 0) {
        freeProtocolBuffer(out);
        return -1;
    }
    out->length = len;
    out->position = 0;
    return 0;
}

int sendErrorResponse(sk_socket_t sock, const char *error_message) {
    ProtocolBuffer b;
    if (encodeErrorResponse(&b, -1, error_message ? error_message : "error") != 0) return -1;
    int rc = proto_send_frame(sock, &b);
    freeProtocolBuffer(&b);
    return rc;
}
