#include "platform.h"

#include <stdlib.h>
#include <string.h>

#ifndef _WIN32
#include <fcntl.h>
#ifdef __linux__
#include <sys/sendfile.h>
#endif
#endif

int sk_net_init(void) {
#ifdef _WIN32
    WSADATA wsa;
    return WSAStartup(MAKEWORD(2, 2), &wsa) == 0 ? 0 : -1;
#else
    return 0;
#endif
}

void sk_net_cleanup(void) {
#ifdef _WIN32
    WSACleanup();
#endif
}

void sk_socket_close(sk_socket_t sock) {
    if (sock == SK_INVALID_SOCKET) return;
#ifdef _WIN32
    closesocket(sock);
#else
    close(sock);
#endif
}

int sk_socket_set_nodelay(sk_socket_t sock, int enable) {
    int flag = enable ? 1 : 0;
    return setsockopt(sock, IPPROTO_TCP, TCP_NODELAY, (const char *)&flag, sizeof(flag));
}

int sk_socket_set_reuseaddr(sk_socket_t sock, int enable) {
    int flag = enable ? 1 : 0;
    return setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, (const char *)&flag, sizeof(flag));
}

int sk_socket_set_nonblocking(sk_socket_t sock, int nonblocking) {
#ifdef _WIN32
    u_long mode = nonblocking ? 1 : 0;
    return ioctlsocket(sock, FIONBIO, &mode);
#else
    int flags = fcntl(sock, F_GETFL, 0);
    if (flags < 0) return -1;
    if (nonblocking) flags |= O_NONBLOCK;
    else flags &= ~O_NONBLOCK;
    return fcntl(sock, F_SETFL, flags);
#endif
}

int sk_socket_set_timeout(sk_socket_t sock, int timeout_ms) {
#ifdef _WIN32
    DWORD tv = (DWORD)(timeout_ms > 0 ? timeout_ms : 0);
    if (setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, (const char *)&tv, sizeof(tv)) != 0) return -1;
    return setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, (const char *)&tv, sizeof(tv)) == 0 ? 0 : -1;
#else
    struct timeval tv = { timeout_ms / 1000, (timeout_ms % 1000) * 1000 };
    if (setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv)) != 0) return -1;
    return setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv)) == 0 ? 0 : -1;
#endif
}

int sk_socket_last_error(void) {
#ifdef _WIN32
    return WSAGetLastError();
#else
    return errno;
#endif
}

int sk_socket_is_wouldblock(int err) {
#ifdef _WIN32
    return err == WSAEWOULDBLOCK || err == WSAEINPROGRESS;
#else
    return err == EAGAIN || err == EWOULDBLOCK || err == EINPROGRESS;
#endif
}

sk_socket_t sk_tcp_listen(const char *host, uint16_t port, int backlog, uint16_t *bound_port) {
    sk_socket_t fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd == SK_INVALID_SOCKET) return SK_INVALID_SOCKET;
    sk_socket_set_reuseaddr(fd, 1);

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (!host || strcmp(host, "0.0.0.0") == 0 || strcmp(host, "") == 0) addr.sin_addr.s_addr = htonl(INADDR_ANY);
    else if (strcmp(host, "localhost") == 0) addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    else if (inet_pton(AF_INET, host, &addr.sin_addr) != 1) addr.sin_addr.s_addr = htonl(INADDR_ANY);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0 ||
        listen(fd, backlog > 0 ? backlog : 16) != 0) {
        sk_socket_close(fd);
        return SK_INVALID_SOCKET;
    }
    if (bound_port) {
        struct sockaddr_in actual;
#ifdef _WIN32
        int len = sizeof(actual);
#else
        socklen_t len = sizeof(actual);
#endif
        if (getsockname(fd, (struct sockaddr *)&actual, &len) == 0) *bound_port = ntohs(actual.sin_port);
    }
    return fd;
}

sk_socket_t sk_tcp_connect(const char *host, uint16_t port, int timeout_ms) {
    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%u", (unsigned)port);
    struct addrinfo hints, *res = NULL;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo((host && host[0]) ? host : "127.0.0.1", port_str, &hints, &res) != 0 || !res) {
        return SK_INVALID_SOCKET;
    }

    sk_socket_t fd = SK_INVALID_SOCKET;
    for (struct addrinfo *p = res; p != NULL; p = p->ai_next) {
        fd = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
        if (fd == SK_INVALID_SOCKET) continue;
        if (timeout_ms > 0) sk_socket_set_nonblocking(fd, 1);
        if (connect(fd, p->ai_addr, (int)p->ai_addrlen) != 0) {
            if (timeout_ms > 0 && sk_socket_is_wouldblock(sk_socket_last_error())) {
                sk_pollfd_t pfd = { fd, POLLOUT, 0 };
                int pr = sk_poll(&pfd, 1, timeout_ms), so_err = 0;
#ifdef _WIN32
                int slen = sizeof(so_err);
                getsockopt(fd, SOL_SOCKET, SO_ERROR, (char *)&so_err, &slen);
#else
                socklen_t slen = sizeof(so_err);
                getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_err, &slen);
#endif
                if (pr <= 0 || (pfd.revents & (POLLERR | POLLHUP)) || so_err != 0) {
                    sk_socket_close(fd); fd = SK_INVALID_SOCKET; continue;
                }
            } else {
                sk_socket_close(fd); fd = SK_INVALID_SOCKET; continue;
            }
        }
        if (timeout_ms > 0) { sk_socket_set_nonblocking(fd, 0); sk_socket_set_timeout(fd, timeout_ms); }
        sk_socket_set_nodelay(fd, 1);
        break;
    }
    freeaddrinfo(res);
    return fd;
}

int sk_send_all(sk_socket_t sock, const void *buf, size_t len) {
    const uint8_t *p = (const uint8_t *)buf;
    size_t sent = 0;
    while (sent < len) {
        int chunk = (int)((len - sent) > 0x7fffffffU ? 0x7fffffffU : (len - sent));
        int n = (int)send(sock, (const char *)(p + sent), chunk, 0);
        if (n < 0) {
#ifndef _WIN32
            if (sk_socket_last_error() == EINTR) continue;
#endif
            return -1;
        }
        if (n == 0) return -1;
        sent += (size_t)n;
    }
    return 0;
}

int sk_recv_all(sk_socket_t sock, void *buf, size_t len) {
    uint8_t *p = (uint8_t *)buf;
    size_t recvd = 0;
    while (recvd < len) {
        int chunk = (int)((len - recvd) > 0x7fffffffU ? 0x7fffffffU : (len - recvd));
        int n = (int)recv(sock, (char *)(p + recvd), chunk, 0);
        if (n < 0) {
#ifndef _WIN32
            if (sk_socket_last_error() == EINTR) continue;
#endif
            return -1;
        }
        if (n == 0) return -1;
        recvd += (size_t)n;
    }
    return 0;
}

int sk_sendfile(sk_socket_t sock, FILE *f, uint64_t offset, size_t len) {
    if (!f || len == 0) return 0;
#ifdef __linux__
    int fd = fileno(f);
    off_t off = (off_t)offset;
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = sendfile(sock, fd, &off, len - sent);
        if (n < 0) { if (errno == EINTR) continue; break; }
        if (n == 0) break;
        sent += (size_t)n;
    }
    if (sent == len) return 0;
#endif
    uint8_t buf[16384];
    for (size_t done = 0; done < len; ) {
        size_t chunk = (len - done) > sizeof(buf) ? sizeof(buf) : (len - done);
        if (sk_pread_file(f, offset + done, buf, chunk) != 0) return -1;
        if (sk_send_all(sock, buf, chunk) != 0) return -1;
        done += chunk;
    }
    return 0;
}
