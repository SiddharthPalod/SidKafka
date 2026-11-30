#include "platform.h"

#include <stdlib.h>
#include <string.h>

#ifdef _WIN32
#include <direct.h>
#include <sys/stat.h>
#else
#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <time.h>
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
    if (setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, (const char *)&tv, sizeof(tv)) != 0) return -1;
    return 0;
#else
    struct timeval tv;
    tv.tv_sec = timeout_ms / 1000;
    tv.tv_usec = (timeout_ms % 1000) * 1000;
    if (setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv)) != 0) return -1;
    if (setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv)) != 0) return -1;
    return 0;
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
    if (!host || strcmp(host, "0.0.0.0") == 0 || strcmp(host, "") == 0) {
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
    } else if (strcmp(host, "localhost") == 0) {
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    } else if (inet_pton(AF_INET, host, &addr.sin_addr) != 1) {
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
    }

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        sk_socket_close(fd);
        return SK_INVALID_SOCKET;
    }

    if (listen(fd, backlog > 0 ? backlog : 16) != 0) {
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
        if (getsockname(fd, (struct sockaddr *)&actual, &len) == 0) {
            *bound_port = ntohs(actual.sin_port);
        }
    }

    return fd;
}

sk_socket_t sk_tcp_connect(const char *host, uint16_t port, int timeout_ms) {
    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%u", (unsigned)port);

    struct addrinfo hints;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;

    struct addrinfo *res = NULL;
    const char *target = (host && host[0]) ? host : "127.0.0.1";
    if (getaddrinfo(target, port_str, &hints, &res) != 0 || !res) {
        return SK_INVALID_SOCKET;
    }

    sk_socket_t fd = SK_INVALID_SOCKET;
    for (struct addrinfo *p = res; p != NULL; p = p->ai_next) {
        fd = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
        if (fd == SK_INVALID_SOCKET) continue;

        if (timeout_ms > 0) {
            sk_socket_set_nonblocking(fd, 1);
        }
        int crc = connect(fd, p->ai_addr, (int)p->ai_addrlen);
        if (crc != 0) {
            if (timeout_ms > 0 && sk_socket_is_wouldblock(sk_socket_last_error())) {
                sk_pollfd_t pfd;
                pfd.fd = fd;
                pfd.events = POLLOUT;
                pfd.revents = 0;
                int pr = sk_poll(&pfd, 1, timeout_ms);
                int so_err = 0;
#ifdef _WIN32
                int slen = sizeof(so_err);
                getsockopt(fd, SOL_SOCKET, SO_ERROR, (char *)&so_err, &slen);
#else
                socklen_t slen = sizeof(so_err);
                getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_err, &slen);
#endif
                if (pr <= 0 || (pfd.revents & (POLLERR | POLLHUP)) || so_err != 0) {
                    sk_socket_close(fd);
                    fd = SK_INVALID_SOCKET;
                    continue;
                }
            } else {
                sk_socket_close(fd);
                fd = SK_INVALID_SOCKET;
                continue;
            }
        }
        if (timeout_ms > 0) {
            sk_socket_set_nonblocking(fd, 0);
            sk_socket_set_timeout(fd, timeout_ms);
        }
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
            int err = sk_socket_last_error();
#ifndef _WIN32
            if (err == EINTR) continue;
#endif
            (void)err;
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
            int err = sk_socket_last_error();
#ifndef _WIN32
            if (err == EINTR) continue;
#endif
            (void)err;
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
        if (n < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (n == 0) break;
        sent += (size_t)n;
    }
    if (sent == len) return 0;
#endif
    /* Zero-allocation 16KB stack-buffer fallback (Windows / non-Linux / partial sendfile) */
    uint8_t buf[16384];
    size_t done = 0;
    while (done < len) {
        size_t chunk = (len - done) > sizeof(buf) ? sizeof(buf) : (len - done);
        if (sk_pread_file(f, offset + done, buf, chunk) != 0) return -1;
        if (sk_send_all(sock, buf, chunk) != 0) return -1;
        done += chunk;
    }
    return 0;
}

/* Threading */
#ifdef _WIN32
typedef struct {
    sk_thread_fn fn;
    void *arg;
} win_thread_start_t;

static DWORD WINAPI win_thread_trampoline(LPVOID param) {
    win_thread_start_t *s = (win_thread_start_t *)param;
    sk_thread_fn fn = s->fn;
    void *arg = s->arg;
    free(s);
    fn(arg);
    return 0;
}

int sk_thread_create(sk_thread_t *t, sk_thread_fn fn, void *arg) {
    win_thread_start_t *s = (win_thread_start_t *)malloc(sizeof(*s));
    if (!s) return -1;
    s->fn = fn;
    s->arg = arg;
    HANDLE h = CreateThread(NULL, 0, win_thread_trampoline, s, 0, NULL);
    if (!h) {
        free(s);
        return -1;
    }
    *t = h;
    return 0;
}

int sk_thread_join(sk_thread_t t) {
    if (!t) return -1;
    WaitForSingleObject(t, INFINITE);
    CloseHandle(t);
    return 0;
}

void sk_mutex_init(sk_mutex_t *m) { InitializeCriticalSection(m); }
void sk_mutex_destroy(sk_mutex_t *m) { DeleteCriticalSection(m); }
void sk_mutex_lock(sk_mutex_t *m) { EnterCriticalSection(m); }
void sk_mutex_unlock(sk_mutex_t *m) { LeaveCriticalSection(m); }

void sk_rwlock_init(sk_rwlock_t *rw) { InitializeSRWLock(rw); }
void sk_rwlock_destroy(sk_rwlock_t *rw) { (void)rw; }
void sk_rwlock_rdlock(sk_rwlock_t *rw) { AcquireSRWLockShared(rw); }
void sk_rwlock_rdunlock(sk_rwlock_t *rw) { ReleaseSRWLockShared(rw); }
void sk_rwlock_wrlock(sk_rwlock_t *rw) { AcquireSRWLockExclusive(rw); }
void sk_rwlock_wrunlock(sk_rwlock_t *rw) { ReleaseSRWLockExclusive(rw); }

void sk_cond_init(sk_cond_t *c) { InitializeConditionVariable(c); }
void sk_cond_destroy(sk_cond_t *c) { (void)c; }
void sk_cond_wait(sk_cond_t *c, sk_mutex_t *m) { SleepConditionVariableCS(c, m, INFINITE); }
int sk_cond_timedwait(sk_cond_t *c, sk_mutex_t *m, uint32_t timeout_ms) {
    return SleepConditionVariableCS(c, m, timeout_ms) ? 0 : -1;
}
void sk_cond_signal(sk_cond_t *c) { WakeConditionVariable(c); }
void sk_cond_broadcast(sk_cond_t *c) { WakeAllConditionVariable(c); }

void sk_sleep_ms(uint32_t ms) { Sleep(ms); }

uint64_t sk_now_ms(void) {
    return (uint64_t)GetTickCount64();
}

uint64_t sk_now_us(void) {
    static LARGE_INTEGER freq = {0};
    if (freq.QuadPart == 0) QueryPerformanceFrequency(&freq);
    LARGE_INTEGER now;
    QueryPerformanceCounter(&now);
    return (uint64_t)((now.QuadPart * 1000000ULL) / freq.QuadPart);
}

#else

int sk_thread_create(sk_thread_t *t, sk_thread_fn fn, void *arg) {
    return pthread_create(t, NULL, fn, arg) == 0 ? 0 : -1;
}
int sk_thread_join(sk_thread_t t) {
    return pthread_join(t, NULL) == 0 ? 0 : -1;
}

void sk_mutex_init(sk_mutex_t *m) { pthread_mutex_init(m, NULL); }
void sk_mutex_destroy(sk_mutex_t *m) { pthread_mutex_destroy(m); }
void sk_mutex_lock(sk_mutex_t *m) { pthread_mutex_lock(m); }
void sk_mutex_unlock(sk_mutex_t *m) { pthread_mutex_unlock(m); }

void sk_rwlock_init(sk_rwlock_t *rw) { pthread_rwlock_init(rw, NULL); }
void sk_rwlock_destroy(sk_rwlock_t *rw) { pthread_rwlock_destroy(rw); }
void sk_rwlock_rdlock(sk_rwlock_t *rw) { pthread_rwlock_rdlock(rw); }
void sk_rwlock_rdunlock(sk_rwlock_t *rw) { pthread_rwlock_unlock(rw); }
void sk_rwlock_wrlock(sk_rwlock_t *rw) { pthread_rwlock_wrlock(rw); }
void sk_rwlock_wrunlock(sk_rwlock_t *rw) { pthread_rwlock_unlock(rw); }

void sk_cond_init(sk_cond_t *c) { pthread_cond_init(c, NULL); }
void sk_cond_destroy(sk_cond_t *c) { pthread_cond_destroy(c); }
void sk_cond_wait(sk_cond_t *c, sk_mutex_t *m) { pthread_cond_wait(c, m); }
int sk_cond_timedwait(sk_cond_t *c, sk_mutex_t *m, uint32_t timeout_ms) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += timeout_ms / 1000;
    ts.tv_nsec += (long)(timeout_ms % 1000) * 1000000L;
    if (ts.tv_nsec >= 1000000000L) {
        ts.tv_sec += 1;
        ts.tv_nsec -= 1000000000L;
    }
    return pthread_cond_timedwait(c, m, &ts) == 0 ? 0 : -1;
}
void sk_cond_signal(sk_cond_t *c) { pthread_cond_signal(c); }
void sk_cond_broadcast(sk_cond_t *c) { pthread_cond_broadcast(c); }

void sk_sleep_ms(uint32_t ms) {
    struct timespec ts;
    ts.tv_sec = ms / 1000;
    ts.tv_nsec = (long)(ms % 1000) * 1000000L;
    nanosleep(&ts, NULL);
}

uint64_t sk_now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)(ts.tv_nsec / 1000000ULL);
}

uint64_t sk_now_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000ULL + (uint64_t)(ts.tv_nsec / 1000ULL);
}
#endif

/* Filesystem */
int sk_mkdir_p(const char *path) {
    if (!path || !path[0]) return -1;
    char tmp[1024];
    size_t len = strlen(path);
    if (len >= sizeof(tmp)) return -1;
    memcpy(tmp, path, len + 1);

    for (size_t i = 1; i <= len; ++i) {
        if (tmp[i] == '/' || tmp[i] == '\\' || tmp[i] == '\0') {
            char saved = tmp[i];
            if (i == 2 && tmp[1] == ':') {
                tmp[i] = saved;
                continue;
            }
            tmp[i] = '\0';
            if (tmp[0] != '\0') {
#ifdef _WIN32
                _mkdir(tmp);
#else
                mkdir(tmp, 0755);
#endif
            }
            tmp[i] = saved;
        }
    }
#ifdef _WIN32
    struct _stat st;
    return _stat(path, &st) == 0 ? 0 : -1;
#else
    struct stat st;
    return stat(path, &st) == 0 ? 0 : -1;
#endif
}

int sk_fsync_file(FILE *f) {
    if (!f) return -1;
    if (fflush(f) != 0) return -1;
#ifdef _WIN32
    HANDLE h = (HANDLE)_get_osfhandle(_fileno(f));
    if (h == INVALID_HANDLE_VALUE) return -1;
    return FlushFileBuffers(h) ? 0 : -1;
#else
    return fsync(fileno(f));
#endif
}

int sk_file_size(FILE *f, uint64_t *out_size) {
    if (!f || !out_size) return -1;
#ifdef _WIN32
    if (_fseeki64(f, 0, SEEK_END) != 0) return -1;
    __int64 pos = _ftelli64(f);
    if (pos < 0) return -1;
    *out_size = (uint64_t)pos;
    return 0;
#else
    if (fseeko(f, 0, SEEK_END) != 0) return -1;
    off_t pos = ftello(f);
    if (pos < 0) return -1;
    *out_size = (uint64_t)pos;
    return 0;
#endif
}

int sk_pread_file(FILE *f, uint64_t offset, void *buf, size_t len) {
    if (!f || (!buf && len > 0)) return -1;
#ifdef _WIN32
    if (_fseeki64(f, (__int64)offset, SEEK_SET) != 0) return -1;
#else
    if (fseeko(f, (off_t)offset, SEEK_SET) != 0) return -1;
#endif
    if (len == 0) return 0;
    return fread(buf, 1, len, f) == len ? 0 : -1;
}

int sk_list_dir(const char *path, sk_dir_cb cb, void *ctx) {
    if (!path || !cb) return -1;
#ifdef _WIN32
    char pattern[1024];
    snprintf(pattern, sizeof(pattern), "%s\\*", path);
    WIN32_FIND_DATAA fd;
    HANDLE h = FindFirstFileA(pattern, &fd);
    if (h == INVALID_HANDLE_VALUE) return -1;
    do {
        if (strcmp(fd.cFileName, ".") != 0 && strcmp(fd.cFileName, "..") != 0) {
            cb(fd.cFileName, ctx);
        }
    } while (FindNextFileA(h, &fd));
    FindClose(h);
    return 0;
#else
    DIR *d = opendir(path);
    if (!d) return -1;
    struct dirent *ent;
    while ((ent = readdir(d)) != NULL) {
        if (strcmp(ent->d_name, ".") != 0 && strcmp(ent->d_name, "..") != 0) {
            cb(ent->d_name, ctx);
        }
    }
    closedir(d);
    return 0;
#endif
}

int sk_remove_tree(const char *path) {
    if (!path || !path[0]) return -1;
#ifdef _WIN32
    char pattern[1024];
    snprintf(pattern, sizeof(pattern), "%s\\*", path);
    WIN32_FIND_DATAA fd;
    HANDLE h = FindFirstFileA(pattern, &fd);
    if (h != INVALID_HANDLE_VALUE) {
        do {
            if (strcmp(fd.cFileName, ".") == 0 || strcmp(fd.cFileName, "..") == 0) continue;
            char child[1024];
            snprintf(child, sizeof(child), "%s\\%s", path, fd.cFileName);
            if (fd.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) {
                sk_remove_tree(child);
            } else {
                DeleteFileA(child);
            }
        } while (FindNextFileA(h, &fd));
        FindClose(h);
    }
    return RemoveDirectoryA(path) ? 0 : -1;
#else
    DIR *d = opendir(path);
    if (d) {
        struct dirent *ent;
        while ((ent = readdir(d)) != NULL) {
            if (strcmp(ent->d_name, ".") == 0 || strcmp(ent->d_name, "..") == 0) continue;
            char child[1024];
            snprintf(child, sizeof(child), "%s/%s", path, ent->d_name);
            struct stat st;
            if (stat(child, &st) == 0 && S_ISDIR(st.st_mode)) {
                sk_remove_tree(child);
            } else {
                unlink(child);
            }
        }
        closedir(d);
    }
    return rmdir(path);
#endif
}

/* Table-driven CRC32 (IEEE 802.3 polynomial 0xEDB88320) */
static uint32_t crc32_table[256];
static int crc32_ready = 0;

static void init_crc32_table(void) {
    for (uint32_t i = 0; i < 256; ++i) {
        uint32_t c = i;
        for (int k = 0; k < 8; ++k) {
            c = (c & 1) ? (0xEDB88320U ^ (c >> 1)) : (c >> 1);
        }
        crc32_table[i] = c;
    }
    crc32_ready = 1;
}

uint32_t sk_crc32(const void *data, size_t len) {
    if (!crc32_ready) init_crc32_table();
    const uint8_t *p = (const uint8_t *)data;
    uint32_t crc = 0xFFFFFFFFU;
    for (size_t i = 0; i < len; ++i) {
        crc = crc32_table[(crc ^ p[i]) & 0xFFU] ^ (crc >> 8);
    }
    return crc ^ 0xFFFFFFFFU;
}
