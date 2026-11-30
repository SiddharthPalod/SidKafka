#ifndef SIDKAFKA_PLATFORM_H
#define SIDKAFKA_PLATFORM_H

#include <stddef.h>
#include <stdint.h>
#include <stdio.h>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#include <mswsock.h>
#include <windows.h>
#include <io.h>
typedef SOCKET sk_socket_t;
#define SK_INVALID_SOCKET INVALID_SOCKET
typedef HANDLE sk_thread_t;
typedef CRITICAL_SECTION sk_mutex_t;
typedef SRWLOCK sk_rwlock_t;
typedef CONDITION_VARIABLE sk_cond_t;
typedef WSAPOLLFD sk_pollfd_t;
#define sk_poll WSAPoll
#else
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <poll.h>
#include <pthread.h>
#include <unistd.h>
#include <errno.h>
typedef int sk_socket_t;
#define SK_INVALID_SOCKET (-1)
typedef pthread_t sk_thread_t;
typedef pthread_mutex_t sk_mutex_t;
typedef pthread_rwlock_t sk_rwlock_t;
typedef pthread_cond_t sk_cond_t;
typedef struct pollfd sk_pollfd_t;
#define sk_poll poll
#endif

/* Network initialization & socket helpers */
int sk_net_init(void);
void sk_net_cleanup(void);
void sk_socket_close(sk_socket_t sock);
int sk_socket_set_nodelay(sk_socket_t sock, int enable);
int sk_socket_set_reuseaddr(sk_socket_t sock, int enable);
int sk_socket_set_nonblocking(sk_socket_t sock, int nonblocking);
int sk_socket_set_timeout(sk_socket_t sock, int timeout_ms);
int sk_socket_last_error(void);
int sk_socket_is_wouldblock(int err);
sk_socket_t sk_tcp_listen(const char *host, uint16_t port, int backlog, uint16_t *bound_port);
sk_socket_t sk_tcp_connect(const char *host, uint16_t port, int timeout_ms);
int sk_send_all(sk_socket_t sock, const void *buf, size_t len);
int sk_recv_all(sk_socket_t sock, void *buf, size_t len);
int sk_sendfile(sk_socket_t sock, FILE *f, uint64_t offset, size_t len);

/* Threading & synchronization */
typedef void *(*sk_thread_fn)(void *arg);
int sk_thread_create(sk_thread_t *t, sk_thread_fn fn, void *arg);
int sk_thread_join(sk_thread_t t);

void sk_mutex_init(sk_mutex_t *m);
void sk_mutex_destroy(sk_mutex_t *m);
void sk_mutex_lock(sk_mutex_t *m);
void sk_mutex_unlock(sk_mutex_t *m);

void sk_rwlock_init(sk_rwlock_t *rw);
void sk_rwlock_destroy(sk_rwlock_t *rw);
void sk_rwlock_rdlock(sk_rwlock_t *rw);
void sk_rwlock_rdunlock(sk_rwlock_t *rw);
void sk_rwlock_wrlock(sk_rwlock_t *rw);
void sk_rwlock_wrunlock(sk_rwlock_t *rw);

void sk_cond_init(sk_cond_t *c);
void sk_cond_destroy(sk_cond_t *c);
void sk_cond_wait(sk_cond_t *c, sk_mutex_t *m);
int sk_cond_timedwait(sk_cond_t *c, sk_mutex_t *m, uint32_t timeout_ms);
void sk_cond_signal(sk_cond_t *c);
void sk_cond_broadcast(sk_cond_t *c);

/* Time & sleep */
void sk_sleep_ms(uint32_t ms);
uint64_t sk_now_ms(void);
uint64_t sk_now_us(void);

/* Filesystem & I/O */
int sk_mkdir_p(const char *path);
int sk_fsync_file(FILE *f);
int sk_file_size(FILE *f, uint64_t *out_size);
int sk_pread_file(FILE *f, uint64_t offset, void *buf, size_t len);
typedef void (*sk_dir_cb)(const char *name, void *ctx);
int sk_list_dir(const char *path, sk_dir_cb cb, void *ctx);
int sk_remove_tree(const char *path);

/* Fast table-driven CRC32 (IEEE 802.3) */
uint32_t sk_crc32(const void *data, size_t len);

#endif /* SIDKAFKA_PLATFORM_H */
