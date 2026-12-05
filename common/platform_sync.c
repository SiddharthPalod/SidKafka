#include "platform.h"

#include <stdlib.h>

#ifndef _WIN32
#include <time.h>
#endif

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
    s->fn = fn; s->arg = arg;
    HANDLE h = CreateThread(NULL, 0, win_thread_trampoline, s, 0, NULL);
    if (!h) { free(s); return -1; }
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
uint64_t sk_now_ms(void) { return (uint64_t)GetTickCount64(); }

uint64_t sk_now_us(void) {
    static LARGE_INTEGER freq = {0};
    if (freq.QuadPart == 0) QueryPerformanceFrequency(&freq);
    LARGE_INTEGER now;
    QueryPerformanceCounter(&now);
    return (uint64_t)((now.QuadPart * 1000000ULL) / freq.QuadPart);
}
#else
int sk_thread_create(sk_thread_t *t, sk_thread_fn fn, void *arg) { return pthread_create(t, NULL, fn, arg) == 0 ? 0 : -1; }
int sk_thread_join(sk_thread_t t) { return pthread_join(t, NULL) == 0 ? 0 : -1; }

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
    if (ts.tv_nsec >= 1000000000L) { ts.tv_sec += 1; ts.tv_nsec -= 1000000000L; }
    return pthread_cond_timedwait(c, m, &ts) == 0 ? 0 : -1;
}
void sk_cond_signal(sk_cond_t *c) { pthread_cond_signal(c); }
void sk_cond_broadcast(sk_cond_t *c) { pthread_cond_broadcast(c); }

void sk_sleep_ms(uint32_t ms) {
    struct timespec ts = { ms / 1000, (long)(ms % 1000) * 1000000L };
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
