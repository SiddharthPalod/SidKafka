#include "platform.h"

#include <stdlib.h>
#include <string.h>

#ifdef _WIN32
#include <direct.h>
#include <sys/stat.h>
#else
#include <dirent.h>
#include <sys/stat.h>
#endif

int sk_mkdir_p(const char *path) {
    if (!path || !path[0]) return -1;
    char tmp[1024];
    size_t len = strlen(path);
    if (len >= sizeof(tmp)) return -1;
    memcpy(tmp, path, len + 1);

    for (size_t i = 1; i <= len; ++i) {
        if (tmp[i] == '/' || tmp[i] == '\\' || tmp[i] == '\0') {
            char saved = tmp[i];
            if (i == 2 && tmp[1] == ':') { tmp[i] = saved; continue; }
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
    if (!f || fflush(f) != 0) return -1;
#ifdef _WIN32
    HANDLE h = (HANDLE)_get_osfhandle(_fileno(f));
    return (h != INVALID_HANDLE_VALUE && FlushFileBuffers(h)) ? 0 : -1;
#else
    return fsync(fileno(f));
#endif
}

int sk_file_size(FILE *f, uint64_t *out_size) {
    if (!f || !out_size) return -1;
#ifdef _WIN32
    if (_fseeki64(f, 0, SEEK_END) != 0) return -1;
    __int64 pos = _ftelli64(f);
#else
    if (fseeko(f, 0, SEEK_END) != 0) return -1;
    off_t pos = ftello(f);
#endif
    if (pos < 0) return -1;
    *out_size = (uint64_t)pos;
    return 0;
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
        if (strcmp(fd.cFileName, ".") != 0 && strcmp(fd.cFileName, "..") != 0) cb(fd.cFileName, ctx);
    } while (FindNextFileA(h, &fd));
    FindClose(h);
    return 0;
#else
    DIR *d = opendir(path);
    if (!d) return -1;
    struct dirent *ent;
    while ((ent = readdir(d)) != NULL) {
        if (strcmp(ent->d_name, ".") != 0 && strcmp(ent->d_name, "..") != 0) cb(ent->d_name, ctx);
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
            if (fd.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) sk_remove_tree(child);
            else DeleteFileA(child);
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
            if (stat(child, &st) == 0 && S_ISDIR(st.st_mode)) sk_remove_tree(child);
            else unlink(child);
        }
        closedir(d);
    }
    return rmdir(path);
#endif
}

static uint32_t crc32_table[256];
static int crc32_ready = 0;

static void init_crc32_table(void) {
    for (uint32_t i = 0; i < 256; ++i) {
        uint32_t c = i;
        for (int k = 0; k < 8; ++k) c = (c & 1) ? (0xEDB88320U ^ (c >> 1)) : (c >> 1);
        crc32_table[i] = c;
    }
    crc32_ready = 1;
}

uint32_t sk_crc32(const void *data, size_t len) {
    if (!crc32_ready) init_crc32_table();
    const uint8_t *p = (const uint8_t *)data;
    uint32_t crc = 0xFFFFFFFFU;
    for (size_t i = 0; i < len; ++i) crc = crc32_table[(crc ^ p[i]) & 0xFFU] ^ (crc >> 8);
    return crc ^ 0xFFFFFFFFU;
}
