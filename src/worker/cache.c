#include "cache.h"
#include "wlink.h"
#include "../common/log.h"
#include "../common/net.h"
#include "../common/protocol.h"

#include <ctype.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#define CACHE_MAX_BASENAME 160

typedef struct {
    char hash[HASH_HEX_LEN + 1];
    char basename[CACHE_MAX_BASENAME + 1];
    char path[PATH_MAX];
    uint64_t size_bytes;
    uint64_t last_used_seq;
    int active_refs;
    time_t scan_mtime_sec;
    long scan_mtime_nsec;
} cache_entry_t;

static pthread_mutex_t g_cache_lock = PTHREAD_MUTEX_INITIALIZER;
static cache_entry_t *g_entries = NULL;
static size_t g_count = 0;
static size_t g_cap = 0;
static uint64_t g_total_bytes = 0;
static uint64_t g_limit_bytes = (uint64_t)DEFAULT_CACHE_SIZE_MB * 1024ULL * 1024ULL;
static uint64_t g_seq_counter = 0;
static uint64_t g_tmp_counter = 0;
static char g_cache_dir[PATH_MAX] = DEFAULT_CACHE_DIR;

static void make_tag(int worker_id, char *out, size_t n) {
    if (worker_id > 0) snprintf(out, n, "WORKER %d", worker_id);
    else snprintf(out, n, "WORKER");
}

static int is_lower_hex_str(const char *s, size_t expected_len) {
    if (!s) return 0;
    for (size_t i = 0; i < expected_len; i++) {
        unsigned char c = (unsigned char)s[i];
        if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) return 0;
    }
    return s[expected_len] == '\0';
}

static int normalize_hex64(const char *in, char out[HASH_HEX_LEN + 1]) {
    if (!in) return -1;
    for (size_t i = 0; i < HASH_HEX_LEN; i++) {
        unsigned char c = (unsigned char)in[i];
        if (c >= '0' && c <= '9') out[i] = (char)c;
        else if (c >= 'a' && c <= 'f') out[i] = (char)c;
        else if (c >= 'A' && c <= 'F') out[i] = (char)(c - 'A' + 'a');
        else return -1;
    }
    if (in[HASH_HEX_LEN] != '\0') return -1;
    out[HASH_HEX_LEN] = '\0';
    return 0;
}

void cache_sanitize_basename(const char *raw_name, char *out, size_t out_sz) {
    if (!out || out_sz == 0) return;
    if (!raw_name || raw_name[0] == '\0') {
        snprintf(out, out_sz, "bin");
        return;
    }

    const char *slash = strrchr(raw_name, '/');
    const char *base = slash ? slash + 1 : raw_name;
    while (*base == '/') base++;

    char clean[CACHE_MAX_BASENAME + 1];
    size_t max_len = out_sz - 1;
    if (max_len > CACHE_MAX_BASENAME) max_len = CACHE_MAX_BASENAME;

    size_t j = 0;
    for (size_t i = 0; base[i] != '\0' && j < max_len; i++) {
        unsigned char c = (unsigned char)base[i];
        if (c == '/' || c == '\\' || c < 0x20 || c == 0x7f) {
            clean[j++] = '_';
        } else if (c == '.' && base[i + 1] == '.') {
            clean[j++] = '_';
            if (j < max_len) clean[j++] = '_';
            i++;
        } else {
            clean[j++] = (char)c;
        }
    }
    clean[j] = '\0';

    if (clean[0] == '\0' || strcmp(clean, ".") == 0 || strcmp(clean, "..") == 0) {
        snprintf(out, out_sz, "bin");
        return;
    }
    snprintf(out, out_sz, "%s", clean);
}

static int join_path(const char *dir, const char *name, char *out, size_t out_sz) {
    size_t dlen = strlen(dir);
    size_t nlen = strlen(name);
    int need_slash = (dlen > 0 && dir[dlen - 1] != '/') ? 1 : 0;
    if (dlen + (size_t)need_slash + nlen + 1 > out_sz) return -1;
    memcpy(out, dir, dlen);
    size_t pos = dlen;
    if (need_slash) out[pos++] = '/';
    memcpy(out + pos, name, nlen);
    out[pos + nlen] = '\0';
    return 0;
}

static int build_cache_filename(const char *basename, const char *hash, char *out, size_t out_sz) {
    size_t blen = strlen(basename);
    size_t hlen = strlen(hash);
    if (blen + 1 + hlen + 1 > out_sz) return -1;
    memcpy(out, basename, blen);
    out[blen] = '_';
    memcpy(out + blen + 1, hash, hlen);
    out[blen + 1 + hlen] = '\0';
    return 0;
}

static int mkdir_p(const char *path, mode_t mode) {
    if (!path || path[0] == '\0') return -1;
    char tmp[PATH_MAX];
    size_t len = strlen(path);
    if (len >= sizeof tmp) {
        errno = ENAMETOOLONG;
        return -1;
    }
    memcpy(tmp, path, len + 1);
    while (len > 1 && tmp[len - 1] == '/') {
        tmp[--len] = '\0';
    }

    for (char *p = tmp + 1; *p; p++) {
        if (*p == '/') {
            *p = '\0';
            if (mkdir(tmp, mode) != 0 && errno != EEXIST) return -1;
            *p = '/';
        }
    }
    if (mkdir(tmp, mode) != 0) {
        if (errno != EEXIST) return -1;
        struct stat st;
        if (stat(tmp, &st) != 0 || !S_ISDIR(st.st_mode)) {
            errno = ENOTDIR;
            return -1;
        }
    }
    return 0;
}

static void load_config_locked(const char *tag) {
    const char *dir_env = getenv("OSN_CACHE_DIR");
    if (dir_env && dir_env[0] != '\0') {
        size_t len = strlen(dir_env);
        if (len >= sizeof g_cache_dir) {
            log_line(tag, "OSN_CACHE_DIR too long; falling back to '%s'.", DEFAULT_CACHE_DIR);
            snprintf(g_cache_dir, sizeof g_cache_dir, "%s", DEFAULT_CACHE_DIR);
        } else {
            memcpy(g_cache_dir, dir_env, len + 1);
            while (len > 1 && g_cache_dir[len - 1] == '/') {
                g_cache_dir[--len] = '\0';
            }
        }
    } else {
        snprintf(g_cache_dir, sizeof g_cache_dir, "%s", DEFAULT_CACHE_DIR);
    }

    uint64_t mb = DEFAULT_CACHE_SIZE_MB;
    const char *sz_env = getenv("OSN_CACHE_SIZE_MB");
    if (sz_env && sz_env[0] != '\0') {
        const char *p = sz_env;
        while (*p == ' ' || *p == '\t') p++;
        if (*p >= '0' && *p <= '9') {
            char *endp = NULL;
            errno = 0;
            unsigned long long v = strtoull(p, &endp, 10);
            while (endp && (*endp == ' ' || *endp == '\t')) endp++;
            if (errno == 0 && endp && *endp == '\0') {
                uint64_t max_mb = UINT64_MAX / (1024ULL * 1024ULL);
                mb = (v > max_mb) ? max_mb : (uint64_t)v;
            } else {
                log_line(tag, "Invalid OSN_CACHE_SIZE_MB='%s'; using default %dMB.", sz_env, DEFAULT_CACHE_SIZE_MB);
            }
        } else {
            log_line(tag, "Invalid OSN_CACHE_SIZE_MB='%s'; using default %dMB.", sz_env, DEFAULT_CACHE_SIZE_MB);
        }
    }
    g_limit_bytes = mb * 1024ULL * 1024ULL;
}

static int find_entry_locked(const char *hash) {
    for (size_t i = 0; i < g_count; i++) {
        if (strcmp(g_entries[i].hash, hash) == 0) return (int)i;
    }
    return -1;
}

static int ensure_cap_locked(void) {
    if (g_count < g_cap) return 0;
    size_t ncap = g_cap ? g_cap * 2 : 16;
    cache_entry_t *tmp = realloc(g_entries, ncap * sizeof *tmp);
    if (!tmp) return -1;
    g_entries = tmp;
    g_cap = ncap;
    return 0;
}

static void remove_entry_locked(size_t idx, ssize_t *protected_idx) {
    if (idx >= g_count) return;
    if (g_total_bytes >= g_entries[idx].size_bytes)
        g_total_bytes -= g_entries[idx].size_bytes;
    else
        g_total_bytes = 0;

    if (idx + 1 < g_count) {
        memmove(&g_entries[idx], &g_entries[idx + 1], (g_count - idx - 1) * sizeof(cache_entry_t));
    }
    g_count--;
    if (protected_idx && *protected_idx > (ssize_t)idx) {
        (*protected_idx)--;
    }
}

/* Evict least-recently-used unpinned entries until g_total_bytes <= g_limit_bytes
 * or no unpinned evictable entry remains. Never evicts protected_idx or any
 * entry with active_refs > 0. */
static int evict_lru_locked(const char *tag, ssize_t *protected_idx) {
    int evicted = 0;
    while (g_total_bytes > g_limit_bytes) {
        ssize_t best = -1;
        for (size_t i = 0; i < g_count; i++) {
            if (protected_idx && (ssize_t)i == *protected_idx) continue;
            if (g_entries[i].active_refs > 0) continue;
            if (best < 0 || g_entries[i].last_used_seq < g_entries[best].last_used_seq) {
                best = (ssize_t)i;
            }
        }
        if (best < 0) break;

        log_line(tag, "Cache EVICT: %s (%llu bytes, sha256 %.12s...)",
                 g_entries[best].path,
                 (unsigned long long)g_entries[best].size_bytes,
                 g_entries[best].hash);
        if (unlink(g_entries[best].path) != 0 && errno != ENOENT) {
            log_line(tag, "Cache warning: unlink(%s) failed: %s",
                     g_entries[best].path, strerror(errno));
        }
        remove_entry_locked((size_t)best, protected_idx);
        evicted++;
    }
    return evicted;
}

/* Build MSG_CACHE_INVENTORY payload while holding g_cache_lock.
 * Caller must free() returned buffer. */
static char *build_inventory_locked(uint32_t *out_len) {
    size_t max_entries = g_count;
    size_t cap = 32 + max_entries * (HASH_HEX_LEN + 1) + 1;
    if (cap > MAX_MSG) {
        max_entries = (MAX_MSG - 32) / (HASH_HEX_LEN + 1);
        cap = MAX_MSG;
    }
    char *buf = malloc(cap);
    if (!buf) return NULL;

    size_t off = (size_t)snprintf(buf, cap, "%zu\n", max_entries);
    for (size_t i = 0; i < max_entries && off + HASH_HEX_LEN + 1 < cap; i++) {
        memcpy(buf + off, g_entries[i].hash, HASH_HEX_LEN);
        off += HASH_HEX_LEN;
        buf[off++] = '\n';
    }
    buf[off] = '\0';
    *out_len = (uint32_t)off;
    return buf;
}

static void send_inventory_buf(char *inv_buf, uint32_t inv_len) {
    if (!inv_buf) return;
    wlink_send(MSG_CACHE_INVENTORY, inv_buf, inv_len);
    free(inv_buf);
}

static void send_cache_miss_msg(int64_t job_id, const char *hash) {
    char msg[128];
    int n = snprintf(msg, sizeof msg, "%lld %s\n", (long long)job_id, hash);
    if (n > 0) wlink_send(MSG_CACHE_MISS, msg, (uint32_t)n);
}

static int cmp_scan_mtime(const void *a, const void *b) {
    const cache_entry_t *ea = (const cache_entry_t *)a;
    const cache_entry_t *eb = (const cache_entry_t *)b;
    if (ea->scan_mtime_sec != eb->scan_mtime_sec)
        return (ea->scan_mtime_sec < eb->scan_mtime_sec) ? -1 : 1;
    if (ea->scan_mtime_nsec != eb->scan_mtime_nsec)
        return (ea->scan_mtime_nsec < eb->scan_mtime_nsec) ? -1 : 1;
    return strcmp(ea->hash, eb->hash);
}

static int write_atomic_file(const char *dir, const char *dest_path,
                             const void *data, size_t len, uint64_t tmp_id) {
    char tmp_name[64];
    snprintf(tmp_name, sizeof tmp_name, ".osn_tmp_%ld_%llu",
             (long)getpid(), (unsigned long long)tmp_id);

    char tmp_path[PATH_MAX];
    if (join_path(dir, tmp_name, tmp_path, sizeof tmp_path) != 0) {
        errno = ENAMETOOLONG;
        return -1;
    }

    int fd = open(tmp_path, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0755);
    if (fd < 0) return -1;

    if (len > 0 && write_n(fd, data, len) != (ssize_t)len) {
        int saved = errno;
        close(fd);
        unlink(tmp_path);
        errno = saved;
        return -1;
    }
    if (close(fd) != 0) {
        int saved = errno;
        unlink(tmp_path);
        errno = saved;
        return -1;
    }
    chmod(tmp_path, 0755);

    if (rename(tmp_path, dest_path) != 0) {
        int saved = errno;
        unlink(tmp_path);
        errno = saved;
        return -1;
    }
    return 0;
}

void cache_on_connect(int worker_id) {
    char tag[32];
    make_tag(worker_id, tag, sizeof tag);

    pthread_mutex_lock(&g_cache_lock);
    load_config_locked(tag);

    if (mkdir_p(g_cache_dir, 0755) != 0) {
        log_line(tag, "Cache error: cannot create directory '%s': %s",
                 g_cache_dir, strerror(errno));
    }

    /* Preserve any active pins if a detached thread from a dropped connection
     * is still finishing up (rare, but guarantees zero refcount mismatch). */
    cache_entry_t *old_entries = g_entries;
    size_t old_count = g_count;
    g_entries = NULL;
    g_count = 0;
    g_cap = 0;
    g_total_bytes = 0;

    DIR *dir = opendir(g_cache_dir);
    if (dir) {
        struct dirent *de;
        while ((de = readdir(dir)) != NULL) {
            if (strcmp(de->d_name, ".") == 0 || strcmp(de->d_name, "..") == 0) continue;

            char full[PATH_MAX];
            if (join_path(g_cache_dir, de->d_name, full, sizeof full) != 0) continue;

            struct stat st;
            if (lstat(full, &st) != 0 || !S_ISREG(st.st_mode)) continue;

            /* Clean up leftover temp files from crashed stores. */
            if (strncmp(de->d_name, ".osn_tmp_", 9) == 0) {
                unlink(full);
                continue;
            }

            /* Check for "<basename>_<64-hex>" format. */
            const char *us = strrchr(de->d_name, '_');
            if (!us || us == de->d_name || !is_lower_hex_str(us + 1, HASH_HEX_LEN)) {
                /* Unrelated non-matching file: ignore cleanly. */
                continue;
            }

            const char *expected_hash = us + 1;
            char actual_hash[HASH_HEX_LEN + 1];
            uint64_t fsize = 0;
            if (hash_file_hex(full, actual_hash, &fsize) != 0 ||
                strcmp(actual_hash, expected_hash) != 0) {
                log_line(tag, "Cache scan: deleting corrupt file '%s'", full);
                unlink(full);
                continue;
            }

            if (find_entry_locked(actual_hash) >= 0) {
                log_line(tag, "Cache scan: deleting duplicate hash file '%s'", full);
                unlink(full);
                continue;
            }

            if (ensure_cap_locked() != 0) continue;

            cache_entry_t *e = &g_entries[g_count];
            memset(e, 0, sizeof *e);
            memcpy(e->hash, actual_hash, HASH_HEX_LEN + 1);

            size_t raw_blen = (size_t)(us - de->d_name);
            char raw_base[PATH_MAX];
            if (raw_blen >= sizeof raw_base) raw_blen = sizeof raw_base - 1;
            memcpy(raw_base, de->d_name, raw_blen);
            raw_base[raw_blen] = '\0';
            cache_sanitize_basename(raw_base, e->basename, sizeof e->basename);

            snprintf(e->path, sizeof e->path, "%s", full);
            e->size_bytes = fsize;
            e->scan_mtime_sec = st.st_mtime;
#if defined(__APPLE__)
            e->scan_mtime_nsec = st.st_mtimespec.tv_nsec;
#else
            e->scan_mtime_nsec = st.st_mtim.tv_nsec;
#endif
            for (size_t k = 0; k < old_count; k++) {
                if (old_entries[k].active_refs > 0 &&
                    strcmp(old_entries[k].hash, actual_hash) == 0) {
                    e->active_refs = old_entries[k].active_refs;
                    break;
                }
            }

            g_total_bytes += fsize;
            g_count++;
        }
        closedir(dir);
    }
    free(old_entries);

    if (g_count > 1) {
        qsort(g_entries, g_count, sizeof(cache_entry_t), cmp_scan_mtime);
    }
    for (size_t i = 0; i < g_count; i++) {
        g_entries[i].last_used_seq = ++g_seq_counter;
    }

    int evicted = evict_lru_locked(tag, NULL);
    if (evicted > 0) {
        log_line(tag, "Cache startup scan evicted %d LRU entry(s) to fit %lluMB limit.",
                 evicted, (unsigned long long)(g_limit_bytes / (1024ULL * 1024ULL)));
    }

    log_line(tag, "Cache ready: dir='%s', limit=%lluMB, entries=%zu, size=%llu bytes.",
             g_cache_dir, (unsigned long long)(g_limit_bytes / (1024ULL * 1024ULL)),
             g_count, (unsigned long long)g_total_bytes);

    uint32_t inv_len = 0;
    char *inv_buf = build_inventory_locked(&inv_len);
    pthread_mutex_unlock(&g_cache_lock);

    send_inventory_buf(inv_buf, inv_len);
}

int cache_store(int worker_id, const char *raw_name, const char *expected_hash,
                const void *data, size_t len,
                char *out_hash, size_t out_hash_sz,
                char *out_path, size_t out_path_sz) {
    char tag[32];
    make_tag(worker_id, tag, sizeof tag);

    if (len > 0 && !data) return -1;

    char actual_hash[HASH_HEX_LEN + 1];
    if (hash_bytes_hex(data, len, actual_hash) != 0) return -1;

    if (expected_hash && expected_hash[0] != '\0') {
        char norm[HASH_HEX_LEN + 1];
        if (normalize_hex64(expected_hash, norm) == 0 && strcmp(norm, actual_hash) != 0) {
            log_line(tag, "Cache warning: scheduler hash %.12s... differs from computed %.12s...; using computed.",
                     norm, actual_hash);
        }
    }

    char base[CACHE_MAX_BASENAME + 1];
    cache_sanitize_basename(raw_name, base, sizeof base);

    pthread_mutex_lock(&g_cache_lock);
    if (mkdir_p(g_cache_dir, 0755) != 0) {
        pthread_mutex_unlock(&g_cache_lock);
        log_line(tag, "Cache store failed: cannot access dir '%s': %s", g_cache_dir, strerror(errno));
        return -1;
    }

    ssize_t idx = find_entry_locked(actual_hash);
    if (idx >= 0) {
        /* Dedup: verify file on disk is still intact; rewrite if missing/corrupt. */
        char disk_hash[HASH_HEX_LEN + 1];
        uint64_t disk_size = 0;
        if (hash_file_hex(g_entries[idx].path, disk_hash, &disk_size) != 0 ||
            strcmp(disk_hash, actual_hash) != 0) {
            if (write_atomic_file(g_cache_dir, g_entries[idx].path, data, len, ++g_tmp_counter) != 0) {
                log_line(tag, "Cache store (dedup rewrite) failed for %s: %s",
                         g_entries[idx].path, strerror(errno));
                pthread_mutex_unlock(&g_cache_lock);
                return -1;
            }
            if (g_total_bytes >= g_entries[idx].size_bytes)
                g_total_bytes -= g_entries[idx].size_bytes;
            else
                g_total_bytes = 0;
            g_entries[idx].size_bytes = (uint64_t)len;
            g_total_bytes += (uint64_t)len;
        }
        g_entries[idx].active_refs++;
        g_entries[idx].last_used_seq = ++g_seq_counter;
        utimensat(AT_FDCWD, g_entries[idx].path, NULL, 0);
        log_line(tag, "Cache STORE (dedup): sha256 %.12s... already at %s (%llu bytes, refs=%d)",
                 actual_hash, g_entries[idx].path,
                 (unsigned long long)g_entries[idx].size_bytes, g_entries[idx].active_refs);
    } else {
        char fname[CACHE_MAX_BASENAME + 1 + HASH_HEX_LEN + 1];
        char dest[PATH_MAX];
        if (build_cache_filename(base, actual_hash, fname, sizeof fname) != 0 ||
            join_path(g_cache_dir, fname, dest, sizeof dest) != 0) {
            pthread_mutex_unlock(&g_cache_lock);
            log_line(tag, "Cache store failed: path too long for '%s'.", base);
            return -1;
        }

        if (write_atomic_file(g_cache_dir, dest, data, len, ++g_tmp_counter) != 0) {
            log_line(tag, "Cache store write failed for '%s': %s", dest, strerror(errno));
            pthread_mutex_unlock(&g_cache_lock);
            return -1;
        }

        if (ensure_cap_locked() != 0) {
            unlink(dest);
            pthread_mutex_unlock(&g_cache_lock);
            return -1;
        }

        idx = (ssize_t)g_count;
        cache_entry_t *e = &g_entries[g_count++];
        memset(e, 0, sizeof *e);
        memcpy(e->hash, actual_hash, HASH_HEX_LEN + 1);
        snprintf(e->basename, sizeof e->basename, "%s", base);
        snprintf(e->path, sizeof e->path, "%s", dest);
        e->size_bytes = (uint64_t)len;
        e->last_used_seq = ++g_seq_counter;
        e->active_refs = 1;
        g_total_bytes += (uint64_t)len;

        log_line(tag, "Cache STORE: %s (%llu bytes, sha256 %.12s..., total=%llu/%llu)",
                 e->path, (unsigned long long)e->size_bytes, e->hash,
                 (unsigned long long)g_total_bytes, (unsigned long long)g_limit_bytes);
    }

    if (out_hash && out_hash_sz > 0) snprintf(out_hash, out_hash_sz, "%s", g_entries[idx].hash);
    if (out_path && out_path_sz > 0) snprintf(out_path, out_path_sz, "%s", g_entries[idx].path);

    int evicted = evict_lru_locked(tag, &idx);
    uint32_t inv_len = 0;
    char *inv_buf = (evicted > 0) ? build_inventory_locked(&inv_len) : NULL;
    pthread_mutex_unlock(&g_cache_lock);

    if (inv_buf) send_inventory_buf(inv_buf, inv_len);
    return 0;
}

int cache_acquire(int worker_id, int64_t job_id, const char *hash,
                  char *out_path, size_t out_path_sz) {
    char tag[32];
    make_tag(worker_id, tag, sizeof tag);

    char norm[HASH_HEX_LEN + 1];
    if (normalize_hex64(hash, norm) != 0) {
        log_line(tag, "Cache MISS job %lld: invalid hash '%s'.", (long long)job_id, hash ? hash : "");
        send_cache_miss_msg(job_id, hash ? hash : "");
        return -1;
    }

    pthread_mutex_lock(&g_cache_lock);
    int idx = find_entry_locked(norm);
    if (idx < 0) {
        pthread_mutex_unlock(&g_cache_lock);
        log_line(tag, "Cache MISS job %lld: sha256 %.12s... not in cache index.", (long long)job_id, norm);
        send_cache_miss_msg(job_id, norm);
        return -1;
    }

    cache_entry_t *e = &g_entries[idx];
    int fd = open(e->path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        log_line(tag, "Cache MISS job %lld: cached file '%s' missing/unreadable (%s); dropping stale entry.",
                 (long long)job_id, e->path, strerror(errno));
        remove_entry_locked((size_t)idx, NULL);
        pthread_mutex_unlock(&g_cache_lock);
        send_cache_miss_msg(job_id, norm);
        return -1;
    }

    struct stat st;
    int st_ok = (fstat(fd, &st) == 0 && S_ISREG(st.st_mode));
    close(fd);

    char disk_hash[HASH_HEX_LEN + 1];
    uint64_t disk_size = 0;
    if (!st_ok || hash_file_hex(e->path, disk_hash, &disk_size) != 0 ||
        strcmp(disk_hash, norm) != 0) {
        log_line(tag, "Cache MISS job %lld: cached file '%s' corrupt/invalid; dropping stale entry.",
                 (long long)job_id, e->path);
        unlink(e->path);
        remove_entry_locked((size_t)idx, NULL);
        pthread_mutex_unlock(&g_cache_lock);
        send_cache_miss_msg(job_id, norm);
        return -1;
    }

    e->active_refs++;
    e->last_used_seq = ++g_seq_counter;
    utimensat(AT_FDCWD, e->path, NULL, 0);

    if (out_path && out_path_sz > 0) snprintf(out_path, out_path_sz, "%s", e->path);
    log_line(tag, "Cache HIT job %lld: sha256 %.12s... -> %s (refs=%d)",
             (long long)job_id, norm, e->path, e->active_refs);
    pthread_mutex_unlock(&g_cache_lock);
    return 0;
}

void cache_report_miss(int worker_id, int64_t job_id, const char *hash) {
    char tag[32];
    make_tag(worker_id, tag, sizeof tag);

    char norm[HASH_HEX_LEN + 1];
    if (normalize_hex64(hash, norm) != 0) return;

    pthread_mutex_lock(&g_cache_lock);
    int idx = find_entry_locked(norm);
    if (idx >= 0) {
        if (g_entries[idx].active_refs > 0) g_entries[idx].active_refs--;
        if (g_entries[idx].active_refs == 0) {
            log_line(tag, "Cache MISS job %lld: dropping vanished entry '%s'.",
                     (long long)job_id, g_entries[idx].path);
            remove_entry_locked((size_t)idx, NULL);
        }
    }
    pthread_mutex_unlock(&g_cache_lock);

    send_cache_miss_msg(job_id, norm);
}

void cache_release(int worker_id, const char *hash) {
    if (!hash || hash[0] == '\0') return;
    char norm[HASH_HEX_LEN + 1];
    if (normalize_hex64(hash, norm) != 0) return;

    char tag[32];
    make_tag(worker_id, tag, sizeof tag);

    pthread_mutex_lock(&g_cache_lock);
    int idx = find_entry_locked(norm);
    uint32_t inv_len = 0;
    char *inv_buf = NULL;
    if (idx >= 0) {
        if (g_entries[idx].active_refs > 0) g_entries[idx].active_refs--;
        /* Handle OSN_CACHE_SIZE_MB=0 cleanly: once no running job pins it,
         * evict unpinned entry so 0-byte limit leaves nothing cached when idle. */
        if (g_limit_bytes == 0 && g_entries[idx].active_refs == 0) {
            if (evict_lru_locked(tag, NULL) > 0) {
                inv_buf = build_inventory_locked(&inv_len);
            }
        }
    }
    pthread_mutex_unlock(&g_cache_lock);

    if (inv_buf) send_inventory_buf(inv_buf, inv_len);
}

void cache_shutdown(void) {
    pthread_mutex_lock(&g_cache_lock);
    free(g_entries);
    g_entries = NULL;
    g_count = 0;
    g_cap = 0;
    g_total_bytes = 0;
    pthread_mutex_unlock(&g_cache_lock);
}
