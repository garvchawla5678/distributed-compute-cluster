#ifndef WORKER_CACHE_H
#define WORKER_CACHE_H

#include "../common/hash.h"
#include <limits.h>
#include <stddef.h>
#include <stdint.h>

/* Extract and sanitize a safe filename component from raw_name:
 strips directory prefixes ('/'), eliminates '.' / '..' traversal segments,
 and clamps length so "<basename>_<64-hex>" fits within filesystem limits. */
void cache_sanitize_basename(const char *raw_name, char *out, size_t out_sz);
void cache_on_connect(int worker_id);
int cache_store(int worker_id, const char *raw_name, const char *expected_hash, const void *data, size_t len, char *out_hash, size_t out_hash_sz, char *out_path, size_t out_path_sz);
int cache_acquire(int worker_id, int64_t job_id, const char *hash, char *out_path, size_t out_path_sz);

/* Drop entry and send MSG_CACHE_MISS if the cached file disappeared between
 * cache_acquire() and staging in jobrun_execute(). */
void cache_report_miss(int worker_id, int64_t job_id, const char *hash);

void cache_release(int worker_id, const char *hash);

/* Release internal cache index memory on clean worker exit. */
void cache_shutdown(void);

#endif
