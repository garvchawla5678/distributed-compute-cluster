#ifndef WORKER_JOBRUN_H
#define WORKER_JOBRUN_H

#include "../common/hash.h"
#include <stdint.h>
#include <sys/types.h>

typedef struct {
    int64_t job_id;
    int cores;       
    uint64_t ram_mb;
    int time_sec;
    int prio;
    int gpu;         
    int transfer;     /* 0 = PATH cmd, 1 = binary shipped, 2 = cache hit */
    int has_hash;
    char hash[HASH_HEX_LEN + 1];
    int argc;
    char **argv;
    unsigned char *ckpt;   /* Section 14: checkpoint to restore before start (NULL = none) */
    size_t ckpt_len;
} job_spec_t;

void jobrun_free_argv(job_spec_t *js);

/* Returns:
   0 on a clean run (regardless of the job's own success/failure),
  -1 on a worker-side error that prevented running the job (MSG_JOB_RESULT sent),
  -2 if transfer=2 cached file vanished before staging (no MSG_JOB_RESULT sent;
     caller drops cache entry and emits MSG_CACHE_MISS). */
int jobrun_execute(const job_spec_t *js, const unsigned char *binary_bytes, size_t binary_len, const char *cached_path, int is_root, int worker_id);

#endif
