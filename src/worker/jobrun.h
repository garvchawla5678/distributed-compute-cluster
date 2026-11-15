#ifndef WORKER_JOBRUN_H
#define WORKER_JOBRUN_H

#include <stdint.h>
#include <sys/types.h>

typedef struct {
    int64_t job_id;
    int cores;        // scheduler bookkeeping only (not enforced) 
    uint64_t ram_mb;       
    int time_sec;     
    int prio;         
    int gpu;          // bookkeeping only 
    int transfer;     // 1 = binary shipped; 0 = PATH command by name 
    int argc;
    char **argv;           /* heap-allocated; free with jobrun_free_argv */
} job_spec_t;

void jobrun_free_argv(job_spec_t *js);

/* Returns 0 on a clean run (regardless of the job's own success/failure),
 -1 only on a worker-side error that prevented running the job. */
int jobrun_execute(int sched_fd, const job_spec_t *js, const unsigned char *binary_bytes, size_t binary_len, int is_root, int worker_id);

#endif
