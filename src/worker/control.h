#ifndef WORKER_CONTROL_H
#define WORKER_CONTROL_H

#include <stdint.h>
#include <stddef.h>

enum {
    CTL_EV_NONE = 0,
    CTL_EV_KILL_RUNNING = 1,   // scheduler asked to kill the job that is running now 
    CTL_EV_CONN_LOST = 2     // scheduler socket closed / errored 
};

// Called once at startup (installs SIGINT handler, ignores SIGTTIN). 
void ctl_init(void);

// Call after every successful registration (new socket + new worker id).
void ctl_set_connection(int sched_fd, int worker_id);

int ctl_send(uint32_t type, const void *payload, uint32_t len);

int ctl_draining(void);
int ctl_conn_lost(void);
int ctl_has_pending(void);

void ctl_service(void);

/* Wait up to timeout_ms for the scheduler socket / stdin / a signal.
 * Reads at most ONE scheduler message: a MSG_KILL_JOB is handled here, any
 * other message is queued for ctl_next_msg(). running_job_id = -1 if idle. */
int ctl_wait(int timeout_ms);

/* Next scheduler message: from the deferred queue first, otherwise a
 * blocking recv. Same return convention as recv_msg (0 = ok). */
int ctl_next_msg(uint32_t *type, void **payload, uint32_t *len);

void ctl_stash_checkpoint(const void *payload, uint32_t len);
int ctl_take_checkpoint(int64_t job_id, unsigned char **buf, size_t *len);

#endif