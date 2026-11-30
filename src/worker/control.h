#ifndef WORKER_CONTROL_H
#define WORKER_CONTROL_H

/* Milestone 2, Part C -- worker-side control plane.
 *
 *  - Section 9 (draining): `drain` typed on stdin, or Ctrl+C (SIGINT), puts the
 *    worker in DRAINING: it tells the scheduler (MSG_WORKER_DRAIN), finishes the
 *    jobs it already has, then exits with status 0.
 *  - Section 5C (cancel): while a job is running, the worker keeps reading the
 *    scheduler socket so a MSG_KILL_JOB is acted on immediately instead of after
 *    the job ends. Any other message that arrives meanwhile (e.g. a second
 *    MSG_ASSIGN_JOB) is queued and handled, in order, once the worker is free.
 */

#include <stdint.h>

enum {
    CTL_EV_NONE        = 0,
    CTL_EV_KILL_RUNNING = 1,   /* scheduler asked to kill the job that is running now */
    CTL_EV_CONN_LOST   = 2     /* scheduler socket closed / errored */
};

/* Call once at startup (installs SIGINT handler, ignores SIGTTIN). */
void ctl_init(void);

/* Call after every successful registration (new socket + new worker id).
 * Clears the deferred-message queue and the connection-lost flag. */
void ctl_set_connection(int sched_fd, int worker_id);

/* The single way worker code should write a frame to the scheduler socket
 * from now on (thread-safe, via wlink_send). */
int ctl_send(uint32_t type, const void *payload, uint32_t len);

/* jobrun tells us which job is executing (-1 = none). */
void ctl_set_running(int64_t job_id);

int ctl_draining(void);
int ctl_conn_lost(void);
int ctl_has_pending(void);

/* Handle a pending Ctrl+C and any complete lines already typed on stdin.
 * Never blocks. */
void ctl_service(void);

/* Wait up to timeout_ms for the scheduler socket / stdin / a signal.
 * Reads at most ONE scheduler message: a MSG_KILL_JOB is handled here, any
 * other message is queued for ctl_next_msg(). running_job_id = -1 if idle. */
int ctl_wait(int64_t running_job_id, int timeout_ms);

/* Next scheduler message: from the deferred queue first, otherwise a
 * blocking recv. Same return convention as recv_msg (0 = ok). */
int ctl_next_msg(uint32_t *type, void **payload, uint32_t *len);

#endif