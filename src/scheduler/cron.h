#ifndef CRON_H
#define CRON_H

#include <stddef.h>
#include <stdint.h>
#include "job_queue.h"

/* Section 12: recurring (cron) jobs.
 *
 * `submit ... -every <sec>` registers a TEMPLATE (own id numbering, from 1),
 * not a job. cron_tick() -- called about once a second from the scheduler
 * loop -- drops a fresh copy into the normal queue whenever a template is due:
 * new job id, same command/resources/user/flags. The first copy goes in
 * immediately; after that one every <every> seconds, even if the previous
 * copy is still running. cancel-cron stops FUTURE copies only.
 *
 * All functions lock their own mutex; callers must NOT hold g_state_mutex. */

/* Register a template. Copies everything it needs out of `spec` (deps must be
 * NULL: -every can't be combined with -depends-on). Injects the first copy
 * right away. Returns 0 and sets *out_tid, or -1 (err filled in). */
int cron_register(const submit_spec_t *spec, int every_sec,
                  uint64_t *out_tid, char *err, size_t err_sz);

/* Inject every due copy. Cheap; safe to call often. */
void cron_tick(void);

/* `crons`: one line per template
 *   "<tid> <every> <runs> <user> <ACTIVE|CANCELLED> <command...>\n"
 * Caller must free(*out). Returns 0 on success. */
int cron_format_list(char **out, uint32_t *out_len);

/* `cancel-cron <tid>`: 0 = cancelled; -1 = error (msg filled in). */
int cron_cancel(uint64_t tid, const char *by_user, char *msg, size_t msg_sz);

#endif