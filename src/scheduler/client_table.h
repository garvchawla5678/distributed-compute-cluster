#ifndef CLIENT_TABLE_H
#define CLIENT_TABLE_H

#include <pthread.h>
#include <stdint.h>
#include "../common/protocol.h"

#define MAX_CLIENTS 256

void ct_init(void);
void ct_destroy(void);

/* Push an [Event] line to all connected clients logged in as `username`. */
void ct_send_event(const char *username, const char *event_line);

/* Forward a MSG_JOB_OUTPUT payload ("<job_id>\n<bytes>") as MSG_LOGS_CHUNK
 * to any clients currently following `job_id`. */
void ct_forward_log_chunk(uint64_t job_id, const char *payload, uint32_t len);

/* Section 6: MSG_JOB_OUTPUT payload ("<job_id>\n<bytes>") -> append bytes to the
 * job's 64 KiB buffer AND forward to live followers, atomically w.r.t. a client
 * starting `logs -f`. Caller must NOT hold g_state_mutex. */
void ct_append_and_forward(uint64_t job_id, const char *payload, uint32_t len);

/* Send MSG_LOGS_END "<job_id> <STATE>\n" and stop following for any clients
 * following `job_id`. Call AFTER the job reached its final state.
 * Caller must NOT hold g_state_mutex. */
void ct_finish_log_followers(uint64_t job_id);

/* Run the client message loop after receiving MSG_CLIENT_LOGIN.
 * Closes fd before returning. */
void handle_client_session(int fd, const char *username);

#endif