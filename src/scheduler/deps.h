#ifndef DEPS_H
#define DEPS_H

/* Section 8: move WAITING jobs forward.
 *   - every dependency COMPLETED                         -> QUEUED
 *   - any dependency FAILED / FAILED_PERMANENT / CANCELLED -> CANCELLED (cascades)
 * Sends the owner's [Event]s and logs each transition. Idempotent and cheap:
 * call it after any job reaches a final state, and the scheduler loop also
 * calls it every tick as a safety net.
 * Caller must NOT hold g_state_mutex. */
void deps_resolve(void);

#endif