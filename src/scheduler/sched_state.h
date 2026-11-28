#ifndef SCHED_STATE_H
#define SCHED_STATE_H

#include <pthread.h>
#include "../common/protocol.h"

extern pthread_mutex_t g_state_mutex;
extern pthread_cond_t  g_sched_cond;
extern sched_algo_t    g_sched_algo;
extern volatile int    g_running;

void sched_wakeup(void);

#endif
