#ifndef PROTOCOL_H
#define PROTOCOL_H

#include<stdint.h>

#define DEFAULT_DISCOVERY_PORT 9999   // UDP discovery port default      
#define DISCOVERY_TIMEOUT_SEC  2      // wait per discovery attempt      
#define DISCOVERY_RETRIES      3      // discovery attempts before fallback
#define OUTPUT_POLL_MS         500

#define QUEUE_CAPACITY         1024    /* bounded job queue capacity (4A) */

#define MAX_NAME               64      // usernames, tags, etc.
#define MAX_CMD                1024    // submitted command/args
#define MAX_MSG                (1<<20) // 1 MiB max single framed message 

#define HASH_HEX_LEN           64      
#define DEFAULT_CACHE_DIR      "cache" 
#define DEFAULT_CACHE_SIZE_MB  512    

// Section 14
#define CHECKPOINT_ENV         "OSN_CHECKPOINT_DIR"  // env var the worker sets for every job
#define CHECKPOINT_FILE        "state"               // job writes tmp file, then rename()s to this
#define CHECKPOINT_MAX_BYTES   (64 * 1024)           
#define MIGRATE_GRACE_SEC      2                     // SIGTERM, then SIGKILL after this many seconds

// job states
typedef enum {
    JOB_QUEUED = 0,       // waiting for a worker with free resources        
    JOB_RUNNING,          // executing on a worker                           
    JOB_COMPLETED,        // exit code 0                                     
    JOB_FAILED,           // non-zero exit, signal, timeout, etc.            
    JOB_CANCELLED,        // cancelled by user or failed dependency          
    JOB_WAITING,          // blocked on dependencies                   
    JOB_LOST,             // was RUNNING on a now-DEAD worker 
    JOB_FAILED_PERMANENT  // exceeded retry limit                            
} job_state_t;

// worker states
typedef enum {
    WORKER_ALIVE = 0,     // healthy, eligible for new jobs                  
    WORKER_SUSPECTED,     // missed heartbeat(s); no new jobs                
    WORKER_DEAD,          // 3 misses; jobs rescued                          
    WORKER_DRAINING       // finishing jobs then exiting                
} worker_state_t;

typedef enum {
    OSN_SCHED_FIFO = 0,
    OSN_SCHED_PRIORITY
} sched_algo_t;

// Framing: every TCP message is [uint32_t length][uint32_t type][payload of `length` bytes]
typedef enum {
    // discovery 
    MSG_DISCOVER_REQ      = 1,   // worker/client -> scheduler (broadcast)   
    MSG_DISCOVER_RESP     = 2,   // scheduler -> requester: "ip:port"        

    // session setup
    MSG_CLIENT_LOGIN      = 10,  // client -> scheduler: username            
    MSG_WORKER_REGISTER   = 11,  // worker -> scheduler: cores/ram/gpu       
    MSG_WORKER_REGISTERED = 12,  // scheduler -> worker: assigned worker id  

    //client commands 
    MSG_SUBMIT            = 20,  // client -> scheduler
    MSG_SUBMIT_ACK        = 21,  // scheduler -> client: job id (or QUEUE_FULL) 
    MSG_STATUS_REQ        = 22,  // client -> scheduler: job id              
    MSG_STATUS_RESP       = 23,  // scheduler -> client                      
    MSG_NODES_REQ         = 24,  // client -> scheduler                      
    MSG_NODES_RESP        = 25,  // scheduler -> client                      
    MSG_LOGS_REQ          = 26,  // client -> scheduler: job id [follow]     
    MSG_LOGS_CHUNK        = 27,  // scheduler -> client: output bytes        
    MSG_LOGS_END          = 28,  // scheduler -> client: footer/end of logs  
    MSG_CANCEL            = 29,  // client -> scheduler: job id     
    MSG_CRONS_REQ         = 30,  // client -> scheduler: (empty) list crons (§12)
    MSG_CRONS_RESP        = 31,  // scheduler -> client: cron template lines (§12)
    MSG_CANCEL_CRON       = 32,  // client -> scheduler: "<template_id>\n" (§12)
    MSG_MIGRATE           = 33,  // client -> scheduler: "<job_id>\n" -> MSG_OK | MSG_ERROR (§14)

    // asynchronous push to the submitting client
    MSG_EVENT             = 40,  // scheduler -> client: "[Event] ..." line 

    // scheduler <-> worker
    MSG_ASSIGN_JOB        = 50,  // scheduler -> worker: run this job        
    MSG_BINARY_CHUNK      = 51,  // scheduler -> worker: file bytes
    MSG_JOB_OUTPUT        = 52,  // worker -> scheduler: output.log bytes    
    MSG_JOB_RESULT        = 53,  // worker -> scheduler: completed/failed    
    MSG_HEARTBEAT         = 54,  // worker -> scheduler
    MSG_KILL_JOB          = 55,  // scheduler -> worker: "<job_id>[ PREEMPT| CANCEL| MIGRATE]\n"
    MSG_WORKER_DRAIN      = 56,  // worker -> scheduler: (empty) "I am DRAINING" (Section 9)
    MSG_CACHE_INVENTORY   = 57,  // worker -> scheduler: "<count>\n<hash1>\n..." (§13)
    MSG_CACHE_MISS        = 58,  // worker -> scheduler: "<job_id> <hash>\n" (§13)
    MSG_CHECKPOINT        = 59,  // both ways: "<job_id> <seq> <len>\n<len raw bytes>" (§14)

    MSG_ERROR             = 90, 
    MSG_OK                = 91   
} msg_type_t;

/* ---- Section 14 payload formats (checkpoints & migration) ----
 *
 * MSG_MIGRATE     client -> scheduler   "<job_id>\n"
 *     reply MSG_OK    "Migrating Job <id> off Worker <w>. It will resume from checkpoint #<n>.\n"
 *                     (n = 0: "... It will restart from the beginning (no checkpoint yet).\n")
 *                     The client prints it with a "[Client] " prefix.
 *        or MSG_ERROR "Job <id> does not exist.\n" | "Job <id> is not RUNNING (state X).\n"
 * MSG_KILL_JOB    scheduler -> worker   "<job_id> MIGRATE\n"
 *     worker: SIGTERM the job's process group, SIGKILL after MIGRATE_GRACE_SEC if still alive,
 *     one last checkpoint check, then MSG_JOB_RESULT "<job_id> MIGRATED -1 Migrated by request\n".
 *     If the job finished on its own during the grace period, report COMPLETED/FAILED as usual.
 * MSG_CHECKPOINT  "<job_id> <seq> <len>\n<len raw bytes>", len <= CHECKPOINT_MAX_BYTES
 *     worker -> scheduler: $OSN_CHECKPOINT_DIR/state changed (seq = worker-local counter, info only).
 *        The scheduler accepts it only from the worker the job is RUNNING on, and numbers
 *        checkpoints itself (#1, #2, ...) across all workers; that number is shown to users.
 *     scheduler -> worker: restore before start, sent IMMEDIATELY BEFORE that job's
 *        MSG_ASSIGN_JOB under the same send_mutex (checkpoint, then assign, then binary).
 * MSG_STATUS_RESP extra line "Checkpoint: #<n>, <bytes> bytes, <age>s ago" | "Checkpoint: none"
 * MSG_EVENT       "[Event] Job <id> stopped on Worker <w> and moved back to QUEUED; it resumes from checkpoint #<n>.\n"
 */


typedef enum {
    SUBMIT_OK = 0,        // accepted
    SUBMIT_QUEUE_FULL,    // queue at capacity
    SUBMIT_BAD_REQUEST    // malformed flags, unreadable binary, etc.
} submit_result_t;

typedef enum {
    RESULT_COMPLETED = 0,
    RESULT_FAILED,
    RESULT_CANCELLED,      // worker killed it because the scheduler sent MSG_KILL_JOB (5C)
    RESULT_PREEMPTED,       // worker killed it because the scheduler sent MSG_KILL_JOB PREEMPT
    RESULT_MIGRATED
} job_result_t;

static inline const char *osn_result_name(job_result_t r) {
    switch (r) {
        case RESULT_COMPLETED: return "COMPLETED";
        case RESULT_CANCELLED: return "CANCELLED";
        case RESULT_PREEMPTED: return "PREEMPTED";
        case RESULT_MIGRATED:  return "MIGRATED";
        default:               return "FAILED";
    }
}

static inline const char *osn_job_state_name(job_state_t s) {
    switch (s) {
        case JOB_QUEUED:           return "QUEUED";
        case JOB_RUNNING:          return "RUNNING";
        case JOB_COMPLETED:        return "COMPLETED";
        case JOB_FAILED:           return "FAILED";
        case JOB_CANCELLED:        return "CANCELLED";
        case JOB_WAITING:          return "WAITING";
        case JOB_LOST:             return "LOST";
        case JOB_FAILED_PERMANENT: return "FAILED_PERMANENT";
        default:                   return "UNKNOWN";
    }
}

static inline const char *osn_worker_state_name(worker_state_t s) {
    switch (s) {
        case WORKER_ALIVE:     return "ALIVE";
        case WORKER_SUSPECTED: return "SUSPECTED";
        case WORKER_DEAD:      return "DEAD";
        case WORKER_DRAINING:  return "DRAINING";
        default:               return "UNKNOWN";
    }
}

#endif