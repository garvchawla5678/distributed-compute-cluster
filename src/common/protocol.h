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
    MSG_CRONS_REQ         = 30,  // client -> scheduler: list cron templates (Section 12)
    MSG_CRONS_RESP        = 31,  // scheduler -> client: one line per template
    MSG_CANCEL_CRON       = 32,  // client -> scheduler: "<template_id>\n"

    // asynchronous push to the submitting client
    MSG_EVENT             = 40,  // scheduler -> client: "[Event] ..." line 

    // scheduler <-> worker
    MSG_ASSIGN_JOB        = 50,  // scheduler -> worker: run this job        
    MSG_BINARY_CHUNK      = 51,  // scheduler -> worker: file bytes
    MSG_JOB_OUTPUT        = 52,  // worker -> scheduler: output.log bytes    
    MSG_JOB_RESULT        = 53,  // worker -> scheduler: completed/failed    
    MSG_HEARTBEAT         = 54,  // worker -> scheduler
    MSG_KILL_JOB          = 55,  // scheduler -> worker: "<job_id>\n" -> SIGKILL + reap that job
    MSG_WORKER_DRAIN      = 56,  // worker -> scheduler: (empty) "I am DRAINING" (Section 9)

    MSG_ERROR             = 90, 
    MSG_OK                = 91   
} msg_type_t;


typedef enum {
    SUBMIT_OK = 0,        // accepted
    SUBMIT_QUEUE_FULL,    // queue at capacity
    SUBMIT_BAD_REQUEST    // malformed flags, unreadable binary, etc.
} submit_result_t;

typedef enum {
    RESULT_COMPLETED = 0,
    RESULT_FAILED,
    RESULT_CANCELLED      // worker killed it because the scheduler sent MSG_KILL_JOB (5C)
} job_result_t;

/* ---- Milestone 2, Part C payload formats (newline-delimited text) ----
 *
 * MSG_SUBMIT      client -> scheduler
 *     "<cores> <ram> <time> <prio> <gpu> <transfer>[ deps=1,2,g3][ group=<id>][ preempt=1][ every=<sec>]\n<cmd> <args>\n"
 *     (Section 8: deps/group; 10: preempt; 12: every. Unknown keys are rejected.)
 * MSG_SUBMIT_ACK  scheduler -> client   "<result> <job_id> <STATE|ERR> [info]\n"
 *     e.g. "0 7 QUEUED", "0 8 WAITING 1,3", "0 9 CANCELLED dependency Job 4 FAILED",
 *          "2 0 ERR Job 99 does not exist."
 *     -every registers a template instead: "0 0 CRON <template_id> <every>"
 * MSG_CRONS_RESP  "<tid> <every> <runs> <user> <ACTIVE|CANCELLED> <command...>\n" per template
 * MSG_CANCEL_CRON "<tid>\n" -> MSG_OK "<message>" | MSG_ERROR "<reason>"
 * MSG_STATUS_RESP line 1 "<id> <STATE> <worker|None> <user>", then optional
 *     "Waiting on: ...", "Group: N", "Preemptible: yes", "Reason: ..." lines.
 * MSG_CANCEL      client -> scheduler   "<job_id>\n"
 *                 reply: MSG_OK "Job <id> cancelled.\n" | MSG_ERROR "<reason>\n"
 * MSG_KILL_JOB    scheduler -> worker   "<job_id>\n"
 * MSG_JOB_RESULT  worker -> scheduler   "<job_id> COMPLETED|FAILED|CANCELLED <code> <diagnosis>\n"
 * MSG_WORKER_DRAIN worker -> scheduler  (no payload)
 * MSG_LOGS_REQ    client -> scheduler   "<job_id> <mode>\n"  mode 0=snapshot, 1=follow, 2=stop following
 * MSG_LOGS_CHUNK  scheduler -> client   "<job_id>\n<raw bytes>"
 * MSG_LOGS_END    scheduler -> client   "<job_id> <STATE>\n"  (STATE = job state name when sent)
 */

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