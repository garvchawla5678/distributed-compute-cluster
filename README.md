# Distributed Compute Cluster (C, plain TCP)

A small compute cluster written in C11. A user **submits a program**, the **scheduler** picks a
machine, a **worker** runs it under resource limits, and the output streams back to the user's
**client**. Everything talks over plain TCP sockets with a text protocol; machines find each other
with UDP broadcast. It runs on Linux and macOS (WSL2 works on Windows).

| Program | Role |
|---|---|
| `build/scheduler` | Central server: job queue, scheduling decisions, worker health, logs, checkpoints |
| `build/worker` | Runs jobs (fork + execvp) under limits, streams output, sends heartbeats + telemetry |
| `build/client` | Interactive prompt: `submit`, `status`, `logs`, `cancel`, `nodes`, `crons`, `migrate`, ... |

All four milestones (Sections 2–14 of `description.txt`, 400 marks) are implemented.

---

## Build

```bash
make            # build/scheduler, build/worker, build/client  (gcc/clang, -Wall -Wextra, no warnings)
make tests      # sample test jobs in tests/*.c  -> tests/bin/
make -C sample_test   # the TA's sample jobs -> sample_test/<name>
make clean
```
Needs a C compiler, `make`, and pthreads. On macOS run `xcode-select --install` first.

## Run

```bash
./build/scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>]
sudo ./build/worker [<scheduler_ip> <port>] -cores <n> -ram <MB> [-gpu <n>] [-discovery-port <port>]
./build/client [<scheduler_ip> <port>] [-user <name>] [-discovery-port <port>]
```
- Workers and clients find the scheduler by **UDP broadcast** (default port 9999: 3 tries, 2 s
  each). The `ip port` arguments are only a fallback for when broadcast is blocked.
- Run workers with **sudo**: each job then runs as `nobody`. Without root the worker warns and
  runs jobs as you.
- Several workers on one machine: give each its own cache folder with `OSN_CACHE_DIR=/tmp/cacheN`.

Example (one machine):
```bash
./build/scheduler 5000 PRIORITY
sudo ./build/worker -cores 2 -ram 2048
./build/client -user mdot
client> submit ./tests/bin/hello -cores 1 -ram 64 -time 10 -prio 2
client> logs 1
```

## Client commands

| Command | What it does |
|---|---|
| `submit <binary\|cmd> [args] -cores N -ram MB -time S -prio 1-3 [flags]` | Submit a job. A path is shipped to the worker; a bare command (`ls`) runs by name |
| &nbsp;&nbsp;`-gpu N` | GPUs the job needs |
| &nbsp;&nbsp;`-depends-on 1,2,g3` | Start only after these jobs / every job in group 3 complete (§8) |
| &nbsp;&nbsp;`-group N` | Put the job in a group (§8) |
| &nbsp;&nbsp;`-preemptible` | May be killed to make room for a priority-1 job (§10) |
| &nbsp;&nbsp;`-every S` | Register a recurring (cron) template instead of one job (§12) |
| `status <id>` | State, worker, owner, live RAM/CPU/page faults, dependencies, latest checkpoint |
| `logs <id>` / `logs <id> -f` | Output so far / follow live until Ctrl+C |
| `cancel <id>` | Cancel a QUEUED, WAITING or RUNNING job |
| `nodes` | Every worker: state, free/total cores, RAM, GPUs, running jobs |
| `crons` / `cancel-cron <id>` | List recurring templates / stop future copies |
| `migrate <id>` | Move a RUNNING job to another worker; it resumes from its checkpoint (§14) |
| `help` | All of the above |

On a worker's terminal, typing `drain` (or pressing Ctrl+C) finishes its running jobs and exits cleanly (§9).

## Features by spec section

| § | Feature | Where |
|---|---|---|
| 2 | Startup, UDP discovery with fallback, worker registration, core/RAM clamping | `common/net.c`, `worker/discovery.c`, `scheduler/scheduler.c` |
| 3 | Client login, prompt, async `[Event]` lines via `poll()` | `client/client.c` |
| 4A | Thread per connection, bounded thread-safe queue (1024, `QUEUE_FULL`) | `scheduler/job_queue.c` |
| 4B | FIFO and PRIORITY with 10 s aging | `scheduler/job_queue.c`, `scheduler.c` |
| 4C | Heartbeats every 2 s, SUSPECTED → DEAD, rescue with 3-attempt limit | `scheduler/worker.c` |
| 4D | Load-aware choice (CPU %, running jobs), logged | `scheduler/worker.c` |
| 5A–B | Per-job dir, drop to `nobody`, CPU/RAM/NPROC limits, wall-clock timeout, output capture | `worker/jobrun.c` |
| 5C–E | Cancel (SIGKILL + reap), live telemetry, crash diagnosis | `worker/jobrun.c`, `telemetry.c`, `control.c` |
| 6 | Streaming logs, 64 KB per-job buffer, `logs -f` | `scheduler/client_table.c` |
| 7 | One `log_line()` with `[HH:MM:SS] [TAG]` | `common/log.c` |
| 8 | Dependencies, groups, cascading cancel | `scheduler/deps.c`, `job_queue.c` |
| 9 | Graceful draining | `worker/control.c`, `scheduler/worker.c` |
| 10 | Preemption (lowest priority first, just enough, hold until P1 starts) | `scheduler/worker.c`, `scheduler.c` |
| 11 | Fair-share quotas (> 50 % of cluster cores) | `scheduler/job_queue.c`, `scheduler.c` |
| 12 | Cron templates (`-every`, `crons`, `cancel-cron`) | `scheduler/cron.c` |
| 13 | Content-hash executable cache, cache-aware placement, LRU limit | `worker/cache.c`, `common/hash.c`, `scheduler/worker.c` |
| 14 | Checkpoints (`OSN_CHECKPOINT_DIR`) and live migration | `worker/jobrun.c`, `scheduler/worker.c`, `client_table.c` |

## Layout

```
src/common/     protocol.h (every message type + payload format), net.c (framing, discovery),
                log.c, hash.c (SHA-256)
src/scheduler/  scheduler.c (main + scheduling pass), worker.c (worker table, heartbeats,
                results, preemption, cache-aware choice), client_table.c (client commands),
                job_queue.c, deps.c, cron.c
src/worker/     worker.c (main loop), jobrun.c (run one job), control.c (drain / kill / message
                queue), wlink.c (thread-safe scheduler link + job registry), cache.c,
                telemetry.c, sysinfo.c, discovery.c
src/client/     client.c
tests/          automated test scripts, test jobs (*.c, counter.sh), tools/ (mock schedulers)
sample_test/    the TA's sample jobs and demo script (TEST.md)
```

Wire format: every TCP message is `[uint32 length][uint32 type][payload]` (network byte order).
Payloads are newline-delimited text, documented next to each type in `src/common/protocol.h`.

## Notes and limits

- **The client and scheduler must share a filesystem for binaries.** The scheduler reads the path
  the client sends, so submit binaries from the scheduler's machine, or use the same path on both.
- **Binary size and compatibility.** Shipped binaries must be < 1 MiB, and built for the workers'
  OS/CPU. Bare commands (`echo`, `sleep`) work anywhere.
- **Limits are enforced as the spec asks.** `-time` is enforced by RLIMIT_CPU plus a wall-clock
  timer; `-ram` by RLIMIT_AS on Linux and by RSS polling on macOS.
- **Jobs that fork may fail.** `RLIMIT_NPROC` is 64 and counted per user, which is why workers
  should run under sudo so jobs run as `nobody`.
