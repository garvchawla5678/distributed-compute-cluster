#!/bin/bash
# Milestone 4, Section 14 (checkpoints & live migration) end-to-end tests.
# Real scheduler, workers and clients on this machine. Works on macOS and Linux.
# Run from the repo root:   bash tests/m4_test.sh
# Needs all three M4 parts (scheduler A, worker B, client/glue C). Takes ~3 minutes.
#
#   Cluster 1 (2 workers):  migrate to the other worker, status checkpoint line,
#                           error cases, job that never checkpoints, kill -9 a worker.
#   Cluster 2 (1 worker):   migrate falls back to the same worker, preemption resumes.

cd "$(dirname "$0")/.." || exit 1
ROOT=$(pwd)
B=$ROOT/build
T=$(mktemp -d /tmp/m4test.XXXXXX)
PIDS=()
PASS=0; FAIL=0

cleanup() {
    exec 3>&- 2>/dev/null
    for p in "${PIDS[@]}"; do kill -9 "$p" 2>/dev/null; done
    pkill -9 -f "$T/counter" 2>/dev/null
    wait 2>/dev/null
}
trap cleanup EXIT

ok()   { echo "  PASS  $1"; PASS=$((PASS+1)); }
bad()  { echo "  FAIL  $1"; FAIL=$((FAIL+1)); }
check(){ if grep -qE -- "$3" "$2"; then ok "$1"; else bad "$1   (expected /$3/ in $(basename "$2"))"; fi; }
check_not(){ if grep -qE -- "$3" "$2"; then bad "$1   (found /$3/ in $(basename "$2"))"; else ok "$1"; fi; }
count(){ grep -cE -- "$2" "$1" 2>/dev/null | tr -d ' '; }
wait_for(){                     # wait_for <file> <regex> <seconds>
    local i=0
    while ! grep -qE -- "$2" "$1" 2>/dev/null; do
        sleep 0.25; i=$((i+1)); [ $i -ge $(( $3 * 4 )) ] && return 1
    done
    return 0
}
wait_count(){                   # wait_count <file> <regex> <n> <seconds>
    local i=0
    while [ "$(count "$1" "$2")" -lt "$3" ]; do
        sleep 0.25; i=$((i+1)); [ $i -ge $(( $4 * 4 )) ] && return 1
    done
    return 0
}
send(){ echo "$1" >&3; }

# submit "<args>" -> sets JID to the new job id
submit(){
    local before; before=$(count "$O" "Job id = [0-9]+")
    send "submit $1"
    wait_count "$O" "Job id = [0-9]+" $((before + 1)) 10 || { JID=0; return 1; }
    JID=$(grep -oE "Job id = [0-9]+" "$O" | tail -1 | grep -oE "[0-9]+$")
}
# worker_of <jid> -> worker id from the latest "Job N ... RUNNING on Worker W"
worker_of(){ grep -oE "Job $1 (\(attempt [0-9]+\) )?RUNNING on Worker [0-9]+" "$O" | tail -1 | grep -oE "[0-9]+$"; }
# last_start <jid> -> value of the last "start N" line printed by `logs <jid>`
last_start(){
    local from; from=$(( $(wc -l < "$O") + 1 ))
    send "logs $1"
    sleep 2
    tail -n +"$from" "$O" | grep -oE "start [0-9]+" | tail -1 | grep -oE "[0-9]+$"
}

start_cluster(){                # start_cluster <name> <nworkers>
    CL=$1
    P=$(( 20000 + RANDOM % 20000 )); D=$(( P + 1 ))
    "$B/scheduler" $P PRIORITY -discovery-port $D > "$T/$CL.sched.log" 2>&1 &
    PIDS+=($!)
    wait_for "$T/$CL.sched.log" "Listening" 5 || { cat "$T/$CL.sched.log"; exit 1; }
    WPIDS=(); WIDS=()
    for i in $(seq 1 "$2"); do
        mkdir -p "$T/$CL.w$i"
        ( cd "$T/$CL.w$i" && OSN_CACHE_DIR="$T/$CL.w$i/cache" \
          exec "$B/worker" 127.0.0.1 $P -cores 2 -ram 2048 -discovery-port $D ) \
            < /dev/null > "$T/$CL.w$i.log" 2>&1 &
        PIDS+=($!); WPIDS+=($!)
        wait_for "$T/$CL.w$i.log" "as Worker [0-9]+" 20 || { cat "$T/$CL.w$i.log"; exit 1; }
        WIDS+=("$(grep -oE "as Worker [0-9]+" "$T/$CL.w$i.log" | head -1 | grep -oE "[0-9]+$")")
    done
    O=$T/$CL.client.out
    rm -f "$T/$CL.in"; mkfifo "$T/$CL.in"
    "$B/client" 127.0.0.1 $P -user mdot -discovery-port $D < "$T/$CL.in" > "$O" 2>&1 &
    PIDS+=($!)
    exec 3>"$T/$CL.in"
    wait_for "$O" "logged in" 15 || { cat "$O"; exit 1; }
}
stop_cluster(){
    exec 3>&- 2>/dev/null
    for p in "${PIDS[@]}"; do kill -9 "$p" 2>/dev/null; done
    pkill -9 -f "$T/counter" 2>/dev/null
    wait 2>/dev/null
    PIDS=()
}

echo "== Building =="
make >/dev/null 2>"$T/build.err" && make tests >/dev/null 2>>"$T/build.err" || { cat "$T/build.err"; exit 1; }
if grep -qi warning "$T/build.err"; then bad "build has warnings"; cat "$T/build.err"; else ok "build (no warnings)"; fi
cp tests/bin/counter "$T/counter" && chmod 755 "$T" "$T/counter"
C=$T/counter
R="-ram 100 -time 120"

# =====================================================================
echo; echo "== Cluster 1: two workers =="
start_cluster c1 2

echo; echo "-- 1. migrate moves the job to the other worker and it continues from its checkpoint --"
submit "$C 60 300 -cores 1 $R -prio 2"; J1=$JID
wait_for "$O" "Job $J1 RUNNING on Worker [0-9]+" 10 || bad "job $J1 never started"
FROM=$(worker_of "$J1")
sleep 3                                             # ~10 counts, several checkpoints
send "status $J1"
wait_for "$O" "Checkpoint: #[0-9]+" 5
check "status shows 'Checkpoint: #n, <bytes> bytes, <age>s ago'" "$O" "Checkpoint: #[1-9][0-9]*, [0-9]+ bytes, [0-9]+s ago"
send "migrate $J1"
wait_for "$O" "Migrating Job $J1 off Worker" 5
check "client: [Client] Migrating Job off Worker <from>, resume from checkpoint #n>0" "$O" \
      "\[Client\] Migrating Job $J1 off Worker $FROM\. It will resume from checkpoint #[1-9][0-9]*\."
wait_for "$O" "Job $J1 stopped on Worker $FROM" 6
check "event: stopped ... moved back to QUEUED; resumes from checkpoint #n" "$O" \
      "\[Event\] Job $J1 stopped on Worker $FROM and moved back to QUEUED; it resumes from checkpoint #[1-9][0-9]*\."
wait_count "$O" "Job $J1 (\(attempt [0-9]+\) )?RUNNING on Worker" 2 10
TO=$(worker_of "$J1")
if [ -n "$TO" ] && [ "$TO" != "$FROM" ]; then ok "restarted on the other worker ($FROM -> $TO)"; else bad "did not move off Worker $FROM (now '$TO')"; fi
check_not "migration did not use an attempt (no '(attempt 2)')" "$O" "Job $J1 \(attempt 2\)"
wait_for "$O" "Job $J1 COMPLETED" 30 || bad "job $J1 did not complete after migration"
S=$(last_start "$J1")
if [ -n "$S" ] && [ "$S" -gt 0 ]; then ok "continued from count $S, not from 0"; else bad "restarted from 0 (last start='$S')"; fi

echo; echo "-- 2. migrate error cases --"
send "migrate 999"
wait_for "$O" "Error: .*999" 5
check "unknown job -> error" "$O" "Error: Job 999 does not exist"
submit "$C 10 300 -cores 3 $R -prio 2"; JQ=$JID      # no worker has 3 cores: stays QUEUED
sleep 1
send "migrate $JQ"
wait_for "$O" "Error: Job $JQ is not RUNNING" 5
check "QUEUED job -> error" "$O" "Error: Job $JQ is not RUNNING"
send "cancel $JQ"
send "migrate $J1"
wait_for "$O" "Error: Job $J1 is not RUNNING" 5
check "COMPLETED job -> error" "$O" "Error: Job $J1 is not RUNNING"

echo; echo "-- 3. a job that never writes state restarts from scratch --"
submit "$C 15 300 0 -cores 1 $R -prio 2"; JN=$JID
wait_for "$O" "Job $JN RUNNING on Worker" 10
sleep 2
send "migrate $JN"
wait_for "$O" "Migrating Job $JN off" 5
check "ack says it restarts from the beginning" "$O" "Migrating Job $JN off Worker [0-9]+\. It will restart from the beginning"
wait_for "$O" "Job $JN COMPLETED" 30 || bad "job $JN did not complete"
S=$(last_start "$JN")
if [ "$S" = "0" ]; then ok "no checkpoint -> started again from 0"; else bad "expected start 0, got '$S'"; fi

echo; echo "-- 4. kill -9 the worker: after the dead-worker timeout the job resumes elsewhere --"
submit "$C 70 300 -cores 1 $R -prio 2"; JK=$JID
wait_for "$O" "Job $JK RUNNING on Worker" 10
ON=$(worker_of "$JK")
sleep 3
VICTIM=""
for i in "${!WIDS[@]}"; do [ "${WIDS[$i]}" = "$ON" ] && VICTIM=${WPIDS[$i]}; done
kill -9 "$VICTIM" 2>/dev/null
pkill -9 -f "osn_job_$JK/" 2>/dev/null               # the machine "died": its job dies too
wait_for "$O" "Job $JK \(attempt 2\) RUNNING on Worker" 30 && ok "rescued after Worker $ON died (uses an attempt)" \
    || bad "job $JK not rescued within 30s"
wait_for "$O" "Job $JK COMPLETED" 40 || bad "job $JK did not complete after rescue"
S=$(last_start "$JK")
if [ -n "$S" ] && [ "$S" -gt 0 ]; then ok "resumed from checkpoint ($S) after worker death"; else bad "restarted from 0 after worker death (start='$S')"; fi
stop_cluster

# =====================================================================
echo; echo "== Cluster 2: one worker =="
start_cluster c2 1

echo; echo "-- 5. only one worker: migrate falls back to the same worker --"
submit "$C 30 300 -cores 1 $R -prio 2"; JS=$JID
wait_for "$O" "Job $JS RUNNING on Worker" 10
sleep 3
send "migrate $JS"
wait_for "$O" "Job $JS stopped on Worker" 8
wait_count "$O" "Job $JS (\(attempt [0-9]+\) )?RUNNING on Worker ${WIDS[0]}" 2 10 \
    && ok "came back on the same worker (${WIDS[0]})" || bad "did not restart on the only worker"
check_not "no attempt used" "$O" "Job $JS \(attempt 2\)"
wait_for "$O" "Job $JS COMPLETED" 30 || bad "job $JS did not complete"
S=$(last_start "$JS")
if [ -n "$S" ] && [ "$S" -gt 0 ]; then ok "continued from $S on the same worker"; else bad "restarted from 0 (start='$S')"; fi

echo; echo "-- 6. a preempted checkpointing job resumes from its last checkpoint --"
submit "$C 50 300 -cores 2 $R -prio 3 -preemptible"; JP=$JID
wait_for "$O" "Job $JP RUNNING on Worker" 10
sleep 3
submit "$C 5 300 0 -cores 2 $R -prio 1"; JH=$JID
wait_for "$O" "Job $JP preempted on Worker" 10 && ok "low-priority job preempted" || bad "job $JP was not preempted"
wait_for "$O" "Job $JH COMPLETED" 20 || bad "priority-1 job $JH did not complete"
wait_for "$O" "Job $JP COMPLETED" 40 || bad "preempted job $JP did not complete"
S=$(last_start "$JP")
if [ -n "$S" ] && [ "$S" -gt 0 ]; then ok "preempted job resumed from $S"; else bad "preempted job restarted from 0 (start='$S')"; fi
stop_cluster

echo
echo "== Summary: $PASS passed, $FAIL failed =="
echo "(logs kept in $T)"
[ $FAIL -eq 0 ]