## Setup (Sections 2, 3 and 6: `nodes`, `logs`)

1. Open three terminals with each running
    - scheduler (FIFO)
    - worker (1 core, 1024 ram) (run with sudo)
    - client

2. Run `nodes`, submit `sample_test/long` job, run `logs <id> -f`

### FIFO (Section 4B)

Submit the following jobs right after each other

```sh
submit ./sample_test/medium -cores 1 -ram 50 -time 10 -prio 3 

submit ./sample_test/quick  -cores 1 -ram 50 -time 10 -prio 3 

submit ./sample_test/quick  -cores 1 -ram 50 -time 10 -prio 1  

submit ./sample_test/quick  -cores 4 -ram 50 -time 10 -prio 2 

submit ./sample_test/quick  -cores 1 -ram 50 -time 10 -prio 2  
```

Expected : 
    
- first three runs in submission order, next two gets queued. 
- TODO : `Cancel` the 4th one, then the 5th one should run.

### Priority (Section 4B)

Close and open a new PRIORITY scheduler, rest all terminals as usual

Submit the above 5 jobs again.

Expected order : 1,3,5,2  (job 4 stays queued) 
Note : 1,2,3,4,5 here refers to the jobs in submission order

#### Aging

Now run this two (A,B): 

```sh
submit ./sample_test/hold  -cores 1 -ram 50 -time 20 -prio 1 
submit ./sample_test/quick -cores 1 -ram 50 -time 10 -prio 3
```

As soon as you get `Job <B> aged: ...` thing in scheduler log, run this job (C): 

```sh
submit ./sample_test/quick -cores 1 -ram 50 -time 10 -prio 2 
```

Expected order of completion : A, B, C (as B gets promoted after 10 sec, so runs before C)

## Heartbeat (Section 4C)

Submit a job (`nap`), kill the worker process

Expected : In scheduler log,
    - job <id> RUNNING -> LOST -> QUEUED, 
    - worker <id> -> SUSPECTED ... DEAD

## Load-aware scheduling (Section 4D)

Make sure to have 2 workers (4 cores each)

```sh
submit ./sample_test/long -cores 1 -ram 50 -time 100 -prio 2
submit ./sample_test/long -cores 1 -ram 50 -time 100 -prio 2
```

Expected : Both jobs run on different workers (idle vs busy)

## Limiting a job (Section 5)

- Submit `spin` job: expected - timeout exceeded
- Submit `segv` job: expected - segmentation fault
- Submit `leak` job: expected - memory limit exceeded
- Submit `forkbomb` job: expected - resources exceeded

## Dependency (Section 8)

- Submit a `medium` job, then submit another `medium` job with `-depends-on <previous-job>`

### Failed dependency

Run `exit3` job, then submit another job with `-depends-on <exit3-job>`
 
### Group dependency

```sh
submit ./sample_test/medium -cores 1 -ram 50 -time 10 -prio 2 -group 3 
submit ./sample_test/medium -cores 1 -ram 50 -time 10 -prio 2 -group 3 
submit ./sample_test/quick  -cores 1 -ram 50 -time 10 -prio 2 -depends-on g3  
```

## Drain (Section 9)

- Add a new worker

- submit the `nap` job.

- For the worker who is running the `nap` job, run `drain` command.

- Running `nodes` should show worker in `DRAINING` state

## Preemption (Section 10)

- Keep only one worker (4 cores)

Submit these two jobs right after each other: 

```sh
submit ./sample_test/long -cores 4 -ram 50 -time 100 -prio 3 -preemptible
submit ./sample_test/hello -cores 4 -ram 50 -time 10 -prio 1
```

Expected : First job gets preempted, second job runs, then first job resumes.

## Fair-share (Section 11)

Open a FIFO scheduler, 1 worker (4 core), 2 clients (`a1`, `a2` in different laptops)

Submit these jobs (a1, a2 refers to which client is submitting the job):
```sh
a1: submit ./sample_test/nap -cores 3 -ram 50 -time 100 -prio 2   
a2: submit ./sample_test/nap -cores 1 -ram 50 -time 100 -prio 2  

a1:  submit ./sample_test/hello -cores 1 -ram 50 -time 10 -prio 2
a2: submit ./sample_test/hello -cores 1 -ram 50 -time 10 -prio 2
```

Now cancel the 2nd job (a2's `nap`).

Expected : 3rd job will be skipped (a1 holds 3 of 4 cores), 4th job runs

## Cron (Section 12)

Submit `hello` job with `-every 5` flag

Run `cancel-cron <id>` to cancel it

## Caching (Section 13)

- `sudo rm -rf` the `cache` folder

- Open two workers (with 2 cores (W1) and 8 cores (W2) respectively), each with its own `OSN_CACHE_DIR`.

- Now, submit these jobs (A,B,C,D) right after each other:

```sh
submit ./sample_test/nap  -cores 3 -ram 50 -time 100 -prio 2 
submit ./sample_test/nap  -cores 3 -ram 50 -time 100 -prio 2
submit ./sample_test/hold -cores 1 -ram 50 -time 30  -prio 2 
submit ./sample_test/nap  -cores 1 -ram 50 -time 100 -prio 2
```

Expected :

- A, B clearly goes to W2 
- C goes to W1 (as W1 is idle, W2 is busy)
- D goes to W2 (due to caching, even tho W2 is busier)

## Migration (Section 14)

- Open 2 workers

- Submit the `counter` job

- After ~10 seconds, run `status <id>`. Note worker and checkpoint number.

- Run `migrate <id>`.

- Expected : Job should resume on the other worker from the checkpoint number noted.
