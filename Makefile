# Builds three binaries into build/:  scheduler, worker, client.
#   make            build all three
#   make scheduler  build just the scheduler  (same for worker / client)
#   make clean      remove build/
#   make tests      build the sample test jobs in tests/ into tests/bin/

CC      ?= cc
CSTD    := -std=gnu11
WARN    := -Wall -Wextra
CFLAGS  ?= $(CSTD) $(WARN) -g -O2 -Isrc/common
LDFLAGS ?=

UNAME_S := $(shell uname -s)

ifeq ($(UNAME_S),Linux)
  LDLIBS += -lpthread -lrt
endif
ifeq ($(UNAME_S),Darwin)
  LDLIBS += -lpthread
endif

BUILD   := build
COMMON_SRC := $(wildcard src/common/*.c)
COMMON_OBJ := $(COMMON_SRC:src/common/%.c=$(BUILD)/common/%.o)

BINS := $(BUILD)/scheduler $(BUILD)/worker $(BUILD)/client

WORKER_SRC := src/worker/sysinfo.c src/worker/discovery.c src/worker/jobrun.c
WORKER_OBJ := $(WORKER_SRC:src/worker/%.c=$(BUILD)/worker_obj/%.o)

SCHED_SRC := src/scheduler/job_queue.c src/scheduler/worker.c src/scheduler/client_table.c
SCHED_OBJ := $(SCHED_SRC:src/scheduler/%.c=$(BUILD)/scheduler_obj/%.o)

.PHONY: all clean tests dirs scheduler worker client
all: dirs $(BINS)

scheduler: $(BUILD)/scheduler
worker: $(BUILD)/worker
client: $(BUILD)/client

dirs:
	@mkdir -p $(BUILD)/common $(BUILD)/worker_obj $(BUILD)/scheduler_obj

# Shared objects
$(BUILD)/common/%.o: src/common/%.c | dirs
	$(CC) $(CFLAGS) -c $< -o $@

# Worker helper objects
$(BUILD)/worker_obj/%.o: src/worker/%.c | dirs
	$(CC) $(CFLAGS) -Isrc/worker -c $< -o $@

# Scheduler helper objects
$(BUILD)/scheduler_obj/%.o: src/scheduler/%.c | dirs
	$(CC) $(CFLAGS) -Isrc/scheduler -c $< -o $@

# Each program = its own .c + the shared objects
$(BUILD)/scheduler: src/scheduler/scheduler.c $(COMMON_OBJ) $(SCHED_OBJ) | dirs
	$(CC) $(CFLAGS) -Isrc/scheduler $< $(COMMON_OBJ) $(SCHED_OBJ) -o $@ $(LDFLAGS) $(LDLIBS)

$(BUILD)/worker: src/worker/worker.c $(COMMON_OBJ) $(WORKER_OBJ) | dirs
	$(CC) $(CFLAGS) -Isrc/worker $< $(COMMON_OBJ) $(WORKER_OBJ) -o $@ $(LDFLAGS) $(LDLIBS)

$(BUILD)/client: src/client/client.c $(COMMON_OBJ) | dirs
	$(CC) $(CFLAGS) $< $(COMMON_OBJ) -o $@ $(LDFLAGS) $(LDLIBS)

# Sample test jobs 
tests:
	@mkdir -p tests/bin
	@for f in tests/*.c; do \
		[ -e "$$f" ] || continue; \
		echo "CC $$f"; \
		$(CC) $(CSTD) $(WARN) -O2 "$$f" -o tests/bin/$$(basename $$f .c); \
	done

mock: dirs $(COMMON_OBJ)
	@mkdir -p tests/bin
	$(CC) $(CFLAGS) tests/tools/mock_scheduler.c $(COMMON_OBJ) \
		-o tests/bin/mock_scheduler $(LDFLAGS) $(LDLIBS)

clean:
	rm -rf $(BUILD) tests/bin
