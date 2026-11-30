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

# Per-program sources (each program = all its .c files + the shared objects).
SCHED_SRC  := $(wildcard src/scheduler/*.c)
WORKER_SRC := $(wildcard src/worker/*.c)
CLIENT_SRC := $(wildcard src/client/*.c)

BINS := $(BUILD)/scheduler $(BUILD)/worker $(BUILD)/client

.PHONY: all clean tests mock mock-client dirs
all: dirs $(BINS)

dirs:
	@mkdir -p $(BUILD)/common

# Shared objects
$(BUILD)/common/%.o: src/common/%.c | dirs
	$(CC) $(CFLAGS) -c $< -o $@

# Each program = all its own .c files + the shared objects
$(BUILD)/scheduler: $(SCHED_SRC) $(COMMON_OBJ) | dirs
	$(CC) $(CFLAGS) $(SCHED_SRC) $(COMMON_OBJ) -o $@ $(LDFLAGS) $(LDLIBS)

$(BUILD)/worker: $(WORKER_SRC) $(COMMON_OBJ) | dirs
	$(CC) $(CFLAGS) $(WORKER_SRC) $(COMMON_OBJ) -o $@ $(LDFLAGS) $(LDLIBS)

$(BUILD)/client: $(CLIENT_SRC) $(COMMON_OBJ) | dirs
	$(CC) $(CFLAGS) $(CLIENT_SRC) $(COMMON_OBJ) -o $@ $(LDFLAGS) $(LDLIBS)

# Sample test jobs: every tests/*.c is a standalone single-file program (no
# common objects). Multi-file test tools live in tests/tools/ and are built by
# their own targets (e.g. `mock`), so they are NOT matched by this glob.
tests:
	@mkdir -p tests/bin
	@for f in tests/*.c; do \
		[ -e "$$f" ] || continue; \
		echo "CC $$f"; \
		$(CC) $(CSTD) $(WARN) -O2 "$$f" -o tests/bin/$$(basename $$f .c); \
	done

# Test-only mock scheduler used to exercise the worker in isolation. It needs
# the common objects + proto header, so it is built here rather than by `tests`.
mock: dirs $(COMMON_OBJ)
	@mkdir -p tests/bin
	$(CC) $(CFLAGS) tests/tools/mock_scheduler.c $(COMMON_OBJ) \
		-o tests/bin/mock_scheduler $(LDFLAGS) $(LDLIBS)

# Test-only mock scheduler that exercises the CLIENT (Part C) in isolation.
mock-client: dirs $(COMMON_OBJ)
	@mkdir -p tests/bin
	$(CC) $(CFLAGS) tests/tools/mock_sched_client.c $(COMMON_OBJ) \
		-o tests/bin/mock_sched_client $(LDFLAGS) $(LDLIBS)

clean:
	rm -rf $(BUILD) tests/bin
