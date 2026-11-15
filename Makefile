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

.PHONY: all clean tests dirs
all: dirs $(BINS)

dirs:
	@mkdir -p $(BUILD)/common

# Shared objects
$(BUILD)/common/%.o: src/common/%.c | dirs
	$(CC) $(CFLAGS) -c $< -o $@

# Each program = its own .c + the shared objects
$(BUILD)/scheduler: src/scheduler/scheduler.c $(COMMON_OBJ) | dirs
	$(CC) $(CFLAGS) $< $(COMMON_OBJ) -o $@ $(LDFLAGS) $(LDLIBS)

$(BUILD)/worker: src/worker/worker.c $(COMMON_OBJ) | dirs
	$(CC) $(CFLAGS) $< $(COMMON_OBJ) -o $@ $(LDFLAGS) $(LDLIBS)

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

clean:
	rm -rf $(BUILD) tests/bin
