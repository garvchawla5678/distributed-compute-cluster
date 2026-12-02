PROGRAMS = hello quick medium long hold nap spin leak segv exit3 counter forkbomb

all: $(PROGRAMS)

%: src/%.c
	cc -o $@ $<

clean:
	rm -f $(PROGRAMS)
