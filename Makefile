CC ?= gcc
CFLAGS = -std=c11 -Wall -Wextra -pthread -D_POSIX_C_SOURCE=200809L
COMMON = src/common.c src/common.h

all: tracker peer

tracker: src/tracker.c $(COMMON)
	$(CC) $(CFLAGS) src/tracker.c src/common.c -o tracker

peer: src/peer.c $(COMMON)
	$(CC) $(CFLAGS) src/peer.c src/common.c -o peer

debug: src/tracker.c src/peer.c $(COMMON)
	$(CC) $(CFLAGS) -g -fsanitize=address,undefined src/tracker.c src/common.c -o tracker
	$(CC) $(CFLAGS) -g -fsanitize=address,undefined src/peer.c src/common.c -o peer

clean:
	rm -f tracker peer *.o

.PHONY: all debug clean