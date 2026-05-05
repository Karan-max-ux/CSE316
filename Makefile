CC = gcc
CFLAGS = -Wall -Wextra -O2 -I.
LDFLAGS = -lws2_32

all: coordinator datanode client

common.o: common.c common.h
	$(CC) $(CFLAGS) -c common.c

coordinator: coordinator.c common.o
	$(CC) $(CFLAGS) -o coordinator coordinator.c common.o $(LDFLAGS)

datanode: datanode.c common.o
	$(CC) $(CFLAGS) -o datanode datanode.c common.o $(LDFLAGS)

client: client.c common.o
	$(CC) $(CFLAGS) -o client client.c common.o $(LDFLAGS)

clean:
	del /Q *.o coordinator.exe datanode.exe client.exe
