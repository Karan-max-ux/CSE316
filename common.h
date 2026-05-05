#ifndef COMMON_H
#define COMMON_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <stdbool.h>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#endif

#define CHUNK_SIZE (1024 * 64) // 64 KB chunks
#define MAX_FILENAME 256
#define MAX_NODES 10
#define HEARTBEAT_INTERVAL 5
#define NODE_TIMEOUT 15

typedef enum {
    MSG_HEARTBEAT = 1,
    MSG_UPLOAD_REQ,
    MSG_UPLOAD_RES,
    MSG_DOWNLOAD_REQ,
    MSG_DOWNLOAD_RES,
    MSG_LIST_REQ,
    MSG_LIST_RES,
    MSG_CHUNK_WRITE,
    MSG_CHUNK_READ,
    MSG_CHUNK_OK,
    MSG_CHUNK_ERROR
} MsgType;

typedef struct {
    MsgType type;
    uint32_t length;
} MsgHeader;

// Utility functions
void init_network();
void cleanup_network();
int send_all(int socket, const void *buffer, size_t length);
int recv_all(int socket, void *buffer, size_t length);
uint32_t calculate_checksum(const uint8_t *data, size_t length);

#endif // COMMON_H
