#include "common.h"

void init_network() {
#ifdef _WIN32
    WSADATA wsaData;
    WSAStartup(MAKEWORD(2, 2), &wsaData);
#endif
}

void cleanup_network() {
#ifdef _WIN32
    WSACleanup();
#endif
}

int send_all(int socket, const void *buffer, size_t length) {
    size_t total_sent = 0;
    const char *ptr = (const char *)buffer;
    while (total_sent < length) {
        int sent = send(socket, ptr + total_sent, length - total_sent, 0);
        if (sent <= 0) return -1;
        total_sent += sent;
    }
    return 0;
}

int recv_all(int socket, void *buffer, size_t length) {
    size_t total_recv = 0;
    char *ptr = (char *)buffer;
    while (total_recv < length) {
        int r = recv(socket, ptr + total_recv, length - total_recv, 0);
        if (r <= 0) return -1;
        total_recv += r;
    }
    return 0;
}

// Simple XOR checksum for demonstration
uint32_t calculate_checksum(const uint8_t *data, size_t length) {
    uint32_t checksum = 0;
    for (size_t i = 0; i < length; i++) {
        checksum = (checksum << 1) ^ data[i];
    }
    return checksum;
}
