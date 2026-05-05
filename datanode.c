#include "common.h"
#include <windows.h>
#include <direct.h>

#define MKDIR(path) _mkdir(path)

int datanode_port;
char data_dir[256];

DWORD WINAPI heartbeat_thread(LPVOID arg) {
    (void)arg;
    while(1) {
        int sock = socket(AF_INET, SOCK_STREAM, 0);
        struct sockaddr_in coord_addr;
        coord_addr.sin_family = AF_INET;
        coord_addr.sin_addr.s_addr = inet_addr("127.0.0.1");
        coord_addr.sin_port = htons(8080);
        
        if (connect(sock, (struct sockaddr*)&coord_addr, sizeof(coord_addr)) == 0) {
            MsgHeader header = {MSG_HEARTBEAT, sizeof(int)};
            send_all(sock, &header, sizeof(header));
            send_all(sock, &datanode_port, sizeof(int));
            closesocket(sock);
        } else {
            printf("[DataNode %d] Failed to connect to coordinator for heartbeat.\n", datanode_port);
        }
        Sleep(HEARTBEAT_INTERVAL * 1000);
    }
    return 0;
}

DWORD WINAPI handle_client_thread(LPVOID arg) {
    int client_sock = (int)(intptr_t)arg;
    MsgHeader header;
    if (recv_all(client_sock, &header, sizeof(MsgHeader)) < 0) {
        closesocket(client_sock);
        return 0;
    }

    if (header.type == MSG_CHUNK_WRITE) {
        int chunk_id;
        int chunk_size;
        recv_all(client_sock, &chunk_id, sizeof(int));
        recv_all(client_sock, &chunk_size, sizeof(int));
        
        uint8_t* buffer = malloc(chunk_size);
        recv_all(client_sock, buffer, chunk_size);
        
        uint32_t checksum = calculate_checksum(buffer, chunk_size);
        
        char filepath[512];
        sprintf(filepath, "%s/chunk_%d", data_dir, chunk_id);
        FILE* f = fopen(filepath, "wb");
        if (f) {
            fwrite(&chunk_size, sizeof(int), 1, f);
            fwrite(&checksum, sizeof(uint32_t), 1, f);
            fwrite(buffer, 1, chunk_size, f);
            fclose(f);
            
            MsgHeader res = {MSG_CHUNK_OK, 0};
            send_all(client_sock, &res, sizeof(res));
            printf("[DataNode %d] Saved chunk %d (size: %d, checksum: %u)\n", datanode_port, chunk_id, chunk_size, checksum);
        } else {
            MsgHeader res = {MSG_CHUNK_ERROR, 0};
            send_all(client_sock, &res, sizeof(res));
        }
        free(buffer);
    } else if (header.type == MSG_CHUNK_READ) {
        int chunk_id;
        recv_all(client_sock, &chunk_id, sizeof(int));
        
        char filepath[512];
        sprintf(filepath, "%s/chunk_%d", data_dir, chunk_id);
        FILE* f = fopen(filepath, "rb");
        if (f) {
            int chunk_size;
            uint32_t stored_checksum;
            fread(&chunk_size, sizeof(int), 1, f);
            fread(&stored_checksum, sizeof(uint32_t), 1, f);
            
            uint8_t* buffer = malloc(chunk_size);
            fread(buffer, 1, chunk_size, f);
            fclose(f);
            
            uint32_t calculated_checksum = calculate_checksum(buffer, chunk_size);
            if (calculated_checksum == stored_checksum) {
                MsgHeader res = {MSG_CHUNK_OK, 0};
                send_all(client_sock, &res, sizeof(res));
                send_all(client_sock, &chunk_size, sizeof(int));
                send_all(client_sock, buffer, chunk_size);
                printf("[DataNode %d] Sent chunk %d (size: %d, checksum valid)\n", datanode_port, chunk_id, chunk_size);
            } else {
                printf("[DataNode %d] Checksum mismatch for chunk %d! Data corrupted.\n", datanode_port, chunk_id);
                MsgHeader res = {MSG_CHUNK_ERROR, 0};
                send_all(client_sock, &res, sizeof(res));
            }
            free(buffer);
        } else {
            MsgHeader res = {MSG_CHUNK_ERROR, 0};
            send_all(client_sock, &res, sizeof(res));
        }
    }

    closesocket(client_sock);
    return 0;
}

int main(int argc, char* argv[]) {
    if (argc < 2) {
        printf("Usage: %s <port>\n", argv[0]);
        return 1;
    }
    
    datanode_port = atoi(argv[1]);
    sprintf(data_dir, "data_%d", datanode_port);
    
    MKDIR(data_dir);

    init_network();
    
    CreateThread(NULL, 0, heartbeat_thread, NULL, 0, NULL);
    
    int server_sock = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in server_addr;
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(datanode_port);

    bind(server_sock, (struct sockaddr*)&server_addr, sizeof(server_addr));
    listen(server_sock, 10);
    printf("[DataNode %d] Listening...\n", datanode_port);

    while (1) {
        struct sockaddr_in client_addr;
        socklen_t len = sizeof(client_addr);
        int client_sock = accept(server_sock, (struct sockaddr*)&client_addr, &len);
        
        CreateThread(NULL, 0, handle_client_thread, (LPVOID)(intptr_t)client_sock, 0, NULL);
    }
    
    cleanup_network();
    return 0;
}
