#include "common.h"
#include <windows.h>
#include <time.h>

#define MAX_FILES 100
#define MAX_CHUNKS_PER_FILE 100
#define REPLICATION_FACTOR 2

typedef struct {
    int id;
    char ip[INET_ADDRSTRLEN];
    int port;
    time_t last_heartbeat;
    bool active;
} DataNode;

typedef struct {
    int chunk_id;
    int datanode_ids[REPLICATION_FACTOR];
} ChunkMapping;

typedef struct {
    char filename[MAX_FILENAME];
    int size;
    int num_chunks;
    ChunkMapping chunks[MAX_CHUNKS_PER_FILE];
} FileMeta;

DataNode datanodes[MAX_NODES];
int datanode_count = 0;
CRITICAL_SECTION dn_mutex;

FileMeta files[MAX_FILES];
int file_count = 0;
CRITICAL_SECTION file_mutex;

DWORD WINAPI monitor_datanodes(LPVOID arg) {
    (void)arg;
    while (1) {
        Sleep(5000);
        time_t now = time(NULL);
        EnterCriticalSection(&dn_mutex);
        for (int i = 0; i < datanode_count; i++) {
            if (datanodes[i].active && (now - datanodes[i].last_heartbeat > NODE_TIMEOUT)) {
                printf("[Coordinator] DataNode %d (%s:%d) timed out!\n", datanodes[i].id, datanodes[i].ip, datanodes[i].port);
                datanodes[i].active = false;
            }
        }
        LeaveCriticalSection(&dn_mutex);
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

    if (header.type == MSG_HEARTBEAT) {
        int port;
        recv_all(client_sock, &port, sizeof(int));
        
        struct sockaddr_in addr;
        socklen_t len = sizeof(addr);
        getpeername(client_sock, (struct sockaddr*)&addr, &len);
        char ip[INET_ADDRSTRLEN];
        strcpy(ip, inet_ntoa(addr.sin_addr));
        if (strcmp(ip, "127.0.0.1") == 0) strcpy(ip, "127.0.0.1");

        EnterCriticalSection(&dn_mutex);
        bool found = false;
        for (int i = 0; i < datanode_count; i++) {
            if (strcmp(datanodes[i].ip, ip) == 0 && datanodes[i].port == port) {
                datanodes[i].last_heartbeat = time(NULL);
                if (!datanodes[i].active) {
                    printf("[Coordinator] DataNode %d re-joined.\n", datanodes[i].id);
                    datanodes[i].active = true;
                }
                found = true;
                break;
            }
        }
        if (!found && datanode_count < MAX_NODES) {
            datanodes[datanode_count].id = datanode_count;
            strcpy(datanodes[datanode_count].ip, ip);
            datanodes[datanode_count].port = port;
            datanodes[datanode_count].last_heartbeat = time(NULL);
            datanodes[datanode_count].active = true;
            printf("[Coordinator] New DataNode registered: %s:%d (ID: %d)\n", ip, port, datanode_count);
            datanode_count++;
        }
        LeaveCriticalSection(&dn_mutex);
    } else if (header.type == MSG_UPLOAD_REQ) {
        char filename[MAX_FILENAME];
        int filesize;
        recv_all(client_sock, filename, MAX_FILENAME);
        recv_all(client_sock, &filesize, sizeof(int));

        printf("[Coordinator] Upload request for %s (%d bytes)\n", filename, filesize);

        EnterCriticalSection(&dn_mutex);
        int active_nodes = 0;
        int active_ids[MAX_NODES];
        for(int i = 0; i < datanode_count; i++) {
            if(datanodes[i].active) {
                active_ids[active_nodes++] = datanodes[i].id;
            }
        }

        if (active_nodes == 0) {
            printf("[Coordinator] No active DataNodes!\n");
            MsgHeader res_header = {MSG_CHUNK_ERROR, 0};
            send_all(client_sock, &res_header, sizeof(res_header));
            LeaveCriticalSection(&dn_mutex);
        } else {
            EnterCriticalSection(&file_mutex);
            int file_idx = file_count++;
            strcpy(files[file_idx].filename, filename);
            files[file_idx].size = filesize;
            files[file_idx].num_chunks = (filesize + CHUNK_SIZE - 1) / CHUNK_SIZE;

            int dn_index = 0;
            for (int i = 0; i < files[file_idx].num_chunks; i++) {
                files[file_idx].chunks[i].chunk_id = file_idx * MAX_CHUNKS_PER_FILE + i;
                for (int j = 0; j < REPLICATION_FACTOR; j++) {
                    int assigned_node = active_ids[(dn_index + j) % active_nodes];
                    files[file_idx].chunks[i].datanode_ids[j] = assigned_node;
                }
                dn_index = (dn_index + 1) % active_nodes;
            }
            
            MsgHeader res_header = {MSG_UPLOAD_RES, 0};
            send_all(client_sock, &res_header, sizeof(res_header));
            
            int num_chunks = files[file_idx].num_chunks;
            send_all(client_sock, &num_chunks, sizeof(int));
            
            for (int i = 0; i < num_chunks; i++) {
                send_all(client_sock, &files[file_idx].chunks[i].chunk_id, sizeof(int));
                int reps = active_nodes < REPLICATION_FACTOR ? active_nodes : REPLICATION_FACTOR;
                send_all(client_sock, &reps, sizeof(int));
                for(int j=0; j<reps; j++) {
                    int dn_id = files[file_idx].chunks[i].datanode_ids[j];
                    char ip[INET_ADDRSTRLEN];
                    int port;
                    for(int k=0; k<datanode_count; k++) {
                        if(datanodes[k].id == dn_id) {
                            strcpy(ip, datanodes[k].ip);
                            port = datanodes[k].port;
                            break;
                        }
                    }
                    send_all(client_sock, ip, INET_ADDRSTRLEN);
                    send_all(client_sock, &port, sizeof(int));
                }
            }
            LeaveCriticalSection(&file_mutex);
            LeaveCriticalSection(&dn_mutex);
        }
    } else if (header.type == MSG_DOWNLOAD_REQ) {
        char filename[MAX_FILENAME];
        recv_all(client_sock, filename, MAX_FILENAME);
        printf("[Coordinator] Download request for %s\n", filename);
        
        EnterCriticalSection(&file_mutex);
        EnterCriticalSection(&dn_mutex);
        int file_idx = -1;
        for (int i=0; i<file_count; i++) {
            if (strcmp(files[i].filename, filename) == 0) {
                file_idx = i; break;
            }
        }
        
        if (file_idx == -1) {
            MsgHeader res_header = {MSG_CHUNK_ERROR, 0};
            send_all(client_sock, &res_header, sizeof(res_header));
        } else {
            MsgHeader res_header = {MSG_DOWNLOAD_RES, 0};
            send_all(client_sock, &res_header, sizeof(res_header));
            send_all(client_sock, &files[file_idx].size, sizeof(int));
            int num_chunks = files[file_idx].num_chunks;
            send_all(client_sock, &num_chunks, sizeof(int));
            
            for (int i=0; i<num_chunks; i++) {
                send_all(client_sock, &files[file_idx].chunks[i].chunk_id, sizeof(int));
                bool found = false;
                for (int j=0; j<REPLICATION_FACTOR; j++) {
                    int dn_id = files[file_idx].chunks[i].datanode_ids[j];
                    for (int k=0; k<datanode_count; k++) {
                        if (datanodes[k].id == dn_id && datanodes[k].active) {
                            send_all(client_sock, datanodes[k].ip, INET_ADDRSTRLEN);
                            send_all(client_sock, &datanodes[k].port, sizeof(int));
                            found = true;
                            break;
                        }
                    }
                    if (found) break;
                }
                if (!found) {
                    char empty_ip[INET_ADDRSTRLEN] = "";
                    int empty_port = 0;
                    send_all(client_sock, empty_ip, INET_ADDRSTRLEN);
                    send_all(client_sock, &empty_port, sizeof(int));
                }
            }
        }
        LeaveCriticalSection(&dn_mutex);
        LeaveCriticalSection(&file_mutex);
    } else if (header.type == MSG_LIST_REQ) {
        EnterCriticalSection(&file_mutex);
        MsgHeader res_header = {MSG_LIST_RES, 0};
        send_all(client_sock, &res_header, sizeof(res_header));
        send_all(client_sock, &file_count, sizeof(int));
        for (int i=0; i<file_count; i++) {
            send_all(client_sock, files[i].filename, MAX_FILENAME);
            send_all(client_sock, &files[i].size, sizeof(int));
        }
        LeaveCriticalSection(&file_mutex);
    }

    closesocket(client_sock);
    return 0;
}

int main() {
    init_network();
    InitializeCriticalSection(&dn_mutex);
    InitializeCriticalSection(&file_mutex);
    
    int server_sock = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in server_addr;
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(8080);

    bind(server_sock, (struct sockaddr*)&server_addr, sizeof(server_addr));
    listen(server_sock, 10);
    printf("[Coordinator] Listening on port 8080...\n");

    CreateThread(NULL, 0, monitor_datanodes, NULL, 0, NULL);

    while (1) {
        struct sockaddr_in client_addr;
        socklen_t len = sizeof(client_addr);
        int client_sock = accept(server_sock, (struct sockaddr*)&client_addr, &len);
        
        CreateThread(NULL, 0, handle_client_thread, (LPVOID)(intptr_t)client_sock, 0, NULL);
    }
    
    DeleteCriticalSection(&dn_mutex);
    DeleteCriticalSection(&file_mutex);
    cleanup_network();
    return 0;
}
