#include "common.h"

void list_files() {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in coord_addr;
    coord_addr.sin_family = AF_INET;
    coord_addr.sin_addr.s_addr = inet_addr("127.0.0.1");
    coord_addr.sin_port = htons(8080);
    
    if (connect(sock, (struct sockaddr*)&coord_addr, sizeof(coord_addr)) < 0) {
        printf("Failed to connect to coordinator.\n");
        return;
    }
    
    MsgHeader req = {MSG_LIST_REQ, 0};
    send_all(sock, &req, sizeof(req));
    
    MsgHeader res;
    recv_all(sock, &res, sizeof(res));
    if (res.type == MSG_LIST_RES) {
        int count;
        recv_all(sock, &count, sizeof(int));
        printf("Files in DFS (%d):\n", count);
        for(int i=0; i<count; i++) {
            char name[MAX_FILENAME];
            int size;
            recv_all(sock, name, MAX_FILENAME);
            recv_all(sock, &size, sizeof(int));
            printf(" - %s (%d bytes)\n", name, size);
        }
    }
#ifdef _WIN32
    closesocket(sock);
#else
    close(sock);
#endif
}

void upload_file(const char* local_path, const char* dfs_name) {
    FILE* f = fopen(local_path, "rb");
    if (!f) {
        printf("Failed to open local file.\n");
        return;
    }
    
    fseek(f, 0, SEEK_END);
    int filesize = ftell(f);
    fseek(f, 0, SEEK_SET);
    
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in coord_addr;
    coord_addr.sin_family = AF_INET;
    coord_addr.sin_addr.s_addr = inet_addr("127.0.0.1");
    coord_addr.sin_port = htons(8080);
    
    if (connect(sock, (struct sockaddr*)&coord_addr, sizeof(coord_addr)) < 0) {
        printf("Failed to connect to coordinator.\n");
        fclose(f);
        return;
    }
    
    MsgHeader req = {MSG_UPLOAD_REQ, 0};
    send_all(sock, &req, sizeof(req));
    char name_buf[MAX_FILENAME] = {0};
    strncpy(name_buf, dfs_name, MAX_FILENAME - 1);
    send_all(sock, name_buf, MAX_FILENAME);
    send_all(sock, &filesize, sizeof(int));
    
    MsgHeader res;
    recv_all(sock, &res, sizeof(res));
    if (res.type == MSG_CHUNK_ERROR) {
        printf("Upload failed: No active DataNodes available.\n");
    } else if (res.type == MSG_UPLOAD_RES) {
        int num_chunks;
        recv_all(sock, &num_chunks, sizeof(int));
        printf("Uploading %d chunks...\n", num_chunks);
        
        for (int i=0; i<num_chunks; i++) {
            int chunk_id, reps;
            recv_all(sock, &chunk_id, sizeof(int));
            recv_all(sock, &reps, sizeof(int));
            
            int chunk_size = (i == num_chunks - 1) ? (filesize % CHUNK_SIZE) : CHUNK_SIZE;
            if (chunk_size == 0 && filesize > 0) chunk_size = CHUNK_SIZE;
            if (filesize == 0) chunk_size = 0;
            
            uint8_t* buffer = malloc(chunk_size);
            if (chunk_size > 0) fread(buffer, 1, chunk_size, f);
            
            for(int j=0; j<reps; j++) {
                char ip[INET_ADDRSTRLEN];
                int port;
                recv_all(sock, ip, INET_ADDRSTRLEN);
                recv_all(sock, &port, sizeof(int));
                
                // Connect to datanode and write
                int dn_sock = socket(AF_INET, SOCK_STREAM, 0);
                struct sockaddr_in dn_addr;
                dn_addr.sin_family = AF_INET;
                dn_addr.sin_addr.s_addr = inet_addr(ip);
                dn_addr.sin_port = htons(port);
                
                if (connect(dn_sock, (struct sockaddr*)&dn_addr, sizeof(dn_addr)) == 0) {
                    MsgHeader write_req = {MSG_CHUNK_WRITE, 0};
                    send_all(dn_sock, &write_req, sizeof(write_req));
                    send_all(dn_sock, &chunk_id, sizeof(int));
                    send_all(dn_sock, &chunk_size, sizeof(int));
                    if (chunk_size > 0) send_all(dn_sock, buffer, chunk_size);
                    
                    MsgHeader write_res;
                    recv_all(dn_sock, &write_res, sizeof(write_res));
                    if (write_res.type == MSG_CHUNK_OK) {
                        printf("Chunk %d uploaded to %s:%d\n", chunk_id, ip, port);
                    } else {
                        printf("Failed to upload chunk %d to %s:%d\n", chunk_id, ip, port);
                    }
#ifdef _WIN32
                    closesocket(dn_sock);
#else
                    close(dn_sock);
#endif
                } else {
                    printf("Could not connect to DataNode %s:%d\n", ip, port);
                }
            }
            free(buffer);
        }
        printf("Upload complete.\n");
    }
#ifdef _WIN32
    closesocket(sock);
#else
    close(sock);
#endif
    fclose(f);
}

void download_file(const char* dfs_name, const char* local_path) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in coord_addr;
    coord_addr.sin_family = AF_INET;
    coord_addr.sin_addr.s_addr = inet_addr("127.0.0.1");
    coord_addr.sin_port = htons(8080);
    
    if (connect(sock, (struct sockaddr*)&coord_addr, sizeof(coord_addr)) < 0) {
        printf("Failed to connect to coordinator.\n");
        return;
    }
    
    MsgHeader req = {MSG_DOWNLOAD_REQ, 0};
    send_all(sock, &req, sizeof(req));
    char name_buf[MAX_FILENAME] = {0};
    strncpy(name_buf, dfs_name, MAX_FILENAME - 1);
    send_all(sock, name_buf, MAX_FILENAME);
    
    MsgHeader res;
    recv_all(sock, &res, sizeof(res));
    if (res.type == MSG_CHUNK_ERROR) {
        printf("Download failed: File not found.\n");
    } else if (res.type == MSG_DOWNLOAD_RES) {
        int filesize, num_chunks;
        recv_all(sock, &filesize, sizeof(int));
        recv_all(sock, &num_chunks, sizeof(int));
        
        FILE* f = fopen(local_path, "wb");
        if (!f) {
            printf("Failed to create local file.\n");
#ifdef _WIN32
            closesocket(sock);
#else
            close(sock);
#endif
            return;
        }
        
        for (int i=0; i<num_chunks; i++) {
            int chunk_id;
            char ip[INET_ADDRSTRLEN];
            int port;
            recv_all(sock, &chunk_id, sizeof(int));
            recv_all(sock, ip, INET_ADDRSTRLEN);
            recv_all(sock, &port, sizeof(int));
            
            if (port == 0) {
                printf("Error: No active DataNode for chunk %d\n", chunk_id);
                continue;
            }
            
            int dn_sock = socket(AF_INET, SOCK_STREAM, 0);
            struct sockaddr_in dn_addr;
            dn_addr.sin_family = AF_INET;
            dn_addr.sin_addr.s_addr = inet_addr(ip);
            dn_addr.sin_port = htons(port);
            
            if (connect(dn_sock, (struct sockaddr*)&dn_addr, sizeof(dn_addr)) == 0) {
                MsgHeader read_req = {MSG_CHUNK_READ, 0};
                send_all(dn_sock, &read_req, sizeof(read_req));
                send_all(dn_sock, &chunk_id, sizeof(int));
                
                MsgHeader read_res;
                recv_all(dn_sock, &read_res, sizeof(read_res));
                if (read_res.type == MSG_CHUNK_OK) {
                    int chunk_size;
                    recv_all(dn_sock, &chunk_size, sizeof(int));
                    uint8_t* buffer = malloc(chunk_size);
                    if (chunk_size > 0) {
                        recv_all(dn_sock, buffer, chunk_size);
                        fwrite(buffer, 1, chunk_size, f);
                    }
                    free(buffer);
                    printf("Chunk %d downloaded from %s:%d\n", chunk_id, ip, port);
                } else {
                    printf("Failed to read chunk %d from %s:%d (Corrupt or missing)\n", chunk_id, ip, port);
                }
#ifdef _WIN32
                closesocket(dn_sock);
#else
                close(dn_sock);
#endif
            } else {
                printf("Could not connect to DataNode %s:%d\n", ip, port);
            }
        }
        fclose(f);
        printf("Download complete.\n");
    }
#ifdef _WIN32
    closesocket(sock);
#else
    close(sock);
#endif
}

int main(int argc, char* argv[]) {
    if (argc < 2) {
        printf("Commands: \n");
        printf("  %s upload <local_file> <dfs_name>\n", argv[0]);
        printf("  %s download <dfs_name> <local_file>\n", argv[0]);
        printf("  %s list\n", argv[0]);
        return 1;
    }
    
    init_network();
    
    if (strcmp(argv[1], "upload") == 0 && argc == 4) {
        upload_file(argv[2], argv[3]);
    } else if (strcmp(argv[1], "download") == 0 && argc == 4) {
        download_file(argv[2], argv[3]);
    } else if (strcmp(argv[1], "list") == 0) {
        list_files();
    } else {
        printf("Invalid arguments.\n");
    }
    
    cleanup_network();
    return 0;
}
