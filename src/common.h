#ifndef COMMON_H
#define COMMON_H

#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

#define DEFAULT_TRACKER_PORT 9000
#define DEFAULT_CHUNK_SIZE   16384U
#define MIN_CHUNK_SIZE       256U
#define MAX_CHUNK_SIZE       (4U * 1024U * 1024U)

#define MAX_LINE_LEN         512
#define MAX_NAME_LEN         255
#define HASH_HEX_LEN         32
#define MAX_DOWNLOAD_ROUNDS  3

#define NET_TIMEOUT_SEC      5
#define DEFAULT_HEARTBEAT_S  10

int  log_init(const char *path);
void log_close(void);
void log_msg(const char *level, const char *fmt, ...);

int write_all(int fd, const void *buf, size_t len);
int read_all(int fd, void *buf, size_t len);
int read_line(int fd, char *buf, size_t max_len);

int set_sock_timeouts(int fd, int timeout_sec);
int create_listen_socket(uint16_t port, uint16_t *out_port);
int connect_to_host(const char *ip, uint16_t port, int timeout_sec);

int is_valid_filename(const char *name);
int is_temp_artifact(const char *name);
int is_valid_hash(const char *hash);
int parse_u64(const char *s, uint64_t *out);
int parse_u32(const char *s, uint32_t *out);
int parse_port(const char *s, uint16_t *out);

int compute_file_hash(const char *path, char out_hex[HASH_HEX_LEN + 1], uint64_t *out_size);

int64_t monotonic_ms(void);

#endif