#include "common.h"
#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

static pthread_mutex_t log_mu = PTHREAD_MUTEX_INITIALIZER;
static FILE *log_fp = NULL;

int log_init(const char *path) {
    if (!path || path[0] == '\0') return 0;
    pthread_mutex_lock(&log_mu);
    if (log_fp) {
        fclose(log_fp);
        log_fp = NULL;
    }
    log_fp = fopen(path, "a");
    int rc = (log_fp != NULL) ? 0 : -1;
    pthread_mutex_unlock(&log_mu);
    return rc;
}

void log_close(void) {
    pthread_mutex_lock(&log_mu);
    if (log_fp) {
        fclose(log_fp);
        log_fp = NULL;
    }
    pthread_mutex_unlock(&log_mu);
}

void log_msg(const char *level, const char *fmt, ...) {
    time_t now = time(NULL);
    struct tm tm_buf;
    localtime_r(&now, &tm_buf);

    char ts[32];
    strftime(ts, sizeof(ts), "%Y-%m-%d %H:%M:%S", &tm_buf);

    char text[1024];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(text, sizeof(text), fmt, ap);
    va_end(ap);

    pthread_mutex_lock(&log_mu);
    fprintf(stderr, "[%s] [%s] %s\n", ts, level, text);
    fflush(stderr);
    if (log_fp) {
        fprintf(log_fp, "[%s] [%s] %s\n", ts, level, text);
        fflush(log_fp);
    }
    pthread_mutex_unlock(&log_mu);
}

int64_t monotonic_ms(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) < 0) return 0;
    return (int64_t)ts.tv_sec * 1000LL + (int64_t)(ts.tv_nsec / 1000000L);
}

int write_all(int fd, const void *buf, size_t len) {
    const unsigned char *p = (const unsigned char *)buf;
    while (len > 0) {
        ssize_t n = write(fd, p, len);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0) {
            errno = EPIPE;
            return -1;
        }
        p += n;
        len -= (size_t)n;
    }
    return 0;
}

int read_all(int fd, void *buf, size_t len) {
    unsigned char *p = (unsigned char *)buf;
    while (len > 0) {
        ssize_t n = read(fd, p, len);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0) return -1;
        p += n;
        len -= (size_t)n;
    }
    return 0;
}

int read_line(int fd, char *buf, size_t max_len) {
    if (!buf || max_len < 2) return -1;
    size_t pos = 0;

    for (;;) {
        char c = 0;
        ssize_t n = read(fd, &c, 1);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0) {
            if (pos == 0) return 0;
            buf[pos] = '\0';
            return 1;
        }
        if (c == '\0') {
            errno = EPROTO;
            return -1;
        }
        if (c == '\n') {
            if (pos > 0 && buf[pos - 1] == '\r') pos--;
            buf[pos] = '\0';
            return 1;
        }
        if (pos + 1 >= max_len) {
            errno = EMSGSIZE;
            return -1;
        }
        buf[pos++] = c;
    }
}

int set_sock_timeouts(int fd, int timeout_sec) {
    struct timeval tv;
    tv.tv_sec = timeout_sec;
    tv.tv_usec = 0;
    if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv)) < 0) return -1;
    if (setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv)) < 0) return -1;
    return 0;
}

int create_listen_socket(uint16_t port, uint16_t *out_port) {
    int srv = socket(AF_INET, SOCK_STREAM, 0);
    if (srv < 0) return -1;

    int opt = 1;
    if (setsockopt(srv, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        close(srv);
        return -1;
    }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = htonl(INADDR_ANY);

    if (bind(srv, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(srv);
        return -1;
    }
    if (listen(srv, 64) < 0) {
        close(srv);
        return -1;
    }

    if (out_port) {
        struct sockaddr_in bound;
        socklen_t blen = sizeof(bound);
        if (getsockname(srv, (struct sockaddr *)&bound, &blen) < 0) {
            close(srv);
            return -1;
        }
        *out_port = ntohs(bound.sin_port);
    }
    return srv;
}

int connect_to_host(const char *ip, uint16_t port, int timeout_sec) {
    if (!ip || port == 0) {
        errno = EINVAL;
        return -1;
    }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1) {
        errno = EINVAL;
        return -1;
    }

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
        close(fd);
        return -1;
    }

    int rc = connect(fd, (struct sockaddr *)&addr, sizeof(addr));
    if (rc < 0 && errno != EINPROGRESS) {
        close(fd);
        return -1;
    }

    if (rc < 0) {
        int64_t deadline = monotonic_ms() + (int64_t)timeout_sec * 1000LL;
        for (;;) {
            int64_t rem = deadline - monotonic_ms();
            if (rem <= 0) {
                close(fd);
                errno = ETIMEDOUT;
                return -1;
            }
            struct pollfd pfd;
            pfd.fd = fd;
            pfd.events = POLLOUT;
            pfd.revents = 0;

            int pr = poll(&pfd, 1, (int)rem);
            if (pr < 0) {
                if (errno == EINTR) continue;
                close(fd);
                return -1;
            }
            if (pr == 0) {
                close(fd);
                errno = ETIMEDOUT;
                return -1;
            }
            int so_err = 0;
            socklen_t elen = sizeof(so_err);
            if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_err, &elen) < 0 || so_err != 0) {
                close(fd);
                errno = (so_err != 0) ? so_err : EIO;
                return -1;
            }
            break;
        }
    }

    if (fcntl(fd, F_SETFL, flags) < 0) {
        close(fd);
        return -1;
    }
    if (set_sock_timeouts(fd, timeout_sec) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

int is_valid_filename(const char *name) {
    if (!name || name[0] == '\0' || name[0] == '.') return 0;
    size_t len = strlen(name);
    if (len > MAX_NAME_LEN) return 0;

    for (size_t i = 0; i < len; i++) {
        unsigned char c = (unsigned char)name[i];
        int ok = isalnum(c) || c == '.' || c == '_' || c == '-';
        if (!ok) return 0;
    }
    if (strstr(name, "..") != NULL) return 0;
    return 1;
}

int is_temp_artifact(const char *name) {
    if (!name) return 1;
    size_t len = strlen(name);
    if (len >= 5 && strcmp(name + len - 5, ".part") == 0) return 1;
    if (len >= 9 && strcmp(name + len - 9, ".part.map") == 0) return 1;
    return 0;
}

int is_valid_hash(const char *hash) {
    if (!hash || strlen(hash) != HASH_HEX_LEN) return 0;
    for (size_t i = 0; i < HASH_HEX_LEN; i++) {
        unsigned char c = (unsigned char)hash[i];
        if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) return 0;
    }
    return 1;
}

int parse_u64(const char *s, uint64_t *out) {
    if (!s || !isdigit((unsigned char)s[0])) return -1;
    char *end = NULL;
    errno = 0;
    unsigned long long val = strtoull(s, &end, 10);
    if (errno == ERANGE || !end || *end != '\0') return -1;
    *out = (uint64_t)val;
    return 0;
}

int parse_u32(const char *s, uint32_t *out) {
    uint64_t v = 0;
    if (parse_u64(s, &v) < 0 || v > UINT32_MAX) return -1;
    *out = (uint32_t)v;
    return 0;
}

int parse_port(const char *s, uint16_t *out) {
    uint64_t v = 0;
    if (parse_u64(s, &v) < 0 || v == 0 || v > 65535ULL) return -1;
    *out = (uint16_t)v;
    return 0;
}

static uint64_t rotl64(uint64_t x, unsigned int r) {
    return (x << r) | (x >> (64U - r));
}

static uint64_t mix64(uint64_t x) {
    x ^= x >> 30;
    x *= 0xbf58476d1ce4e5b9ULL;
    x ^= x >> 27;
    x *= 0x94d049bb133111ebULL;
    x ^= x >> 31;
    return x;
}

int compute_file_hash(const char *path, char out_hex[HASH_HEX_LEN + 1], uint64_t *out_size) {
    int fd;
    while ((fd = open(path, O_RDONLY | O_NOFOLLOW)) < 0 && errno == EINTR) {
    }
    if (fd < 0) return -1;

    struct stat st;
    if (fstat(fd, &st) < 0 || !S_ISREG(st.st_mode)) {
        close(fd);
        errno = EINVAL;
        return -1;
    }

    uint64_t h1 = 0xcbf29ce484222325ULL;
    uint64_t h2 = 0x84222325cbf29ce4ULL;
    uint64_t total = 0;
    unsigned char buf[16384];

    for (;;) {
        ssize_t n = read(fd, buf, sizeof(buf));
        if (n < 0) {
            if (errno == EINTR) continue;
            close(fd);
            return -1;
        }
        if (n == 0) break;
        for (ssize_t i = 0; i < n; i++) {
            uint64_t b = (uint64_t)buf[i];
            h1 ^= b;
            h1 *= 0x100000001b3ULL;
            h2 = rotl64(h2 ^ (b + 0x9e3779b97f4a7c15ULL), 13) * 0x100000001b3ULL;
        }
        total += (uint64_t)n;
    }

    close(fd);

    h1 = mix64(h1 ^ total);
    h2 = mix64(h2 ^ rotl64(total, 17) ^ h1);
    snprintf(out_hex, HASH_HEX_LEN + 1, "%016llx%016llx",
             (unsigned long long)h1, (unsigned long long)h2);
    if (out_size) *out_size = total;
    return 0;
}