#include "common.h"
#include <arpa/inet.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#ifndef PATH_MAX
#define PATH_MAX 4096
#endif

#define MAX_SHARED_FILES     256
#define MAX_PEERS            64
#define DEFAULT_MAX_UPLOADS  32
#define POLL_SLICE_MS        200
#define MAP_MAGIC            0x5032504DU
#define MAX_CHUNKS           4194304ULL

#define CHUNK_TODO           0
#define CHUNK_INFLIGHT       1
#define CHUNK_DONE           2

struct SharedFile {
    char name[MAX_NAME_LEN + 1];
    uint64_t size;
    uint32_t chunk_size;
    char hash[HASH_HEX_LEN + 1];
};

struct PeerAddr {
    char ip[INET_ADDRSTRLEN];
    uint16_t port;
};

struct FileMeta {
    uint64_t size;
    uint32_t chunk_size;
    char hash[HASH_HEX_LEN + 1];
    struct PeerAddr peers[MAX_PEERS];
    int peer_cnt;
};

struct MapHeader {
    uint32_t magic;
    uint32_t chunk_size;
    uint64_t file_size;
    uint64_t num_chunks;
    char hash[HASH_HEX_LEN];
};

struct UploadClient {
    int fd;
    char ip[INET_ADDRSTRLEN];
    uint16_t port;
};

struct DownloadCtx {
    pthread_mutex_t mu;
    char name[MAX_NAME_LEN + 1];
    uint64_t file_size;
    uint32_t chunk_size;
    uint64_t num_chunks;
    uint8_t *chunks;
    uint64_t next_scan;
    uint64_t done_chunks;
    uint64_t done_bytes;
    uint64_t session_bytes;
    int64_t start_ms;
    int64_t last_progress_ms;
    int part_fd;
    int map_fd;
};

struct WorkerArg {
    struct DownloadCtx *dl;
    struct PeerAddr peer;
};

static volatile sig_atomic_t g_stop = 0;

static char g_tracker_ip[INET_ADDRSTRLEN] = "127.0.0.1";
static uint16_t g_tracker_port = DEFAULT_TRACKER_PORT;
static uint16_t g_listen_port = 0;
static char g_share_dir[PATH_MAX] = ".";
static uint32_t g_chunk_size = DEFAULT_CHUNK_SIZE;
static int g_max_uploads = DEFAULT_MAX_UPLOADS;
static uint32_t g_heartbeat_sec = DEFAULT_HEARTBEAT_S;
static uint32_t g_delay_ms = 0;
static int g_corrupt_mode = 0;
static int g_dir_fd = -1;

static pthread_mutex_t g_shared_mu = PTHREAD_MUTEX_INITIALIZER;
static struct SharedFile g_shared[MAX_SHARED_FILES];
static int g_shared_cnt = 0;

static pthread_mutex_t g_upload_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_upload_cv = PTHREAD_COND_INITIALIZER;
static int g_active_uploads = 0;

static void stop_handler(int sig) {
    (void)sig;
    g_stop = 1;
}

static int setup_signals(void) {
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = SIG_IGN;
    sigemptyset(&sa.sa_mask);
    if (sigaction(SIGPIPE, &sa, NULL) < 0) return -1;

    sa.sa_handler = stop_handler;
    sa.sa_flags = 0;
    if (sigaction(SIGINT, &sa, NULL) < 0) return -1;
    if (sigaction(SIGTERM, &sa, NULL) < 0) return -1;
    return 0;
}

static void sleep_ms_interruptible(int ms) {
    int64_t end = monotonic_ms() + (int64_t)ms;
    while (!g_stop) {
        int64_t rem = end - monotonic_ms();
        if (rem <= 0) break;
        int step = (rem > 100) ? 100 : (int)rem;
        struct timespec ts;
        ts.tv_sec = step / 1000;
        ts.tv_nsec = (long)(step % 1000) * 1000000L;
        nanosleep(&ts, NULL);
    }
}

static int build_path(char *out, size_t out_sz, const char *dir, const char *name, const char *suffix) {
    size_t dlen = strlen(dir);
    int has_slash = (dlen > 0 && dir[dlen - 1] == '/');
    int n = snprintf(out, out_sz, "%s%s%s%s",
                     dir, has_slash ? "" : "/", name, suffix ? suffix : "");
    return (n < 0 || (size_t)n >= out_sz) ? -1 : 0;
}

static int split_tokens(char *line, char *toks[], int max_toks) {
    int cnt = 0;
    char *p = line;
    while (*p != '\0') {
        while (*p == ' ' || *p == '\t') p++;
        if (*p == '\0') break;
        if (cnt >= max_toks) return -1;
        toks[cnt++] = p;
        while (*p != '\0' && *p != ' ' && *p != '\t') p++;
        if (*p != '\0') {
            *p = '\0';
            p++;
        }
    }
    return cnt;
}

static int send_text(int fd, const char *s) {
    return write_all(fd, s, strlen(s));
}

static int pread_all(int fd, void *buf, size_t len, off_t off) {
    unsigned char *p = (unsigned char *)buf;
    while (len > 0) {
        ssize_t n = pread(fd, p, len, off);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0) return -1;
        p += n;
        off += (off_t)n;
        len -= (size_t)n;
    }
    return 0;
}

static int pwrite_all(int fd, const void *buf, size_t len, off_t off) {
    const unsigned char *p = (const unsigned char *)buf;
    while (len > 0) {
        ssize_t n = pwrite(fd, p, len, off);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0) return -1;
        p += n;
        off += (off_t)n;
        len -= (size_t)n;
    }
    return 0;
}

static int add_shared_file(const char *name, uint32_t chunk_size) {
    if (!is_valid_filename(name) || is_temp_artifact(name)) {
        log_msg("ERROR", "недопустимое имя файла: %s", name ? name : "(null)");
        return -1;
    }

    char full_path[PATH_MAX];
    if (build_path(full_path, sizeof(full_path), g_share_dir, name, NULL) < 0) {
        log_msg("ERROR", "слишком длинный путь для файла %s", name);
        return -1;
    }

    char hash[HASH_HEX_LEN + 1];
    uint64_t size = 0;
    if (compute_file_hash(full_path, hash, &size) < 0) {
        log_msg("ERROR", "не удалось прочитать файл %s: %s", full_path, strerror(errno));
        return -1;
    }
    if (size > (uint64_t)INT64_MAX) {
        log_msg("ERROR", "слишком большой файл: %s", name);
        return -1;
    }

    pthread_mutex_lock(&g_shared_mu);
    for (int i = 0; i < g_shared_cnt; i++) {
        if (strcmp(g_shared[i].name, name) == 0) {
            g_shared[i].size = size;
            g_shared[i].chunk_size = chunk_size;
            snprintf(g_shared[i].hash, sizeof(g_shared[i].hash), "%s", hash);
            pthread_mutex_unlock(&g_shared_mu);
            return 0;
        }
    }
    if (g_shared_cnt >= MAX_SHARED_FILES) {
        pthread_mutex_unlock(&g_shared_mu);
        log_msg("ERROR", "превышен лимит раздаваемых файлов (%d)", MAX_SHARED_FILES);
        return -1;
    }

    struct SharedFile *sf = &g_shared[g_shared_cnt++];
    snprintf(sf->name, sizeof(sf->name), "%s", name);
    sf->size = size;
    sf->chunk_size = chunk_size;
    snprintf(sf->hash, sizeof(sf->hash), "%s", hash);
    pthread_mutex_unlock(&g_shared_mu);

    log_msg("INFO", "подготовлен к раздаче %s (%llu B, chunk=%u, hash=%s)",
            name, (unsigned long long)size, chunk_size, hash);
    return 0;
}

static int scan_share_dir(void) {
    DIR *d = opendir(g_share_dir);
    if (!d) {
        log_msg("ERROR", "не удалось открыть каталог %s: %s", g_share_dir, strerror(errno));
        return -1;
    }

    int added = 0;
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        if (!is_valid_filename(e->d_name) || is_temp_artifact(e->d_name)) continue;
        struct stat st;
        if (fstatat(g_dir_fd, e->d_name, &st, AT_SYMLINK_NOFOLLOW) < 0) continue;
        if (!S_ISREG(st.st_mode)) continue;
        if (add_shared_file(e->d_name, g_chunk_size) == 0) {
            added++;
        }
    }
    closedir(d);

    if (added == 0) {
        log_msg("ERROR", "в каталоге %s не найдено подходящих файлов", g_share_dir);
        return -1;
    }
    return 0;
}

static int lookup_shared_file(const char *name, struct SharedFile *out) {
    int found = 0;
    pthread_mutex_lock(&g_shared_mu);
    for (int i = 0; i < g_shared_cnt; i++) {
        if (strcmp(g_shared[i].name, name) == 0) {
            *out = g_shared[i];
            found = 1;
            break;
        }
    }
    pthread_mutex_unlock(&g_shared_mu);
    return found;
}

static int tracker_announce_one(const struct SharedFile *sf, uint16_t port) {
    int fd = connect_to_host(g_tracker_ip, g_tracker_port, NET_TIMEOUT_SEC);
    if (fd < 0) {
        log_msg("ERROR", "нет связи с трекером %s:%u: %s",
                g_tracker_ip, g_tracker_port, strerror(errno));
        return -1;
    }

    char line[MAX_LINE_LEN];
    int n = snprintf(line, sizeof(line), "ANNOUNCE %s %llu %s %u %u\n",
                     sf->name, (unsigned long long)sf->size, sf->hash,
                     port, sf->chunk_size);
    if (n < 0 || (size_t)n >= sizeof(line)) {
        close(fd);
        return -1;
    }

    if (write_all(fd, line, (size_t)n) < 0) {
        close(fd);
        return -1;
    }

    int r = read_line(fd, line, sizeof(line));
    close(fd);
    if (r <= 0 || strcmp(line, "OK") != 0) {
        log_msg("ERROR", "ANNOUNCE %s отклонён трекером: %s",
                sf->name, (r > 0) ? line : "разрыв соединения");
        return -1;
    }
    return 0;
}

static int announce_all_shared(void) {
    struct SharedFile copy[MAX_SHARED_FILES];
    int cnt = 0;

    pthread_mutex_lock(&g_shared_mu);
    cnt = g_shared_cnt;
    if (cnt > 0) {
        memcpy(copy, g_shared, sizeof(struct SharedFile) * (size_t)cnt);
    }
    pthread_mutex_unlock(&g_shared_mu);

    int ok = 0;
    for (int i = 0; i < cnt && !g_stop; i++) {
        if (tracker_announce_one(&copy[i], g_listen_port) == 0) {
            ok++;
        }
    }
    return (ok > 0) ? 0 : -1;
}

static void tracker_unregister_all(uint16_t port) {
    if (port == 0) return;
    int fd = connect_to_host(g_tracker_ip, g_tracker_port, 2);
    if (fd < 0) return;

    char line[MAX_LINE_LEN];
    snprintf(line, sizeof(line), "UNREGISTER_ALL %u\n", port);
    if (write_all(fd, line, strlen(line)) == 0) {
        read_line(fd, line, sizeof(line));
    }
    close(fd);
    log_msg("INFO", "отправлен UNREGISTER_ALL для порта %u", port);
}

static int tracker_get(const char *name, struct FileMeta *meta) {
    memset(meta, 0, sizeof(*meta));

    int fd = connect_to_host(g_tracker_ip, g_tracker_port, NET_TIMEOUT_SEC);
    if (fd < 0) {
        log_msg("ERROR", "не удалось подключиться к трекеру %s:%u: %s",
                g_tracker_ip, g_tracker_port, strerror(errno));
        return -1;
    }

    char line[MAX_LINE_LEN];
    snprintf(line, sizeof(line), "GET %s\n", name);
    if (write_all(fd, line, strlen(line)) < 0) {
        close(fd);
        return -1;
    }

    int r = read_line(fd, line, sizeof(line));
    if (r <= 0) {
        close(fd);
        return -1;
    }
    if (strcmp(line, "NOFILE") == 0) {
        close(fd);
        return -2;
    }

    char *toks[8];
    int ntok = split_tokens(line, toks, 8);
    if ((ntok != 4 && ntok != 5) || strcmp(toks[0], "FILE") != 0) {
        log_msg("ERROR", "неожиданный ответ трекера на GET %s: %s", name, line);
        close(fd);
        return -1;
    }

    uint64_t size = 0;
    uint32_t count = 0;
    uint32_t csize = DEFAULT_CHUNK_SIZE;
    if (parse_u64(toks[1], &size) < 0 || size > (uint64_t)INT64_MAX) {
        close(fd);
        return -1;
    }
    if (!is_valid_hash(toks[2])) {
        close(fd);
        return -1;
    }
    if (parse_u32(toks[3], &count) < 0 || count > MAX_PEERS) {
        close(fd);
        return -1;
    }
    if (ntok == 5) {
        if (parse_u32(toks[4], &csize) < 0 || csize < MIN_CHUNK_SIZE || csize > MAX_CHUNK_SIZE) {
            close(fd);
            return -1;
        }
    }

    meta->size = size;
    meta->chunk_size = csize;
    snprintf(meta->hash, sizeof(meta->hash), "%s", toks[2]);

    int valid_peers = 0;
    for (uint32_t i = 0; i < count; i++) {
        r = read_line(fd, line, sizeof(line));
        if (r <= 0) {
            close(fd);
            return -1;
        }
        char *ptoks[4];
        if (split_tokens(line, ptoks, 4) != 2) continue;
        struct in_addr addr_chk;
        uint16_t pport = 0;
        if (inet_pton(AF_INET, ptoks[0], &addr_chk) != 1) continue;
        if (parse_port(ptoks[1], &pport) < 0) continue;
        snprintf(meta->peers[valid_peers].ip, sizeof(meta->peers[valid_peers].ip), "%s", ptoks[0]);
        meta->peers[valid_peers].port = pport;
        valid_peers++;
    }
    meta->peer_cnt = valid_peers;

    close(fd);
    return 0;
}

static int cmd_list(void) {
    int fd = connect_to_host(g_tracker_ip, g_tracker_port, NET_TIMEOUT_SEC);
    if (fd < 0) {
        log_msg("ERROR", "не удалось подключиться к трекеру %s:%u: %s",
                g_tracker_ip, g_tracker_port, strerror(errno));
        return 1;
    }

    if (send_text(fd, "LIST\n") < 0) {
        close(fd);
        return 1;
    }

    char line[MAX_LINE_LEN];
    int r = read_line(fd, line, sizeof(line));
    if (r <= 0) {
        close(fd);
        return 1;
    }

    char *toks[4];
    uint32_t cnt = 0;
    if (split_tokens(line, toks, 4) != 2 || strcmp(toks[0], "FILES") != 0 ||
        parse_u32(toks[1], &cnt) < 0) {
        log_msg("ERROR", "некорректный ответ на LIST: %s", line);
        close(fd);
        return 1;
    }

    printf("FILES %u\n", cnt);
    for (uint32_t i = 0; i < cnt; i++) {
        r = read_line(fd, line, sizeof(line));
        if (r <= 0) {
            close(fd);
            return 1;
        }
        printf("%s\n", line);
    }
    fflush(stdout);
    close(fd);
    return 0;
}

static int wait_socket_readable(int fd) {
    int64_t deadline = monotonic_ms() + (int64_t)NET_TIMEOUT_SEC * 1000LL;
    while (!g_stop) {
        int64_t rem = deadline - monotonic_ms();
        if (rem <= 0) return 0;
        int slice = (rem > POLL_SLICE_MS) ? POLL_SLICE_MS : (int)rem;

        struct pollfd pfd;
        pfd.fd = fd;
        pfd.events = POLLIN;
        pfd.revents = 0;

        int r = poll(&pfd, 1, slice);
        if (r < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (r > 0) return 1;
    }
    return 0;
}

static void reject_busy_client(int fd) {
    send_text(fd, "ERR busy\n");
    shutdown(fd, SHUT_WR);
    struct pollfd pfd;
    pfd.fd = fd;
    pfd.events = POLLIN;
    pfd.revents = 0;
    if (poll(&pfd, 1, 50) > 0) {
        char trash[256];
        ssize_t ignored = read(fd, trash, sizeof(trash));
        (void)ignored;
    }
    close(fd);
}

static void *upload_thread(void *arg) {
    struct UploadClient *c = (struct UploadClient *)arg;
    char line[MAX_LINE_LEN];
    unsigned char *buf = NULL;
    size_t buf_cap = 0;

    while (!g_stop) {
        int ready = wait_socket_readable(c->fd);
        if (ready <= 0) break;

        int n = read_line(c->fd, line, sizeof(line));
        if (n == 0) break;
        if (n < 0) {
            if (errno == EMSGSIZE) {
                send_text(c->fd, "ERR line_too_long\n");
            }
            break;
        }

        char *toks[6];
        int ntok = split_tokens(line, toks, 6);
        if (ntok != 3 || strcmp(toks[0], "PIECE") != 0) {
            if (send_text(c->fd, "ERR bad_request\n") < 0) break;
            continue;
        }

        if (!is_valid_filename(toks[1])) {
            log_msg("ERROR", "отклонён небезопасный запрос PIECE '%s' от %s:%u",
                    toks[1], c->ip, c->port);
            if (send_text(c->fd, "ERR bad_name\n") < 0) break;
            continue;
        }

        uint64_t idx = 0;
        if (parse_u64(toks[2], &idx) < 0) {
            if (send_text(c->fd, "ERR bad_index\n") < 0) break;
            continue;
        }

        struct SharedFile sf;
        if (!lookup_shared_file(toks[1], &sf)) {
            if (send_text(c->fd, "ERR nofile\n") < 0) break;
            continue;
        }

        uint64_t num_chunks = (sf.size == 0) ? 0 : ((sf.size - 1) / sf.chunk_size) + 1;
        if (idx >= num_chunks) {
            if (send_text(c->fd, "ERR range\n") < 0) break;
            continue;
        }

        uint64_t offset = idx * (uint64_t)sf.chunk_size;
        uint64_t rem = sf.size - offset;
        size_t to_read = (rem < sf.chunk_size) ? (size_t)rem : (size_t)sf.chunk_size;

        if (to_read > buf_cap) {
            unsigned char *nb = (unsigned char *)realloc(buf, to_read);
            if (!nb) {
                send_text(c->fd, "ERR oom\n");
                break;
            }
            buf = nb;
            buf_cap = to_read;
        }

        int ffd;
        while ((ffd = openat(g_dir_fd, sf.name, O_RDONLY | O_NOFOLLOW)) < 0 && errno == EINTR) {
        }
        if (ffd < 0) {
            if (send_text(c->fd, "ERR nofile\n") < 0) break;
            continue;
        }

        struct stat st;
        if (fstat(ffd, &st) < 0 || !S_ISREG(st.st_mode)) {
            close(ffd);
            if (send_text(c->fd, "ERR bad_file\n") < 0) break;
            continue;
        }

        if (pread_all(ffd, buf, to_read, (off_t)offset) < 0) {
            close(ffd);
            if (send_text(c->fd, "ERR io\n") < 0) break;
            continue;
        }
        close(ffd);

        if (g_delay_ms > 0) {
            sleep_ms_interruptible((int)g_delay_ms);
            if (g_stop) break;
        }

        if (g_corrupt_mode && to_read > 0) {
            buf[0] ^= 0xFFU;
        }

        char hdr[64];
        snprintf(hdr, sizeof(hdr), "DATA %zu\n", to_read);
        if (write_all(c->fd, hdr, strlen(hdr)) < 0 || write_all(c->fd, buf, to_read) < 0) {
            break;
        }
    }

    free(buf);
    close(c->fd);
    free(c);

    pthread_mutex_lock(&g_upload_mu);
    g_active_uploads--;
    if (g_active_uploads == 0) {
        pthread_cond_signal(&g_upload_cv);
    }
    pthread_mutex_unlock(&g_upload_mu);
    return NULL;
}

static void *heartbeat_thread(void *arg) {
    (void)arg;
    int64_t next_ms = monotonic_ms() + (int64_t)g_heartbeat_sec * 1000LL;
    while (!g_stop) {
        if (monotonic_ms() >= next_ms) {
            announce_all_shared();
            next_ms = monotonic_ms() + (int64_t)g_heartbeat_sec * 1000LL;
        }
        sleep_ms_interruptible(200);
    }
    return NULL;
}

static int run_seeder(void) {
    uint16_t bound_port = 0;
    int srv = create_listen_socket(g_listen_port, &bound_port);
    if (srv < 0) {
        log_msg("ERROR", "не удалось открыть слушающий порт %u: %s",
                g_listen_port, strerror(errno));
        return 1;
    }
    g_listen_port = bound_port;

    if (announce_all_shared() < 0) {
        close(srv);
        return 1;
    }

    pthread_t hb_tid;
    int hb_started = (pthread_create(&hb_tid, NULL, heartbeat_thread, NULL) == 0);
    if (!hb_started) {
        log_msg("ERROR", "не удалось запустить поток heartbeat");
    }

    log_msg("INFO", "пир раздаёт на порту %u (файлов=%d, лимит=%d, heartbeat=%u с)",
            g_listen_port, g_shared_cnt, g_max_uploads, g_heartbeat_sec);

    while (!g_stop) {
        struct pollfd pfd;
        pfd.fd = srv;
        pfd.events = POLLIN;
        pfd.revents = 0;

        int r = poll(&pfd, 1, POLL_SLICE_MS);
        if (r < 0) {
            if (errno == EINTR) continue;
            log_msg("ERROR", "poll: %s", strerror(errno));
            break;
        }
        if (r == 0) continue;

        struct sockaddr_in peer;
        socklen_t plen = sizeof(peer);
        int fd = accept(srv, (struct sockaddr *)&peer, &plen);
        if (fd < 0) {
            if (errno == EINTR) continue;
            log_msg("ERROR", "accept: %s", strerror(errno));
            continue;
        }

        if (set_sock_timeouts(fd, NET_TIMEOUT_SEC) < 0) {
            close(fd);
            continue;
        }

        pthread_mutex_lock(&g_upload_mu);
        if (g_active_uploads >= g_max_uploads) {
            pthread_mutex_unlock(&g_upload_mu);
            log_msg("INFO", "достигнут лимит отдач (%d), отказ ERR busy", g_max_uploads);
            reject_busy_client(fd);
            continue;
        }
        g_active_uploads++;
        pthread_mutex_unlock(&g_upload_mu);

        struct UploadClient *c = (struct UploadClient *)malloc(sizeof(*c));
        if (!c) {
            close(fd);
            pthread_mutex_lock(&g_upload_mu);
            g_active_uploads--;
            if (g_active_uploads == 0) pthread_cond_signal(&g_upload_cv);
            pthread_mutex_unlock(&g_upload_mu);
            continue;
        }
        c->fd = fd;
        if (!inet_ntop(AF_INET, &peer.sin_addr, c->ip, sizeof(c->ip))) {
            snprintf(c->ip, sizeof(c->ip), "0.0.0.0");
        }
        c->port = ntohs(peer.sin_port);

        pthread_t tid;
        int rc = pthread_create(&tid, NULL, upload_thread, c);
        if (rc != 0) {
            log_msg("ERROR", "pthread_create: %s", strerror(rc));
            close(fd);
            free(c);
            pthread_mutex_lock(&g_upload_mu);
            g_active_uploads--;
            if (g_active_uploads == 0) pthread_cond_signal(&g_upload_cv);
            pthread_mutex_unlock(&g_upload_mu);
            continue;
        }
        pthread_detach(tid);
    }

    close(srv);

    if (hb_started) {
        pthread_join(hb_tid, NULL);
    }

    tracker_unregister_all(g_listen_port);

    pthread_mutex_lock(&g_upload_mu);
    while (g_active_uploads > 0) {
        pthread_cond_wait(&g_upload_cv, &g_upload_mu);
    }
    pthread_mutex_unlock(&g_upload_mu);

    log_msg("INFO", "раздающий пир остановлен");
    return 0;
}

static void print_progress_locked(struct DownloadCtx *dl, int force) {
    int64_t now = monotonic_ms();
    if (!force && now - dl->last_progress_ms < 200) return;
    dl->last_progress_ms = now;

    double pct = (dl->file_size > 0)
                 ? (100.0 * (double)dl->done_bytes / (double)dl->file_size)
                 : 100.0;
    double elapsed_s = (double)(now - dl->start_ms) / 1000.0;
    if (elapsed_s < 0.001) elapsed_s = 0.001;

    double bps = (double)dl->session_bytes / elapsed_s;
    double mbs = bps / (1024.0 * 1024.0);
    double rem_b = (double)(dl->file_size - dl->done_bytes);
    double eta_s = (bps > 1.0) ? (rem_b / bps) : 0.0;

    printf("\r[%s] %5.1f%% (%llu/%llu кусков) | %.2f МБ/с | осталось %.1f с   ",
           dl->name, pct,
           (unsigned long long)dl->done_chunks,
           (unsigned long long)dl->num_chunks,
           mbs, eta_s);
    if (force) printf("\n");
    fflush(stdout);
}

static int take_next_chunk_locked(struct DownloadCtx *dl, uint64_t *out_idx) {
    for (uint64_t step = 0; step < dl->num_chunks; step++) {
        uint64_t idx = (dl->next_scan + step) % dl->num_chunks;
        if (dl->chunks[idx] == CHUNK_TODO) {
            dl->chunks[idx] = CHUNK_INFLIGHT;
            dl->next_scan = (idx + 1) % dl->num_chunks;
            *out_idx = idx;
            return 1;
        }
    }
    return 0;
}

static void *download_worker(void *arg) {
    struct WorkerArg *wa = (struct WorkerArg *)arg;
    struct DownloadCtx *dl = wa->dl;

    int fd = connect_to_host(wa->peer.ip, wa->peer.port, NET_TIMEOUT_SEC);
    if (fd < 0) {
        log_msg("ERROR", "не удалось подключиться к пиру %s:%u: %s",
                wa->peer.ip, wa->peer.port, strerror(errno));
        return NULL;
    }

    unsigned char *buf = (unsigned char *)malloc(dl->chunk_size);
    if (!buf) {
        close(fd);
        return NULL;
    }

    uint64_t received_from_peer = 0;
    char line[MAX_LINE_LEN];

    while (!g_stop) {
        uint64_t idx = 0;
        pthread_mutex_lock(&dl->mu);
        int has_work = take_next_chunk_locked(dl, &idx);
        pthread_mutex_unlock(&dl->mu);
        if (!has_work) break;

        uint64_t offset = idx * (uint64_t)dl->chunk_size;
        uint64_t rem = dl->file_size - offset;
        size_t expected = (rem < dl->chunk_size) ? (size_t)rem : (size_t)dl->chunk_size;

        snprintf(line, sizeof(line), "PIECE %s %llu\n",
                 dl->name, (unsigned long long)idx);
        if (write_all(fd, line, strlen(line)) < 0) {
            pthread_mutex_lock(&dl->mu);
            dl->chunks[idx] = CHUNK_TODO;
            pthread_mutex_unlock(&dl->mu);
            log_msg("ERROR", "ошибка отправки PIECE %llu пиру %s:%u",
                    (unsigned long long)idx, wa->peer.ip, wa->peer.port);
            break;
        }

        int r = read_line(fd, line, sizeof(line));
        if (r <= 0) {
            pthread_mutex_lock(&dl->mu);
            dl->chunks[idx] = CHUNK_TODO;
            pthread_mutex_unlock(&dl->mu);
            log_msg("ERROR", "разрыв/таймаут от пира %s:%u на куске %llu",
                    wa->peer.ip, wa->peer.port, (unsigned long long)idx);
            break;
        }

        char *toks[4];
        uint64_t data_len = 0;
        if (split_tokens(line, toks, 4) != 2 || strcmp(toks[0], "DATA") != 0 ||
            parse_u64(toks[1], &data_len) < 0 || data_len != (uint64_t)expected) {
            pthread_mutex_lock(&dl->mu);
            dl->chunks[idx] = CHUNK_TODO;
            pthread_mutex_unlock(&dl->mu);
            log_msg("ERROR", "пир %s:%u вернул некорректный ответ на кусок %llu: %s",
                    wa->peer.ip, wa->peer.port, (unsigned long long)idx, line);
            break;
        }

        if (read_all(fd, buf, expected) < 0) {
            pthread_mutex_lock(&dl->mu);
            dl->chunks[idx] = CHUNK_TODO;
            pthread_mutex_unlock(&dl->mu);
            log_msg("ERROR", "обрыв чтения данных от пира %s:%u на куске %llu",
                    wa->peer.ip, wa->peer.port, (unsigned long long)idx);
            break;
        }

        if (pwrite_all(dl->part_fd, buf, expected, (off_t)offset) < 0) {
            pthread_mutex_lock(&dl->mu);
            dl->chunks[idx] = CHUNK_TODO;
            pthread_mutex_unlock(&dl->mu);
            log_msg("ERROR", "ошибка записи .part на куске %llu: %s",
                    (unsigned long long)idx, strerror(errno));
            break;
        }

        uint8_t done_mark = 1;
        if (pwrite_all(dl->map_fd, &done_mark, 1,
                       (off_t)(sizeof(struct MapHeader) + idx)) < 0) {
            log_msg("ERROR", "ошибка обновления карты .part.map: %s", strerror(errno));
        }

        received_from_peer++;
        pthread_mutex_lock(&dl->mu);
        dl->chunks[idx] = CHUNK_DONE;
        dl->done_chunks++;
        dl->done_bytes += (uint64_t)expected;
        dl->session_bytes += (uint64_t)expected;
        print_progress_locked(dl, 0);
        pthread_mutex_unlock(&dl->mu);

        log_msg("INFO", "кусок %llu (%zu B) получен от %s:%u",
                (unsigned long long)idx, expected, wa->peer.ip, wa->peer.port);
    }

    log_msg("INFO", "от пира %s:%u всего получено кусков: %llu",
            wa->peer.ip, wa->peer.port, (unsigned long long)received_from_peer);

    free(buf);
    close(fd);
    return NULL;
}

static int prepare_part_and_map(const char *part_path, const char *map_path,
                                const struct FileMeta *meta, struct DownloadCtx *dl) {
    struct MapHeader hdr;
    int resumed = 0;

    int pfd = open(part_path, O_RDWR | O_NOFOLLOW);
    int mfd = open(map_path, O_RDWR | O_NOFOLLOW);
    if (pfd >= 0 && mfd >= 0) {
        struct stat pst;
        struct stat mst;
        uint64_t expected_map_sz = (uint64_t)sizeof(hdr) + dl->num_chunks;
        if (fstat(pfd, &pst) == 0 && fstat(mfd, &mst) == 0 &&
            S_ISREG(pst.st_mode) && S_ISREG(mst.st_mode) &&
            (uint64_t)pst.st_size == meta->size &&
            (uint64_t)mst.st_size == expected_map_sz &&
            pread_all(mfd, &hdr, sizeof(hdr), 0) == 0 &&
            hdr.magic == MAP_MAGIC &&
            hdr.chunk_size == meta->chunk_size &&
            hdr.file_size == meta->size &&
            hdr.num_chunks == dl->num_chunks &&
            memcmp(hdr.hash, meta->hash, HASH_HEX_LEN) == 0) {

            unsigned char *map_bytes = (unsigned char *)malloc((size_t)dl->num_chunks);
            if (map_bytes && pread_all(mfd, map_bytes, (size_t)dl->num_chunks, (off_t)sizeof(hdr)) == 0) {
                uint64_t ready_cnt = 0;
                uint64_t ready_bytes = 0;
                for (uint64_t i = 0; i < dl->num_chunks; i++) {
                    if (map_bytes[i] == 1) {
                        dl->chunks[i] = CHUNK_DONE;
                        ready_cnt++;
                        uint64_t off = i * (uint64_t)dl->chunk_size;
                        uint64_t rem = dl->file_size - off;
                        ready_bytes += (rem < dl->chunk_size) ? rem : dl->chunk_size;
                    } else {
                        dl->chunks[i] = CHUNK_TODO;
                    }
                }
                dl->done_chunks = ready_cnt;
                dl->done_bytes = ready_bytes;
                dl->part_fd = pfd;
                dl->map_fd = mfd;
                resumed = 1;
                log_msg("INFO", "возобновление загрузки %s: уже готово %llu/%llu кусков",
                        dl->name, (unsigned long long)ready_cnt,
                        (unsigned long long)dl->num_chunks);
            }
            free(map_bytes);
        }
    }

    if (resumed) return 0;

    if (pfd >= 0) close(pfd);
    if (mfd >= 0) close(mfd);

    pfd = open(part_path, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (pfd < 0) {
        log_msg("ERROR", "не удалось создать %s: %s", part_path, strerror(errno));
        return -1;
    }
    if (ftruncate(pfd, (off_t)meta->size) < 0) {
        log_msg("ERROR", "ftruncate %s: %s", part_path, strerror(errno));
        close(pfd);
        return -1;
    }

    mfd = open(map_path, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (mfd < 0) {
        log_msg("ERROR", "не удалось создать %s: %s", map_path, strerror(errno));
        close(pfd);
        return -1;
    }

    memset(&hdr, 0, sizeof(hdr));
    hdr.magic = MAP_MAGIC;
    hdr.chunk_size = meta->chunk_size;
    hdr.file_size = meta->size;
    hdr.num_chunks = dl->num_chunks;
    memcpy(hdr.hash, meta->hash, HASH_HEX_LEN);

    if (pwrite_all(mfd, &hdr, sizeof(hdr), 0) < 0 ||
        ftruncate(mfd, (off_t)(sizeof(hdr) + dl->num_chunks)) < 0) {
        log_msg("ERROR", "не удалось инициализировать карту %s: %s", map_path, strerror(errno));
        close(pfd);
        close(mfd);
        return -1;
    }

    dl->part_fd = pfd;
    dl->map_fd = mfd;
    return 0;
}

static int download_file(const char *name, uint32_t *out_chunk_size) {
    if (!is_valid_filename(name) || is_temp_artifact(name)) {
        log_msg("ERROR", "недопустимое имя файла: %s", name ? name : "(null)");
        return -1;
    }

    struct FileMeta meta;
    int grc = tracker_get(name, &meta);
    if (grc == -2) {
        log_msg("ERROR", "файл %s отсутствует на трекере (NOFILE)", name);
        return -1;
    }
    if (grc < 0) return -1;

    char final_path[PATH_MAX];
    char part_path[PATH_MAX];
    char map_path[PATH_MAX];
    if (build_path(final_path, sizeof(final_path), g_share_dir, name, NULL) < 0 ||
        build_path(part_path, sizeof(part_path), g_share_dir, name, ".part") < 0 ||
        build_path(map_path, sizeof(map_path), g_share_dir, name, ".part.map") < 0) {
        log_msg("ERROR", "слишком длинный путь к файлу");
        return -1;
    }

    if (meta.size == 0) {
        int fd = open(part_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) {
            log_msg("ERROR", "не удалось создать %s: %s", part_path, strerror(errno));
            return -1;
        }
        close(fd);

        char actual_hash[HASH_HEX_LEN + 1] = "read_error";
        uint64_t actual_sz = 0;
        if (compute_file_hash(part_path, actual_hash, &actual_sz) < 0 ||
            actual_sz != 0 || strcmp(actual_hash, meta.hash) != 0) {
            unlink(part_path);
            log_msg("ERROR", "хеш пустого файла %s не совпал", name);
            return -1;
        }
        if (rename(part_path, final_path) < 0) {
            unlink(part_path);
            log_msg("ERROR", "rename %s: %s", final_path, strerror(errno));
            return -1;
        }
        unlink(map_path);
        printf("[%s] 100.0%% (0/0 кусков) | 0.00 МБ/с | осталось 0.0 с\n", name);
        log_msg("INFO", "пустой файл %s успешно сохранён", name);
        if (out_chunk_size) *out_chunk_size = meta.chunk_size;
        return 0;
    }

    if (meta.peer_cnt <= 0) {
        log_msg("ERROR", "нет доступных пиров для %s", name);
        return -1;
    }

    uint64_t num_chunks = ((meta.size - 1) / meta.chunk_size) + 1;
    if (num_chunks > MAX_CHUNKS) {
        log_msg("ERROR", "слишком много кусков в файле %s (%llu)",
                name, (unsigned long long)num_chunks);
        return -1;
    }

    struct DownloadCtx dl;
    memset(&dl, 0, sizeof(dl));
    pthread_mutex_init(&dl.mu, NULL);
    snprintf(dl.name, sizeof(dl.name), "%s", name);
    dl.file_size = meta.size;
    dl.chunk_size = meta.chunk_size;
    dl.num_chunks = num_chunks;
    dl.start_ms = monotonic_ms();
    dl.part_fd = -1;
    dl.map_fd = -1;
    dl.chunks = (uint8_t *)calloc((size_t)num_chunks, 1);
    if (!dl.chunks) {
        pthread_mutex_destroy(&dl.mu);
        return -1;
    }

    if (prepare_part_and_map(part_path, map_path, &meta, &dl) < 0) {
        free(dl.chunks);
        pthread_mutex_destroy(&dl.mu);
        return -1;
    }

    log_msg("INFO", "старт загрузки %s (%llu B, кусков=%llu, размер куска=%u, пиров=%d)",
            name, (unsigned long long)meta.size, (unsigned long long)num_chunks,
            meta.chunk_size, meta.peer_cnt);

    for (int round = 1; round <= MAX_DOWNLOAD_ROUNDS && !g_stop; round++) {
        if (dl.done_chunks >= dl.num_chunks) break;

        if (round > 1) {
            log_msg("INFO", "повторный раунд %d/%d для %s (осталось %llu кусков)",
                    round, MAX_DOWNLOAD_ROUNDS, name,
                    (unsigned long long)(dl.num_chunks - dl.done_chunks));
            struct FileMeta fresh;
            if (tracker_get(name, &fresh) == 0 &&
                fresh.size == meta.size &&
                fresh.chunk_size == meta.chunk_size &&
                strcmp(fresh.hash, meta.hash) == 0 &&
                fresh.peer_cnt > 0) {
                meta.peer_cnt = fresh.peer_cnt;
                memcpy(meta.peers, fresh.peers, sizeof(meta.peers));
            }
        }

        int npeers = meta.peer_cnt;
        pthread_t *tids = (pthread_t *)calloc((size_t)npeers, sizeof(pthread_t));
        struct WorkerArg *args = (struct WorkerArg *)calloc((size_t)npeers, sizeof(struct WorkerArg));
        int *started = (int *)calloc((size_t)npeers, sizeof(int));
        if (!tids || !args || !started) {
            free(tids);
            free(args);
            free(started);
            break;
        }

        for (int i = 0; i < npeers; i++) {
            args[i].dl = &dl;
            args[i].peer = meta.peers[i];
            if (pthread_create(&tids[i], NULL, download_worker, &args[i]) == 0) {
                started[i] = 1;
            }
        }
        for (int i = 0; i < npeers; i++) {
            if (started[i]) {
                pthread_join(tids[i], NULL);
            }
        }

        free(tids);
        free(args);
        free(started);

        for (uint64_t i = 0; i < dl.num_chunks; i++) {
            if (dl.chunks[i] == CHUNK_INFLIGHT) {
                dl.chunks[i] = CHUNK_TODO;
            }
        }

        if (dl.done_chunks >= dl.num_chunks) break;
        if (round < MAX_DOWNLOAD_ROUNDS && !g_stop) {
            sleep_ms_interruptible(300);
        }
    }

    pthread_mutex_lock(&dl.mu);
    print_progress_locked(&dl, 1);
    uint64_t final_done = dl.done_chunks;
    pthread_mutex_unlock(&dl.mu);

    close(dl.part_fd);
    close(dl.map_fd);
    free(dl.chunks);
    pthread_mutex_destroy(&dl.mu);

    if (final_done < num_chunks) {
        log_msg("ERROR", "не удалось скачать %s целиком (%llu/%llu кусков)",
                name, (unsigned long long)final_done, (unsigned long long)num_chunks);
        return -1;
    }

    char actual_hash[HASH_HEX_LEN + 1] = "read_error";
    uint64_t actual_sz = 0;
    if (compute_file_hash(part_path, actual_hash, &actual_sz) < 0 ||
        actual_sz != meta.size || strcmp(actual_hash, meta.hash) != 0) {
        log_msg("ERROR", "проверка целостности %s не пройдена (ожидался %s, получен %s); файл удалён",
                name, meta.hash, actual_hash);
        unlink(part_path);
        unlink(map_path);
        return -1;
    }

    if (rename(part_path, final_path) < 0) {
        log_msg("ERROR", "не удалось переименовать %s -> %s: %s",
                part_path, final_path, strerror(errno));
        return -1;
    }
    unlink(map_path);

    log_msg("INFO", "файл %s успешно загружен и проверен (hash=%s)", name, actual_hash);
    if (out_chunk_size) *out_chunk_size = meta.chunk_size;
    return 0;
}

static void usage(const char *prog) {
    fprintf(stderr,
            "Использование:\n"
            "  %s [опции] seed <файл>\n"
            "  %s [опции] seed-dir\n"
            "  %s [опции] get <файл>\n"
            "  %s [опции] list\n"
            "Опции:\n"
            "  -t <ip>     IP трекера (по умолчанию 127.0.0.1)\n"
            "  -P <порт>   порт трекера (по умолчанию 9000)\n"
            "  -p <порт>   порт пира (для get: 0 = не раздавать после загрузки)\n"
            "  -d <кат>    каталог файлов (по умолчанию .)\n"
            "  -c <байт>   размер куска при раздаче (по умолчанию 16384)\n"
            "  -m <N>      лимит одновременных отдач (по умолчанию 32)\n"
            "  -H <сек>    период повторного ANNOUNCE (по умолчанию 10)\n"
            "  -l <файл>   файл журнала\n"
            "  -D <мс>     задержка на кусок при отдаче (для тестов)\n"
            "  -C          портить отдаваемые байты (для теста целостности)\n",
            prog, prog, prog, prog);
}

int main(int argc, char *argv[]) {
    const char *log_path = NULL;
    int opt;

    while ((opt = getopt(argc, argv, "t:P:p:d:c:m:H:l:D:Ch")) != -1) {
        switch (opt) {
            case 't': {
                struct in_addr chk;
                if (inet_pton(AF_INET, optarg, &chk) != 1) {
                    fprintf(stderr, "Некорректный IP трекера: %s\n", optarg);
                    return 1;
                }
                snprintf(g_tracker_ip, sizeof(g_tracker_ip), "%s", optarg);
                break;
            }
            case 'P':
                if (parse_port(optarg, &g_tracker_port) < 0) {
                    fprintf(stderr, "Некорректный порт трекера: %s\n", optarg);
                    return 1;
                }
                break;
            case 'p': {
                uint64_t v = 0;
                if (parse_u64(optarg, &v) < 0 || v > 65535ULL) {
                    fprintf(stderr, "Некорректный порт пира: %s\n", optarg);
                    return 1;
                }
                g_listen_port = (uint16_t)v;
                break;
            }
            case 'd':
                if (strlen(optarg) == 0 || strlen(optarg) >= sizeof(g_share_dir)) {
                    fprintf(stderr, "Некорректный путь каталога\n");
                    return 1;
                }
                snprintf(g_share_dir, sizeof(g_share_dir), "%s", optarg);
                break;
            case 'c':
                if (parse_u32(optarg, &g_chunk_size) < 0 ||
                    g_chunk_size < MIN_CHUNK_SIZE || g_chunk_size > MAX_CHUNK_SIZE) {
                    fprintf(stderr, "Некорректный размер куска (%u..%u): %s\n",
                            MIN_CHUNK_SIZE, MAX_CHUNK_SIZE, optarg);
                    return 1;
                }
                break;
            case 'm': {
                uint32_t v = 0;
                if (parse_u32(optarg, &v) < 0 || v == 0 || v > 256U) {
                    fprintf(stderr, "Некорректный лимит отдач (1..256): %s\n", optarg);
                    return 1;
                }
                g_max_uploads = (int)v;
                break;
            }
            case 'H':
                if (parse_u32(optarg, &g_heartbeat_sec) < 0 ||
                    g_heartbeat_sec == 0 || g_heartbeat_sec > 3600U) {
                    fprintf(stderr, "Некорректный интервал heartbeat: %s\n", optarg);
                    return 1;
                }
                break;
            case 'l':
                log_path = optarg;
                break;
            case 'D':
                if (parse_u32(optarg, &g_delay_ms) < 0 || g_delay_ms > 5000U) {
                    fprintf(stderr, "Некорректная задержка: %s\n", optarg);
                    return 1;
                }
                break;
            case 'C':
                g_corrupt_mode = 1;
                break;
            default:
                usage(argv[0]);
                return (opt == 'h') ? 0 : 1;
        }
    }

    if (optind >= argc) {
        usage(argv[0]);
        return 1;
    }

    if (log_init(log_path) < 0) {
        perror("log_init");
        return 1;
    }

    if (setup_signals() < 0) {
        perror("sigaction");
        log_close();
        return 1;
    }

    const char *mode = argv[optind];
    int rc = 1;

    if (strcmp(mode, "list") == 0) {
        if (optind + 1 != argc) {
            usage(argv[0]);
            log_close();
            return 1;
        }
        rc = cmd_list();
        log_close();
        return rc;
    }

    g_dir_fd = open(g_share_dir, O_RDONLY | O_DIRECTORY);
    if (g_dir_fd < 0) {
        log_msg("ERROR", "не удалось открыть каталог %s: %s", g_share_dir, strerror(errno));
        log_close();
        return 1;
    }

    if (strcmp(mode, "seed") == 0) {
        if (optind + 2 != argc) {
            usage(argv[0]);
        } else if (add_shared_file(argv[optind + 1], g_chunk_size) == 0) {
            rc = run_seeder();
        }
    } else if (strcmp(mode, "seed-dir") == 0) {
        if (optind + 1 != argc) {
            usage(argv[0]);
        } else if (scan_share_dir() == 0) {
            rc = run_seeder();
        }
    } else if (strcmp(mode, "get") == 0) {
        if (optind + 2 != argc) {
            usage(argv[0]);
        } else {
            const char *fname = argv[optind + 1];
            uint32_t downloaded_csize = g_chunk_size;
            if (download_file(fname, &downloaded_csize) == 0) {
                if (g_listen_port != 0 && !g_stop) {
                    if (add_shared_file(fname, downloaded_csize) == 0) {
                        rc = run_seeder();
                    }
                } else {
                    rc = 0;
                }
            }
        }
    } else {
        usage(argv[0]);
    }

    close(g_dir_fd);
    log_close();
    return rc;
}