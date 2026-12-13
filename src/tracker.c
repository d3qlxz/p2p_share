#include "common.h"
#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define DEFAULT_MAX_FILES    128
#define MAX_FILES_LIMIT      1024
#define MAX_PEERS_PER_FILE   64
#define MAX_ACTIVE_CLIENTS   128
#define POLL_SLICE_MS        200
#define MAX_CMD_TOKENS       8

struct PeerEntry {
    char ip[INET_ADDRSTRLEN];
    uint16_t port;
    int64_t last_seen_ms;
};

struct FileEntry {
    int used;
    char name[MAX_NAME_LEN + 1];
    uint64_t size;
    uint32_t chunk_size;
    char hash[HASH_HEX_LEN + 1];
    struct PeerEntry peers[MAX_PEERS_PER_FILE];
    int peer_cnt;
};

struct ListSnap {
    char name[MAX_NAME_LEN + 1];
    uint64_t size;
    uint32_t chunk_size;
    int peer_cnt;
};

struct ClientCtx {
    int fd;
    char ip[INET_ADDRSTRLEN];
    uint16_t port;
};

static volatile sig_atomic_t g_stop = 0;

static pthread_mutex_t g_table_mu = PTHREAD_MUTEX_INITIALIZER;
static struct FileEntry *g_files = NULL;
static int g_max_files = DEFAULT_MAX_FILES;
static int64_t g_ttl_ms = (int64_t)DEFAULT_HEARTBEAT_S * 3LL * 1000LL;

static pthread_mutex_t g_client_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_client_cv = PTHREAD_COND_INITIALIZER;
static int g_active_clients = 0;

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

static void prune_expired_locked(int64_t now_ms) {
    for (int i = 0; i < g_max_files; i++) {
        if (!g_files[i].used) continue;
        struct FileEntry *f = &g_files[i];
        int w = 0;
        for (int k = 0; k < f->peer_cnt; k++) {
            if (now_ms - f->peers[k].last_seen_ms <= g_ttl_ms) {
                if (w != k) f->peers[w] = f->peers[k];
                w++;
            } else {
                log_msg("INFO", "tracker: истёк TTL пира %s:%u для файла %s",
                        f->peers[k].ip, f->peers[k].port, f->name);
            }
        }
        f->peer_cnt = w;
        if (f->peer_cnt == 0) {
            f->used = 0;
        }
    }
}

static int find_file_locked(const char *name) {
    for (int i = 0; i < g_max_files; i++) {
        if (g_files[i].used && strcmp(g_files[i].name, name) == 0) {
            return i;
        }
    }
    return -1;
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

static int handle_announce(const struct ClientCtx *c, int ntok, char *toks[]) {
    if (ntok != 5 && ntok != 6) {
        return send_text(c->fd, "ERR bad_args\n");
    }

    const char *name = toks[1];
    uint64_t size = 0;
    const char *hash = toks[3];
    uint16_t peer_port = 0;
    uint32_t chunk_size = DEFAULT_CHUNK_SIZE;

    if (!is_valid_filename(name)) {
        return send_text(c->fd, "ERR bad_name\n");
    }
    if (parse_u64(toks[2], &size) < 0 || size > (uint64_t)INT64_MAX) {
        return send_text(c->fd, "ERR bad_size\n");
    }
    if (!is_valid_hash(hash)) {
        return send_text(c->fd, "ERR bad_hash\n");
    }
    if (parse_port(toks[4], &peer_port) < 0) {
        return send_text(c->fd, "ERR bad_port\n");
    }
    if (ntok == 6) {
        if (parse_u32(toks[5], &chunk_size) < 0 ||
            chunk_size < MIN_CHUNK_SIZE || chunk_size > MAX_CHUNK_SIZE) {
            return send_text(c->fd, "ERR bad_chunk_size\n");
        }
    }

    const char *reply = "OK\n";
    int64_t now = monotonic_ms();

    pthread_mutex_lock(&g_table_mu);
    prune_expired_locked(now);

    int idx = find_file_locked(name);
    if (idx >= 0) {
        struct FileEntry *f = &g_files[idx];
        if (f->size != size || f->chunk_size != chunk_size || strcmp(f->hash, hash) != 0) {
            reply = "ERR conflict\n";
        } else {
            int found = 0;
            for (int k = 0; k < f->peer_cnt; k++) {
                if (f->peers[k].port == peer_port && strcmp(f->peers[k].ip, c->ip) == 0) {
                    f->peers[k].last_seen_ms = now;
                    found = 1;
                    break;
                }
            }
            if (!found) {
                if (f->peer_cnt >= MAX_PEERS_PER_FILE) {
                    reply = "ERR full\n";
                } else {
                    struct PeerEntry *pe = &f->peers[f->peer_cnt++];
                    snprintf(pe->ip, sizeof(pe->ip), "%s", c->ip);
                    pe->port = peer_port;
                    pe->last_seen_ms = now;
                }
            }
        }
    } else {
        int free_idx = -1;
        for (int i = 0; i < g_max_files; i++) {
            if (!g_files[i].used) {
                free_idx = i;
                break;
            }
        }
        if (free_idx < 0) {
            reply = "ERR full\n";
        } else {
            struct FileEntry *f = &g_files[free_idx];
            memset(f, 0, sizeof(*f));
            f->used = 1;
            snprintf(f->name, sizeof(f->name), "%s", name);
            f->size = size;
            f->chunk_size = chunk_size;
            snprintf(f->hash, sizeof(f->hash), "%s", hash);
            snprintf(f->peers[0].ip, sizeof(f->peers[0].ip), "%s", c->ip);
            f->peers[0].port = peer_port;
            f->peers[0].last_seen_ms = now;
            f->peer_cnt = 1;
        }
    }
    pthread_mutex_unlock(&g_table_mu);

    if (strcmp(reply, "OK\n") == 0) {
        log_msg("INFO", "ANNOUNCE %s (%llu B, chunk=%u) от %s:%u -> OK",
                name, (unsigned long long)size, chunk_size, c->ip, peer_port);
    } else {
        log_msg("ERROR", "ANNOUNCE %s от %s:%u -> %.*s",
                name, c->ip, peer_port, (int)strlen(reply) - 1, reply);
    }
    return send_text(c->fd, reply);
}

static int handle_get(const struct ClientCtx *c, int ntok, char *toks[]) {
    if (ntok != 2) {
        return send_text(c->fd, "ERR bad_args\n");
    }
    const char *name = toks[1];
    if (!is_valid_filename(name)) {
        log_msg("ERROR", "GET отклонён (некорректное имя) от %s:%u", c->ip, c->port);
        return send_text(c->fd, "ERR bad_name\n");
    }

    uint64_t size = 0;
    uint32_t chunk_size = DEFAULT_CHUNK_SIZE;
    char hash[HASH_HEX_LEN + 1] = {0};
    struct PeerEntry peers[MAX_PEERS_PER_FILE];
    int peer_cnt = 0;
    int found = 0;

    pthread_mutex_lock(&g_table_mu);
    prune_expired_locked(monotonic_ms());
    int idx = find_file_locked(name);
    if (idx >= 0 && g_files[idx].peer_cnt > 0) {
        const struct FileEntry *f = &g_files[idx];
        size = f->size;
        chunk_size = f->chunk_size;
        snprintf(hash, sizeof(hash), "%s", f->hash);
        peer_cnt = f->peer_cnt;
        memcpy(peers, f->peers, sizeof(struct PeerEntry) * (size_t)peer_cnt);
        found = 1;
    }
    pthread_mutex_unlock(&g_table_mu);

    if (!found) {
        log_msg("INFO", "GET %s от %s:%u -> NOFILE", name, c->ip, c->port);
        return send_text(c->fd, "NOFILE\n");
    }

    char line[MAX_LINE_LEN];
    snprintf(line, sizeof(line), "FILE %llu %s %d %u\n",
             (unsigned long long)size, hash, peer_cnt, chunk_size);
    if (send_text(c->fd, line) < 0) return -1;

    for (int i = 0; i < peer_cnt; i++) {
        snprintf(line, sizeof(line), "%s %u\n", peers[i].ip, peers[i].port);
        if (send_text(c->fd, line) < 0) return -1;
    }

    log_msg("INFO", "GET %s от %s:%u -> %d пир(ов)", name, c->ip, c->port, peer_cnt);
    return 0;
}

static int handle_list(const struct ClientCtx *c, int ntok) {
    if (ntok != 1) {
        return send_text(c->fd, "ERR bad_args\n");
    }

    struct ListSnap *snap = NULL;
    int cnt = 0;

    pthread_mutex_lock(&g_table_mu);
    prune_expired_locked(monotonic_ms());
    for (int i = 0; i < g_max_files; i++) {
        if (g_files[i].used && g_files[i].peer_cnt > 0) cnt++;
    }
    if (cnt > 0) {
        snap = (struct ListSnap *)calloc((size_t)cnt, sizeof(*snap));
        if (snap) {
            int w = 0;
            for (int i = 0; i < g_max_files && w < cnt; i++) {
                if (g_files[i].used && g_files[i].peer_cnt > 0) {
                    snprintf(snap[w].name, sizeof(snap[w].name), "%s", g_files[i].name);
                    snap[w].size = g_files[i].size;
                    snap[w].chunk_size = g_files[i].chunk_size;
                    snap[w].peer_cnt = g_files[i].peer_cnt;
                    w++;
                }
            }
        }
    }
    pthread_mutex_unlock(&g_table_mu);

    if (cnt > 0 && !snap) {
        return send_text(c->fd, "ERR oom\n");
    }

    char line[MAX_LINE_LEN];
    snprintf(line, sizeof(line), "FILES %d\n", cnt);
    int rc = send_text(c->fd, line);
    for (int i = 0; rc == 0 && i < cnt; i++) {
        snprintf(line, sizeof(line), "%s %llu %d %u\n",
                 snap[i].name, (unsigned long long)snap[i].size,
                 snap[i].peer_cnt, snap[i].chunk_size);
        rc = send_text(c->fd, line);
    }
    free(snap);

    log_msg("INFO", "LIST от %s:%u -> %d файл(ов)", c->ip, c->port, cnt);
    return rc;
}

static void remove_peer_from_file_locked(struct FileEntry *f, const char *ip, uint16_t port) {
    int w = 0;
    for (int k = 0; k < f->peer_cnt; k++) {
        if (f->peers[k].port == port && strcmp(f->peers[k].ip, ip) == 0) {
            continue;
        }
        if (w != k) f->peers[w] = f->peers[k];
        w++;
    }
    f->peer_cnt = w;
    if (f->peer_cnt == 0) {
        f->used = 0;
    }
}

static int handle_unregister(const struct ClientCtx *c, int ntok, char *toks[]) {
    if (ntok != 3) {
        return send_text(c->fd, "ERR bad_args\n");
    }
    const char *name = toks[1];
    uint16_t peer_port = 0;
    if (!is_valid_filename(name)) {
        return send_text(c->fd, "ERR bad_name\n");
    }
    if (parse_port(toks[2], &peer_port) < 0) {
        return send_text(c->fd, "ERR bad_port\n");
    }

    pthread_mutex_lock(&g_table_mu);
    int idx = find_file_locked(name);
    if (idx >= 0) {
        remove_peer_from_file_locked(&g_files[idx], c->ip, peer_port);
    }
    pthread_mutex_unlock(&g_table_mu);

    log_msg("INFO", "UNREGISTER %s от %s:%u", name, c->ip, peer_port);
    return send_text(c->fd, "OK\n");
}

static int handle_unregister_all(const struct ClientCtx *c, int ntok, char *toks[]) {
    if (ntok != 2) {
        return send_text(c->fd, "ERR bad_args\n");
    }
    uint16_t peer_port = 0;
    if (parse_port(toks[1], &peer_port) < 0) {
        return send_text(c->fd, "ERR bad_port\n");
    }

    pthread_mutex_lock(&g_table_mu);
    for (int i = 0; i < g_max_files; i++) {
        if (g_files[i].used) {
            remove_peer_from_file_locked(&g_files[i], c->ip, peer_port);
        }
    }
    pthread_mutex_unlock(&g_table_mu);

    log_msg("INFO", "UNREGISTER_ALL от %s:%u", c->ip, peer_port);
    return send_text(c->fd, "OK\n");
}

static int wait_client_readable(int fd) {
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

static void *client_thread(void *arg) {
    struct ClientCtx *c = (struct ClientCtx *)arg;
    char line[MAX_LINE_LEN];

    while (!g_stop) {
        int ready = wait_client_readable(c->fd);
        if (ready <= 0) break;

        int n = read_line(c->fd, line, sizeof(line));
        if (n == 0) break;
        if (n < 0) {
            if (errno == EMSGSIZE) {
                send_text(c->fd, "ERR line_too_long\n");
            }
            break;
        }

        char *toks[MAX_CMD_TOKENS];
        int ntok = split_tokens(line, toks, MAX_CMD_TOKENS);
        if (ntok <= 0) {
            if (send_text(c->fd, "ERR bad_request\n") < 0) break;
            continue;
        }

        int rc = 0;
        if (strcmp(toks[0], "ANNOUNCE") == 0) {
            rc = handle_announce(c, ntok, toks);
        } else if (strcmp(toks[0], "GET") == 0) {
            rc = handle_get(c, ntok, toks);
        } else if (strcmp(toks[0], "LIST") == 0) {
            rc = handle_list(c, ntok);
        } else if (strcmp(toks[0], "UNREGISTER") == 0) {
            rc = handle_unregister(c, ntok, toks);
        } else if (strcmp(toks[0], "UNREGISTER_ALL") == 0) {
            rc = handle_unregister_all(c, ntok, toks);
        } else {
            rc = send_text(c->fd, "ERR unknown\n");
        }
        if (rc < 0) break;
    }

    close(c->fd);
    free(c);

    pthread_mutex_lock(&g_client_mu);
    g_active_clients--;
    if (g_active_clients == 0) {
        pthread_cond_signal(&g_client_cv);
    }
    pthread_mutex_unlock(&g_client_mu);
    return NULL;
}

static void usage(const char *prog) {
    fprintf(stderr,
            "Использование: %s [-p порт] [-t ttl_сек] [-m макс_файлов] [-l лог_файл]\n",
            prog);
}

int main(int argc, char *argv[]) {
    uint16_t port = DEFAULT_TRACKER_PORT;
    uint32_t ttl_sec = DEFAULT_HEARTBEAT_S * 3U;
    uint32_t max_files = DEFAULT_MAX_FILES;
    const char *log_path = NULL;

    int opt;
    while ((opt = getopt(argc, argv, "p:t:m:l:h")) != -1) {
        switch (opt) {
            case 'p':
                if (parse_port(optarg, &port) < 0) {
                    fprintf(stderr, "Некорректный порт: %s\n", optarg);
                    return 1;
                }
                break;
            case 't':
                if (parse_u32(optarg, &ttl_sec) < 0 || ttl_sec == 0 || ttl_sec > 86400U) {
                    fprintf(stderr, "Некорректный TTL: %s\n", optarg);
                    return 1;
                }
                break;
            case 'm':
                if (parse_u32(optarg, &max_files) < 0 || max_files == 0 || max_files > MAX_FILES_LIMIT) {
                    fprintf(stderr, "Некорректный лимит файлов (1..%d): %s\n", MAX_FILES_LIMIT, optarg);
                    return 1;
                }
                break;
            case 'l':
                log_path = optarg;
                break;
            default:
                usage(argv[0]);
                return (opt == 'h') ? 0 : 1;
        }
    }

    if (optind < argc) {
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

    g_max_files = (int)max_files;
    g_ttl_ms = (int64_t)ttl_sec * 1000LL;
    g_files = (struct FileEntry *)calloc((size_t)g_max_files, sizeof(struct FileEntry));
    if (!g_files) {
        perror("calloc");
        log_close();
        return 1;
    }

    int srv = create_listen_socket(port, NULL);
    if (srv < 0) {
        log_msg("ERROR", "не удалось открыть порт %u: %s", port, strerror(errno));
        free(g_files);
        log_close();
        return 1;
    }

    log_msg("INFO", "трекер запущен на порту %u (лимит файлов=%d, TTL=%u с)",
            port, g_max_files, ttl_sec);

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

        pthread_mutex_lock(&g_client_mu);
        if (g_active_clients >= MAX_ACTIVE_CLIENTS) {
            pthread_mutex_unlock(&g_client_mu);
            send_text(fd, "ERR busy\n");
            close(fd);
            continue;
        }
        g_active_clients++;
        pthread_mutex_unlock(&g_client_mu);

        struct ClientCtx *c = (struct ClientCtx *)malloc(sizeof(*c));
        if (!c) {
            close(fd);
            pthread_mutex_lock(&g_client_mu);
            g_active_clients--;
            if (g_active_clients == 0) pthread_cond_signal(&g_client_cv);
            pthread_mutex_unlock(&g_client_mu);
            continue;
        }
        c->fd = fd;
        if (!inet_ntop(AF_INET, &peer.sin_addr, c->ip, sizeof(c->ip))) {
            snprintf(c->ip, sizeof(c->ip), "0.0.0.0");
        }
        c->port = ntohs(peer.sin_port);

        pthread_t tid;
        int rc = pthread_create(&tid, NULL, client_thread, c);
        if (rc != 0) {
            log_msg("ERROR", "pthread_create: %s", strerror(rc));
            close(fd);
            free(c);
            pthread_mutex_lock(&g_client_mu);
            g_active_clients--;
            if (g_active_clients == 0) pthread_cond_signal(&g_client_cv);
            pthread_mutex_unlock(&g_client_mu);
            continue;
        }
        pthread_detach(tid);
    }

    close(srv);

    pthread_mutex_lock(&g_client_mu);
    while (g_active_clients > 0) {
        pthread_cond_wait(&g_client_cv, &g_client_mu);
    }
    pthread_mutex_unlock(&g_client_mu);

    log_msg("INFO", "трекер остановлен");
    free(g_files);
    log_close();
    return 0;
}
