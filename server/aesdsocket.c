#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/queue.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <syslog.h>
#include <time.h>
#include <unistd.h>

#define PORT "9000"
#define DATA_FILE "/var/tmp/aesdsocketdata"
#define BACKLOG 128
#define CHUNK_SIZE 4096
#define TIMESTAMP_INTERVAL_SEC 10

static volatile sig_atomic_t exit_requested = 0;

static pthread_mutex_t file_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t timer_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t timer_cond = PTHREAD_COND_INITIALIZER;

struct client_thread_node {
    pthread_t thread_id;
    int client_fd;
    char client_ip[INET_ADDRSTRLEN];
    atomic_bool complete;
    SLIST_ENTRY(client_thread_node) entries;
};

SLIST_HEAD(thread_list_head, client_thread_node);

static void signal_handler(int signo)
{
    (void)signo;
    exit_requested = 1;
}

static int setup_signals(void)
{
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = signal_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;

    if (sigaction(SIGINT, &sa, NULL) == -1) {
        syslog(LOG_ERR, "sigaction(SIGINT) failed: %s", strerror(errno));
        return -1;
    }
    if (sigaction(SIGTERM, &sa, NULL) == -1) {
        syslog(LOG_ERR, "sigaction(SIGTERM) failed: %s", strerror(errno));
        return -1;
    }
    if (signal(SIGPIPE, SIG_IGN) == SIG_ERR) {
        syslog(LOG_ERR, "signal(SIGPIPE, SIG_IGN) failed: %s", strerror(errno));
        return -1;
    }
    return 0;
}

static int daemonize(void)
{
    pid_t pid = fork();
    if (pid < 0) {
        syslog(LOG_ERR, "fork() failed: %s", strerror(errno));
        return -1;
    }
    if (pid > 0) {
        /* Parent exits cleanly */
        exit(EXIT_SUCCESS);
    }

    if (setsid() < 0) {
        syslog(LOG_ERR, "setsid() failed: %s", strerror(errno));
        return -1;
    }

    if (chdir("/") < 0) {
        syslog(LOG_ERR, "chdir(\"/\") failed: %s", strerror(errno));
        return -1;
    }

    int devnull = open("/dev/null", O_RDWR);
    if (devnull < 0) {
        syslog(LOG_ERR, "open(\"/dev/null\") failed: %s", strerror(errno));
        return -1;
    }

    if (dup2(devnull, STDIN_FILENO) < 0 ||
        dup2(devnull, STDOUT_FILENO) < 0 ||
        dup2(devnull, STDERR_FILENO) < 0) {
        syslog(LOG_ERR, "dup2() failed: %s", strerror(errno));
        close(devnull);
        return -1;
    }

    if (devnull > STDERR_FILENO) {
        close(devnull);
    }

    return 0;
}

static int write_all(int fd, const char *buf, size_t len)
{
    size_t total_written = 0;
    while (total_written < len) {
        ssize_t n = write(fd, buf + total_written, len - total_written);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            syslog(LOG_ERR, "write() failed: %s", strerror(errno));
            return -1;
        }
        total_written += (size_t)n;
    }
    return 0;
}

static int send_all(int fd, const char *buf, size_t len)
{
    size_t total_sent = 0;
    while (total_sent < len) {
        ssize_t n = send(fd, buf + total_sent, len - total_sent, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            syslog(LOG_ERR, "send() failed: %s", strerror(errno));
            return -1;
        }
        total_sent += (size_t)n;
    }
    return 0;
}

static int append_packet_and_send_file(int client_fd, const char *packet, size_t packet_len)
{
    if (pthread_mutex_lock(&file_mutex) != 0) {
        syslog(LOG_ERR, "pthread_mutex_lock(file_mutex) failed");
        return -1;
    }

    int data_fd = open(DATA_FILE, O_CREAT | O_WRONLY | O_APPEND, 0644);
    if (data_fd < 0) {
        syslog(LOG_ERR, "open(%s) for append failed: %s", DATA_FILE, strerror(errno));
        pthread_mutex_unlock(&file_mutex);
        return -1;
    }

    if (write_all(data_fd, packet, packet_len) < 0) {
        close(data_fd);
        pthread_mutex_unlock(&file_mutex);
        return -1;
    }
    close(data_fd);

    data_fd = open(DATA_FILE, O_RDONLY);
    pthread_mutex_unlock(&file_mutex);
    if (data_fd < 0) {
        syslog(LOG_ERR, "open(%s) for read failed: %s", DATA_FILE, strerror(errno));
        return -1;
    }

    char read_buf[CHUNK_SIZE];
    int status = 0;
    for (;;) {
        pthread_mutex_lock(&file_mutex);
        ssize_t n = read(data_fd, read_buf, sizeof(read_buf));
        pthread_mutex_unlock(&file_mutex);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            syslog(LOG_ERR, "read(%s) failed: %s", DATA_FILE, strerror(errno));
            status = -1;
            break;
        }
        if (n == 0) {
            break;
        }
        if (send_all(client_fd, read_buf, (size_t)n) < 0) {
            status = -1;
            break;
        }
    }

    close(data_fd);
    return status;
}

static void handle_client(int client_fd)
{
    char recv_buf[CHUNK_SIZE];
    char *packet_buf = NULL;
    size_t packet_len = 0;
    size_t packet_cap = 0;
    bool discard_packet = false;

    for (;;) {
        ssize_t n = recv(client_fd, recv_buf, sizeof(recv_buf), 0);
        if (n < 0) {
            if (errno == EINTR) {
                if (exit_requested) {
                    break;
                }
                continue;
            }
            syslog(LOG_ERR, "recv() failed: %s", strerror(errno));
            break;
        }
        if (n == 0) {
            break;
        }

        size_t offset = 0;
        while (offset < (size_t)n) {
            const char *chunk_start = recv_buf + offset;
            size_t remaining = (size_t)n - offset;
            const char *newline = memchr(chunk_start, '\n', remaining);
            size_t seg_len = newline ? (size_t)(newline - chunk_start) + 1 : remaining;

            if (!discard_packet) {
                if (packet_len + seg_len > packet_cap) {
                    size_t new_cap = packet_cap == 0 ? CHUNK_SIZE : packet_cap * 2;
                    while (new_cap < packet_len + seg_len) {
                        if (new_cap > (size_t)-1 / 2) {
                            new_cap = packet_len + seg_len;
                            break;
                        }
                        new_cap *= 2;
                    }
                    char *new_buf = realloc(packet_buf, new_cap);
                    if (new_buf == NULL) {
                        syslog(LOG_ERR, "realloc() failed for size %zu; discarding packet", new_cap);
                        free(packet_buf);
                        packet_buf = NULL;
                        packet_len = 0;
                        packet_cap = 0;
                        discard_packet = true;
                    } else {
                        packet_buf = new_buf;
                        packet_cap = new_cap;
                    }
                }
            }

            if (!discard_packet) {
                memcpy(packet_buf + packet_len, chunk_start, seg_len);
                packet_len += seg_len;
            }

            if (newline != NULL) {
                if (!discard_packet) {
                    if (append_packet_and_send_file(client_fd, packet_buf, packet_len) < 0) {
                        free(packet_buf);
                        return;
                    }
                    packet_len = 0;
                } else {
                    discard_packet = false;
                }
            }

            offset += seg_len;
        }
    }

    free(packet_buf);
}

static void *client_thread_func(void *arg)
{
    struct client_thread_node *node = (struct client_thread_node *)arg;

    syslog(LOG_INFO, "Accepted connection from %s", node->client_ip);

    handle_client(node->client_fd);

    close(node->client_fd);
    syslog(LOG_INFO, "Closed connection from %s", node->client_ip);

    atomic_store(&node->complete, true);
    return NULL;
}

static void *timestamp_thread_func(void *arg)
{
    (void)arg;
    struct timespec next_tick;
    clock_gettime(CLOCK_REALTIME, &next_tick);

    while (!exit_requested) {
        next_tick.tv_sec += TIMESTAMP_INTERVAL_SEC;

        pthread_mutex_lock(&timer_mutex);
        while (!exit_requested) {
            int rc = pthread_cond_timedwait(&timer_cond, &timer_mutex, &next_tick);
            if (rc == ETIMEDOUT) {
                break;
            }
        }
        pthread_mutex_unlock(&timer_mutex);

        if (exit_requested) {
            break;
        }

        time_t now = time(NULL);
        struct tm tm_now;
        if (localtime_r(&now, &tm_now) == NULL) {
            syslog(LOG_ERR, "localtime_r() failed");
            continue;
        }

        char time_str[64];
        size_t len = strftime(time_str, sizeof(time_str), "%a, %d %b %Y %T %z", &tm_now);
        if (len == 0) {
            syslog(LOG_ERR, "strftime() failed");
            continue;
        }

        char ts_line[128];
        int line_len = snprintf(ts_line, sizeof(ts_line), "timestamp:%s\n", time_str);
        if (line_len <= 0 || (size_t)line_len >= sizeof(ts_line)) {
            syslog(LOG_ERR, "snprintf() for timestamp failed");
            continue;
        }

        pthread_mutex_lock(&file_mutex);
        int data_fd = open(DATA_FILE, O_CREAT | O_WRONLY | O_APPEND, 0644);
        if (data_fd >= 0) {
            write_all(data_fd, ts_line, (size_t)line_len);
            close(data_fd);
        } else {
            syslog(LOG_ERR, "open(%s) for timestamp failed: %s", DATA_FILE, strerror(errno));
        }
        pthread_mutex_unlock(&file_mutex);
    }

    return NULL;
}

static void join_completed_threads(struct thread_list_head *head, bool wait_all)
{
    struct client_thread_node *node = SLIST_FIRST(head);
    struct client_thread_node *prev = NULL;

    while (node != NULL) {
        struct client_thread_node *next = SLIST_NEXT(node, entries);
        if (wait_all || atomic_load(&node->complete)) {
            pthread_join(node->thread_id, NULL);
            if (prev == NULL) {
                SLIST_REMOVE_HEAD(head, entries);
            } else {
                SLIST_NEXT(prev, entries) = next;
            }
            free(node);
        } else {
            prev = node;
        }
        node = next;
    }
}

int main(int argc, char *argv[])
{
    bool daemon_mode = false;
    int opt;

    while ((opt = getopt(argc, argv, "d")) != -1) {
        switch (opt) {
        case 'd':
            daemon_mode = true;
            break;
        default:
            fprintf(stderr, "Usage: %s [-d]\n", argv[0]);
            return -1;
        }
    }

    openlog("aesdsocket", LOG_PID, LOG_USER);

    if (setup_signals() < 0) {
        closelog();
        return -1;
    }

    struct addrinfo hints;
    struct addrinfo *res = NULL;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;

    int rc = getaddrinfo(NULL, PORT, &hints, &res);
    if (rc != 0) {
        syslog(LOG_ERR, "getaddrinfo() failed: %s", gai_strerror(rc));
        closelog();
        return -1;
    }

    int server_fd = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
    if (server_fd < 0) {
        syslog(LOG_ERR, "socket() failed: %s", strerror(errno));
        freeaddrinfo(res);
        closelog();
        return -1;
    }

    int optval = 1;
    if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &optval, sizeof(optval)) < 0) {
        syslog(LOG_ERR, "setsockopt(SO_REUSEADDR) failed: %s", strerror(errno));
        close(server_fd);
        freeaddrinfo(res);
        closelog();
        return -1;
    }

    if (bind(server_fd, res->ai_addr, res->ai_addrlen) < 0) {
        syslog(LOG_ERR, "bind() failed: %s", strerror(errno));
        close(server_fd);
        freeaddrinfo(res);
        closelog();
        return -1;
    }

    freeaddrinfo(res);

    if (listen(server_fd, BACKLOG) < 0) {
        syslog(LOG_ERR, "listen() failed: %s", strerror(errno));
        close(server_fd);
        closelog();
        return -1;
    }

    if (daemon_mode) {
        if (daemonize() < 0) {
            close(server_fd);
            closelog();
            return -1;
        }
    }

    pthread_t timer_thread;
    bool timer_started = false;
    if (pthread_create(&timer_thread, NULL, timestamp_thread_func, NULL) != 0) {
        syslog(LOG_ERR, "pthread_create(timestamp_thread) failed");
        close(server_fd);
        closelog();
        return -1;
    }
    timer_started = true;

    struct thread_list_head thread_head;
    SLIST_INIT(&thread_head);

    while (!exit_requested) {
        struct sockaddr_in client_addr;
        socklen_t client_addr_len = sizeof(client_addr);

        int client_fd = accept(server_fd, (struct sockaddr *)&client_addr, &client_addr_len);
        if (client_fd < 0) {
            if (errno == EINTR && exit_requested) {
                break;
            }
            syslog(LOG_ERR, "accept() failed: %s", strerror(errno));
            continue;
        }

        struct client_thread_node *node = calloc(1, sizeof(*node));
        if (node == NULL) {
            syslog(LOG_ERR, "calloc() failed for client_thread_node");
            close(client_fd);
            continue;
        }

        node->client_fd = client_fd;
        atomic_init(&node->complete, false);
        if (inet_ntop(AF_INET, &client_addr.sin_addr, node->client_ip, sizeof(node->client_ip)) == NULL) {
            strncpy(node->client_ip, "unknown", sizeof(node->client_ip));
            node->client_ip[sizeof(node->client_ip) - 1] = '\0';
        }

        if (pthread_create(&node->thread_id, NULL, client_thread_func, node) != 0) {
            syslog(LOG_ERR, "pthread_create(client_thread) failed");
            close(client_fd);
            free(node);
            continue;
        }

        SLIST_INSERT_HEAD(&thread_head, node, entries);
        join_completed_threads(&thread_head, false);
    }

    if (exit_requested) {
        syslog(LOG_INFO, "Caught signal, exiting");
    }

    close(server_fd);

    if (timer_started) {
        pthread_mutex_lock(&timer_mutex);
        pthread_cond_signal(&timer_cond);
        pthread_mutex_unlock(&timer_mutex);
        pthread_join(timer_thread, NULL);
    }

    join_completed_threads(&thread_head, true);

    if (unlink(DATA_FILE) < 0 && errno != ENOENT) {
        syslog(LOG_ERR, "unlink(%s) failed: %s", DATA_FILE, strerror(errno));
    }

    pthread_mutex_destroy(&file_mutex);
    pthread_mutex_destroy(&timer_mutex);
    pthread_cond_destroy(&timer_cond);

    closelog();
    return 0;
}
