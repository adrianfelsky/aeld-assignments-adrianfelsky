#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <syslog.h>
#include <unistd.h>

#define PORT "9000"
#define DATA_FILE "/var/tmp/aesdsocketdata"
#define BACKLOG 10
#define CHUNK_SIZE 4096

static volatile sig_atomic_t exit_requested = 0;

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
        ssize_t n = send(fd, buf + total_sent, len - total_sent, 0);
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
    int data_fd = open(DATA_FILE, O_CREAT | O_WRONLY | O_APPEND, 0644);
    if (data_fd < 0) {
        syslog(LOG_ERR, "open(%s) for append failed: %s", DATA_FILE, strerror(errno));
        return -1;
    }

    if (write_all(data_fd, packet, packet_len) < 0) {
        close(data_fd);
        return -1;
    }
    close(data_fd);

    data_fd = open(DATA_FILE, O_RDONLY);
    if (data_fd < 0) {
        syslog(LOG_ERR, "open(%s) for read failed: %s", DATA_FILE, strerror(errno));
        return -1;
    }

    char read_buf[CHUNK_SIZE];
    for (;;) {
        ssize_t n = read(data_fd, read_buf, sizeof(read_buf));
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            syslog(LOG_ERR, "read(%s) failed: %s", DATA_FILE, strerror(errno));
            close(data_fd);
            return -1;
        }
        if (n == 0) {
            break;
        }
        if (send_all(client_fd, read_buf, (size_t)n) < 0) {
            close(data_fd);
            return -1;
        }
    }

    close(data_fd);
    return 0;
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

        char client_ip[INET_ADDRSTRLEN];
        if (inet_ntop(AF_INET, &client_addr.sin_addr, client_ip, sizeof(client_ip)) == NULL) {
            strncpy(client_ip, "unknown", sizeof(client_ip));
            client_ip[sizeof(client_ip) - 1] = '\0';
        }

        syslog(LOG_INFO, "Accepted connection from %s", client_ip);

        handle_client(client_fd);

        close(client_fd);
        syslog(LOG_INFO, "Closed connection from %s", client_ip);
    }

    if (exit_requested) {
        syslog(LOG_INFO, "Caught signal, exiting");
    }

    close(server_fd);

    if (unlink(DATA_FILE) < 0 && errno != ENOENT) {
        syslog(LOG_ERR, "unlink(%s) failed: %s", DATA_FILE, strerror(errno));
    }

    closelog();
    return 0;
}
