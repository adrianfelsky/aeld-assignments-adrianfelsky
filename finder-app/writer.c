#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <syslog.h>
#include <unistd.h>

int main(int argc, char *argv[]) {
    openlog(NULL, 0, LOG_USER);

    if (argc != 3) {
        syslog(LOG_ERR, "Invalid number of arguments: expected 2, got %d", argc - 1);
        fprintf(stderr, "Usage: %s <writefile> <writestr>\n", argv[0]);
        closelog();
        return 1;
    }

    const char *writefile = argv[1];
    const char *writestr = argv[2];

    syslog(LOG_DEBUG, "Writing %s to %s", writestr, writefile);

    int fd = open(writefile, O_WRONLY | O_CREAT | O_TRUNC, S_IRUSR | S_IWUSR | S_IRGRP | S_IROTH);
    if (fd == -1) {
        syslog(LOG_ERR, "Failed to open file %s: %s", writefile, strerror(errno));
        fprintf(stderr, "Error: Could not open file '%s': %s\n", writefile, strerror(errno));
        closelog();
        return 1;
    }

    size_t total_len = strlen(writestr);
    size_t bytes_written = 0;
    while (bytes_written < total_len) {
        ssize_t n = write(fd, writestr + bytes_written, total_len - bytes_written);
        if (n == -1) {
            if (errno == EINTR) {
                continue;
            }
            syslog(LOG_ERR, "Failed to write to file %s: %s", writefile, strerror(errno));
            fprintf(stderr, "Error: Could not write to file '%s': %s\n", writefile, strerror(errno));
            close(fd);
            closelog();
            return 1;
        }
        bytes_written += (size_t)n;
    }

    if (close(fd) == -1) {
        syslog(LOG_ERR, "Failed to close file %s: %s", writefile, strerror(errno));
        fprintf(stderr, "Error: Could not close file '%s': %s\n", writefile, strerror(errno));
        closelog();
        return 1;
    }

    closelog();
    return 0;
}
