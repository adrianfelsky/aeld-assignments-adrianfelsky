ifeq ($(origin CC), default)
    CC := $(CROSS_COMPILE)gcc
endif

CFLAGS ?= -Wall -Wextra -Werror -g
LDFLAGS ?= -pthread

TARGET := aesdsocket
SRCS := aesdsocket.c
OBJS := $(SRCS:.c=.o)

.PHONY: default all clean

default: all

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CC) $(CFLAGS) -o $@ $^ $(LDFLAGS)

%.o: %.c
	$(CC) $(CFLAGS) -pthread -c -o $@ $<

clean:
	rm -f $(TARGET) *.o
