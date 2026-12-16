ifeq ($(origin CC), default)
    CC := $(CROSS_COMPILE)gcc
endif

CFLAGS ?= -Wall -Wextra -Werror -g

TARGET := aesdsocket
SRCS := aesdsocket.c
OBJS := $(SRCS:.c=.o)

.PHONY: default all clean

default: all

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CC) $(CFLAGS) -o $@ $^

%.o: %.c
	$(CC) $(CFLAGS) -c -o $@ $<

clean:
	rm -f $(TARGET) *.o
