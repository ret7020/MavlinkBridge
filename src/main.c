#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <termios.h>
#include <unistd.h>

#include "mavlink.h"

#define RB_SIZE (1u << 20) // 1 MiB (must be power of 2)

struct ring {
    uint8_t buf[RB_SIZE];
    size_t head;
    size_t tail;
};

static inline size_t rb_used(const struct ring *r) { return (r->head - r->tail) & (RB_SIZE - 1); }
static inline size_t rb_free(const struct ring *r) { return (RB_SIZE - 1) - rb_used(r); }

static inline size_t rb_contig_write(const struct ring *r) {
    size_t h = r->head, t = r->tail;
    if (h >= t) return (RB_SIZE - h) - (t == 0 ? 1 : 0);
    return (t - h) - 1;
}

static inline size_t rb_contig_read(const struct ring *r) {
    size_t h = r->head, t = r->tail;
    if (h >= t) return h - t;
    return RB_SIZE - t;
}

static inline void rb_advance_head(struct ring *r, size_t n) { r->head = (r->head + n) & (RB_SIZE - 1); }
static inline void rb_advance_tail(struct ring *r, size_t n) { r->tail = (r->tail + n) & (RB_SIZE - 1); }

static speed_t baud_to_speed(int baud) {
    switch (baud) {
        case 57600: return B57600;
        case 115200: return B115200;
        case 230400: return B230400;
        case 460800: return B460800;
        case 500000: return B500000;
        case 921600: return B921600;
        default: return 0;
    }
}

static int serial_open_raw(const char *dev, int baud) {
    int fd = open(dev, O_RDWR | O_NOCTTY | O_NONBLOCK | O_CLOEXEC);
    if (fd < 0) return -1;

    struct termios tio;
    if (tcgetattr(fd, &tio) < 0) { close(fd); return -1; }

    cfmakeraw(&tio);
    tio.c_cflag |= (CLOCAL | CREAD);
    tio.c_cflag &= ~CRTSCTS;
    tio.c_cc[VMIN] = 0;
    tio.c_cc[VTIME] = 0;

    speed_t sp = baud_to_speed(baud);
    if (!sp) { close(fd); errno = EINVAL; return -1; }

    cfsetispeed(&tio, sp);
    cfsetospeed(&tio, sp);

    if (tcsetattr(fd, TCSANOW, &tio) < 0) { close(fd); return -1; }
    tcflush(fd, TCIFLUSH);

    return fd;
}

static int udp_make_socket(uint16_t bind_port) {
    int s = socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (s < 0) return -1;

    int one = 1;
    setsockopt(s, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

    int rcv = 1 << 20, snd = 1 << 20;
    setsockopt(s, SOL_SOCKET, SO_RCVBUF, &rcv, sizeof(rcv));
    setsockopt(s, SOL_SOCKET, SO_SNDBUF, &snd, sizeof(snd));

    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(bind_port);

    if (bind(s, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(s);
        return -1;
    }

    return s;
}

static int udp_connect_peer(int s, const char *ip, uint16_t port) {
    struct sockaddr_in peer = {0};
    peer.sin_family = AF_INET;
    peer.sin_port = htons(port);
    if (inet_pton(AF_INET, ip, &peer.sin_addr) != 1) { errno = EINVAL; return -1; }
    return connect(s, (struct sockaddr *)&peer, sizeof(peer));
}

static void set_epoll(int ep, int fd, uint32_t events) {
    struct epoll_event ev = {0};
    ev.events = events;
    ev.data.fd = fd;
    if (epoll_ctl(ep, EPOLL_CTL_ADD, fd, &ev) < 0) {
        perror("epoll_ctl");
        exit(1);
    }
}

static void epoll_mod(int ep, int fd, uint32_t events) {
    struct epoll_event ev = {0};
    ev.events = events;
    ev.data.fd = fd;
    if (epoll_ctl(ep, EPOLL_CTL_MOD, fd, &ev) < 0) {
        perror("epoll_ctl mod");
        exit(1);
    }
}

static ssize_t rb_write_from_fd(int fd, struct ring *rb) {
    size_t free = rb_free(rb);
    if (free == 0) return 0;

    size_t w = rb_contig_write(rb);
    if (w > free) w = free;
    if (w == 0) return 0;

    ssize_t rd = read(fd, &rb->buf[rb->head], w);
    if (rd > 0) rb_advance_head(rb, (size_t)rd);
    return rd;
}

static ssize_t rb_flush_to_fd(int fd, struct ring *rb) {
    size_t used = rb_used(rb);
    if (used == 0) return 0;

    size_t r = rb_contig_read(rb);
    if (r > used) r = used;
    if (r == 0) return 0;

    ssize_t wr = write(fd, &rb->buf[rb->tail], r);
    if (wr > 0) rb_advance_tail(rb, (size_t)wr);
    return wr;
}

int main(int argc, char **argv) {
    if (argc < 5) {
        fprintf(stderr, "Usage: %s /dev/ttyUSB0 115200 <QGC_IP> <bind_udp_port>\n", argv[0]);
        fprintf(stderr, "Example: %s /dev/ttyUSB0 115200 192.168.1.10 14555\n", argv[0]);
        return 2;
    }

    const char *dev = argv[1];
    int baud = atoi(argv[2]);
    const char *qgc_ip = argv[3];
    uint16_t bind_port = (uint16_t)atoi(argv[4]);

    int uart = serial_open_raw(dev, baud);
    if (uart < 0) { perror("serial_open_raw"); return 1; }

    int udp = udp_make_socket(bind_port);
    if (udp < 0) { perror("udp_make_socket"); return 1; }

    if (udp_connect_peer(udp, qgc_ip, 14550) < 0) { perror("udp_connect_peer"); return 1; }

    int ep = epoll_create1(EPOLL_CLOEXEC);
    if (ep < 0) { perror("epoll_create1"); return 1; }

    uint32_t common = EPOLLET | EPOLLERR | EPOLLHUP;
    set_epoll(ep, uart, EPOLLIN | common);
    set_epoll(ep, udp,  EPOLLIN | common);

    struct ring uart_tx = {0};

    mavlink_status_t st = {0};
    mavlink_message_t msg;

    struct epoll_event evs[8];

    for (;;) {
        int n = epoll_wait(ep, evs, 8, -1);
        if (n < 0) {
            if (errno == EINTR) continue;
            perror("epoll_wait");
            break;
        }

        for (int i = 0; i < n; i++) {
            int fd = evs[i].data.fd;
            uint32_t e = evs[i].events;

            if (fd == udp && (e & EPOLLERR)) {
                int soerr = 0;
                socklen_t slen = sizeof(soerr);
                getsockopt(udp, SOL_SOCKET, SO_ERROR, &soerr, &slen);
                // Common: ECONNREFUSED when QGC isn't listening yet. Ignore
                continue;
            }

            if (fd == uart) {
                if (e & EPOLLIN) {
                    uint8_t buf[8192];
                    for (;;) {
                        ssize_t rd = read(uart, buf, sizeof(buf));
                        if (rd > 0) {
                            for (ssize_t k = 0; k < rd; k++) {
                                if (mavlink_parse_char(MAVLINK_COMM_0, buf[k], &msg, &st)) {
                                    uint8_t frame[MAVLINK_MAX_PACKET_LEN];
                                    uint16_t len = mavlink_msg_to_send_buffer(frame, &msg);
                                    (void)send(udp, frame, len, 0);
                                }
                            }
                        } else if (rd == 0) {
                            break;
                        } else {
                            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                            perror("uart read");
                            return 1;
                        }
                    }
                }
                if (e & EPOLLOUT) {
                    for (;;) {
                        ssize_t wr = rb_flush_to_fd(uart, &uart_tx);
                        if (wr > 0) continue;
                        if (wr == 0) break;
                        if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                        perror("uart write");
                        return 1;
                    }
                    if (rb_used(&uart_tx) == 0) epoll_mod(ep, uart, EPOLLIN | common);
                }
            } else if (fd == udp) {
                if (e & EPOLLIN) {
                    uint8_t pkt[2048];
                    for (;;) {
                        ssize_t rd = recv(udp, pkt, sizeof(pkt), 0);
                        if (rd > 0) {
                            // Buffer UDP->UART bytes; flush later via EPOLLOUT.
                            size_t free = rb_free(&uart_tx);
                            if ((size_t)rd > free) {
                                // Drop if UART can't keep up (or implement backpressure)
                                continue;
                            }
                            size_t w = rb_contig_write(&uart_tx);
                            size_t n1 = (size_t)rd < w ? (size_t)rd : w;
                            memcpy(&uart_tx.buf[uart_tx.head], pkt, n1);
                            rb_advance_head(&uart_tx, n1);
                            if (n1 < (size_t)rd) {
                                size_t n2 = (size_t)rd - n1;
                                memcpy(&uart_tx.buf[uart_tx.head], pkt + n1, n2);
                                rb_advance_head(&uart_tx, n2);
                            }
                            epoll_mod(ep, uart, EPOLLIN | EPOLLOUT | common);
                        } else if (rd == 0) {
                            break;
                        } else {
                            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                            perror("udp recv");
                            return 1;
                        }
                    }
                }
            }
        }
    }

    close(ep);
    close(udp);
    close(uart);
    return 0;
}
