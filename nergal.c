// ============================================================================
//  NERGAL 2.8 — Load, stress and latency tester for Ereshkigal
//
//  Build:  gcc -O2 -Wall -Wextra -Werror -pthread -o nergal nergal.c -lm
//
//  Changelog 2.7 -> 2.8
//  --------------------
//  * FIX: In open-loop mode, w_fail used to push the connection straight
//         back onto the free list. That turned a connect() failure into an
//         infinite "pop, connect, fail, push" loop that starved the main
//         loop and prevented the ramp from making progress (0 req/s with
//         --ramp and a slow server). Failed connections now go through the
//         same bounded C_RETRY / backoff path as in closed-loop mode, so
//         the main loop keeps running, the ramp advances, and a
//         persistently failing connection is released after MAX_RETRIES.
//  * All 2.0-2.7 fixes are preserved.
//
//  Design summary
//  --------------
//  * One epoll instance and one HTTP/1.1 parser per worker thread.
//  * Closed-loop: each connection issues the next request as soon as the
//    previous response completes.
//  * Open-loop: requests are scheduled at a fixed rate; latency is measured
//    from the intended send time so server stalls are visible in the tail.
//  * Timeouts and overruns are recorded as censored samples and reported
//    with a ">=" prefix.
//  * The report ends with a verdict (VALID, STALL, CLIENT-BOUND, ERRORS,
//    NET-SHAPED, PORT-EXHAUSTION, RSS-GROWING) so the user knows whether
//    the numbers can be trusted.
//
//  Retry policy
//  ------------
//  * Connect failures (E_CONNECT, E_REFUSED, E_PORTS, E_FD) enter C_RETRY
//    with BACKOFF_NS (50 ms) and are re-armed by the sweep. After
//    MAX_RETRIES (3) consecutive failures the connection is released back
//    to the free list with its retry counter reset, so a healthy server
//    can pick it up again. This is applied identically to closed-loop and
//    open-loop modes: the main loop must never be starved by a
//    connect-fail-free loop.
//  * All other failures (reset, eof, parse, write) either retry immediately
//    (closed-loop) or return the connection to the free list (open-loop).
// ============================================================================
#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <stdint.h>
#include <inttypes.h>
#include <stdbool.h>
#include <stddef.h>
#include <unistd.h>
#include <errno.h>
#include <ctype.h>
#include <math.h>
#include <time.h>
#include <signal.h>
#include <getopt.h>
#include <fcntl.h>
#include <dirent.h>
#include <pthread.h>
#include <sched.h>
#include <poll.h>
#include <netdb.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/epoll.h>
#include <sys/ioctl.h>
#include <sys/resource.h>
#include <net/if.h>
#include <linux/ethtool.h>
#include <linux/sockios.h>

#define VERSION           "2.8.0"
#define MAX_CONNECTIONS   1000000
#define MAX_THREADS       256
#define MAX_EVENTS        1024
#define RBUF_SIZE         65536
#define SWEEP_NS          10000000ULL
#define WHEEL_BITS        9
#define WHEEL_SLOTS       (1u << WHEEL_BITS)
#define WHEEL_MASK        (WHEEL_SLOTS - 1)
#define WHEEL_SPAN_NS     (SWEEP_NS * (uint64_t)WHEEL_SLOTS)
#define BACKOFF_NS        50000000ULL
#define MAX_RETRIES       3
#define MAX_SKIP_BATCH    1000
#define OPEN_LOOP_MAXLAG_NS 100000000ULL   // 100 ms
#define STALL_FACTOR      0.25
#define MAX_BIND_IPS      64
#define MAX_WATCH_PIDS    16
#define RSS_SLOPE_WINDOW  10
#define HOST_MAX          300
#define HOST_HDR_MAX      340
#define PROC_PATH_MAX     320
#define IFNAME_LINE_MAX   1024

#ifndef IP_BIND_ADDRESS_NO_PORT
#define IP_BIND_ADDRESS_NO_PORT 24
#endif
#ifndef IPV6_BIND_ADDRESS_NO_PORT
#define IPV6_BIND_ADDRESS_NO_PORT 22
#endif

// ============================================================================
// 1. Signal flags and small utilities
// ============================================================================
static volatile int g_stop    = 0;   // end of the current round
static volatile int g_abort   = 0;   // Ctrl+C / Ctrl+backslash
static uint64_t     g_measure_start = 0;

static inline uint64_t now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

// Sleep until an absolute CLOCK_MONOTONIC deadline. Returns 0 on success,
// -1 if interrupted by a signal we do not care about, -2 if the process
// must stop (g_abort or g_stop).
static int sleep_until(uint64_t t) {
    struct timespec ts = { (time_t)(t / 1000000000ULL), (long)(t % 1000000000ULL) };
    int r = clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, NULL);
    if (r == EINTR) return (g_abort || g_stop) ? -2 : -1;
    if (g_abort || g_stop) return -2;
    return 0;
}

// Cross-thread counters. Every mutation goes through an atomic RMW so that
// a stray second writer cannot lose updates. Reads use a relaxed load; a
// stale value is fine for the sampler, a torn value is not.
#define CNT_ADD(x, n) __atomic_fetch_add(&(x), (uint64_t)(n), __ATOMIC_RELAXED)
#define CNT_SUB(x, n) __atomic_fetch_sub(&(x), (uint64_t)(n), __ATOMIC_RELAXED)
#define CNT_GET(x)    __atomic_load_n(&(x), __ATOMIC_RELAXED)
#define CNT_SETMAX(x, v) do { uint64_t _v = (v); uint64_t _cur = CNT_GET(x); \
                              while (_v > _cur && !__atomic_compare_exchange_n(&(x), &_cur, _v, 0, \
                                       __ATOMIC_RELAXED, __ATOMIC_RELAXED)) {} } while (0)

static void on_sigint(int s) { (void)s; g_abort = 1; g_stop = 1; }

// Rotating formatter so several calls inside one printf() are independent.
static const char* fmt_int(unsigned long long v) {
    static char bufs[8][40];
    static int  idx = 0;
    char* out = bufs[idx++ & 7];
    char  tmp[40];
    snprintf(tmp, sizeof(tmp), "%llu", v);
    int len = (int)strlen(tmp), o = 0;
    for (int i = 0; i < len; i++) {
        if (i && (len - i) % 3 == 0) out[o++] = ',';
        out[o++] = tmp[i];
    }
    out[o] = 0;
    return out;
}

static int parse_time_sec(const char* s, double* out) {
    char* e;
    double v = strtod(s, &e);
    if (e == s || v < 0) return -1;
    if (!*e || !strcmp(e, "s")) *out = v;
    else if (!strcmp(e, "ms")) *out = v / 1000.0;
    else if (!strcmp(e, "m"))  *out = v * 60.0;
    else if (!strcmp(e, "h"))  *out = v * 3600.0;
    else return -1;
    return 0;
}

static int split_csv(const char* s, const char** out, int cap) {
    int n = 0;
    if (!s || !*s) return 0;
    while (*s && n < cap) {
        out[n++] = s;
        const char* comma = strchr(s, ',');
        if (!comma) break;
        s = comma + 1;
    }
    return n;
}

// ============================================================================
// 2. Histogram — log-linear, 1024 sub-buckets per power of two (<=0.2% error),
//    unit: microseconds, range up to 2^36 us (~19 h). Merge is an array sum.
// ============================================================================
#define H_SUB_BITS  10
#define H_SUB_COUNT (1 << H_SUB_BITS)
#define H_SUB_HALF  (H_SUB_COUNT / 2)
#define H_MAX_SHIFT 26
#define H_COUNTS    (H_SUB_COUNT + H_MAX_SHIFT * H_SUB_HALF)
#define H_MAX_VAL   ((1ULL << 36) - 1)

typedef struct {
    uint64_t total, sum, min, max;
    uint64_t counts[H_COUNTS];
} Hist;

static Hist* hist_new(void) {
    Hist* h = calloc(1, sizeof(Hist));
    if (!h) { perror("calloc"); exit(1); }
    h->min = UINT64_MAX;
    return h;
}
static inline int hist_idx(uint64_t v) {
    if (v < H_SUB_COUNT) return (int)v;
    int shift = (63 - __builtin_clzll(v)) - (H_SUB_BITS - 1);
    return H_SUB_COUNT + (shift - 1) * H_SUB_HALF + (int)((v >> shift) - H_SUB_HALF);
}
static inline uint64_t hist_hi(int idx) {
    if (idx < H_SUB_COUNT) return (uint64_t)idx;
    int k = idx - H_SUB_COUNT;
    int shift = k / H_SUB_HALF + 1;
    uint64_t sub = (uint64_t)(k % H_SUB_HALF + H_SUB_HALF);
    return ((sub + 1) << shift) - 1;
}
static inline void hist_record(Hist* h, uint64_t v) {
    if (v > H_MAX_VAL) v = H_MAX_VAL;
    h->counts[hist_idx(v)]++;
    h->total++;
    h->sum += v;
    if (v < h->min) h->min = v;
    if (v > h->max) h->max = v;
}
static void hist_merge(Hist* d, const Hist* s) {
    for (int i = 0; i < H_COUNTS; i++) d->counts[i] += s->counts[i];
    d->total += s->total;
    d->sum   += s->sum;
    if (s->min < d->min) d->min = s->min;
    if (s->max > d->max) d->max = s->max;
}
static uint64_t hist_pct(const Hist* h, double p) {
    if (!h->total) return 0;
    uint64_t target = (uint64_t)ceil(p / 100.0 * (double)h->total);
    if (target < 1) target = 1;
    if (target > h->total) target = h->total;
    uint64_t cum = 0;
    for (int i = 0; i < H_COUNTS; i++) {
        cum += h->counts[i];
        if (cum >= target) {
            uint64_t v = hist_hi(i);
            if (v > h->max) v = h->max;
            if (v < h->min) v = h->min;
            return v;
        }
    }
    return h->max;
}
static double hist_mean(const Hist* h) { return h->total ? (double)h->sum / (double)h->total : 0; }
static double hist_stdev(const Hist* h) {
    if (h->total < 2) return 0;
    double m = hist_mean(h), acc = 0;
    for (int i = 0; i < H_COUNTS; i++) {
        if (!h->counts[i]) continue;
        uint64_t lo = i ? hist_hi(i - 1) + 1 : 0, hi = hist_hi(i);
        double mid = ((double)lo + (double)hi) / 2.0;
        acc += (double)h->counts[i] * (mid - m) * (mid - m);
    }
    return sqrt(acc / (double)h->total);
}
static bool pct_censored(uint64_t censored, uint64_t total, double p) {
    return censored > 0 && total > 0 && (double)censored / (double)total > (1.0 - p / 100.0);
}

// ============================================================================
// 3. Configuration
// ============================================================================
typedef struct {
    char method[16];
    char path[1536];
    int  weight;
    int  is_head;
} Target;

typedef struct {
    char   url[1024];
    char   host[HOST_MAX];
    int    port;
    char   host_hdr[HOST_HDR_MAX];
    int    custom_host, custom_ua;
    struct sockaddr_storage addr;
    socklen_t addrlen;
    int    family;
    char   ipstr[80];
    int    is_loopback;

    Target*  targets;
    int      ntargets;
    uint64_t total_weight;
    char**   headers;
    int      nheaders;
    char*    body;
    size_t   body_len;
    size_t   max_req_len;

    int    threads, conns;
    double duration, warmup, warmup_max, warmup_stable;
    double warmup_rss_tol;
    double warmup_rps_tol;
    double ramp, timeout, rate, miss_ratio;
    int    keepalive, quiet, preflight, rounds;
    double round_pause;
    int    warmup_auto;
    double rss_leak_threshold;

    int    pin;
    int    cpu_list[CPU_SETSIZE];
    int    ncpus;
    int    cpus_explicit;

    struct sockaddr_storage bind_addrs[MAX_BIND_IPS];
    socklen_t bind_lens[MAX_BIND_IPS];
    int       nbind;

    pid_t  watch_pids[MAX_WATCH_PIDS];
    int    nwatch;
    char   watch_name[64];
    char   net_iface[IFNAMSIZ];

    const char *json_path, *csv_path, *hgrm_path;
    double max_error_pct;
    int    fail_on_errors;
    char   fail_flags[160];
    int    has_fail_flags;
} Config;

static Config cfg;

// ============================================================================
// 4. Request building
// ============================================================================
static size_t build_request(char* out, size_t cap, const Target* t, uint64_t bust) {
    size_t n = 0;
    int w;
    if (bust)
        w = snprintf(out, cap, "%s %s%s_nergal=%" PRIx64 " HTTP/1.1\r\n",
                     t->method, t->path, strchr(t->path, '?') ? "&" : "?", bust);
    else
        w = snprintf(out, cap, "%s %s HTTP/1.1\r\n", t->method, t->path);
    if (w < 0) return 0;
    n += (size_t)w;
    if (!cfg.custom_host) n += (size_t)snprintf(out + n, cap - n, "Host: %s\r\n", cfg.host_hdr);
    if (!cfg.custom_ua)   n += (size_t)snprintf(out + n, cap - n, "User-Agent: Nergal/" VERSION "\r\n");
    if (!cfg.keepalive)   n += (size_t)snprintf(out + n, cap - n, "Connection: close\r\n");
    for (int i = 0; i < cfg.nheaders; i++) n += (size_t)snprintf(out + n, cap - n, "%s\r\n", cfg.headers[i]);
    if (!t->is_head &&
        (cfg.body_len || !strcmp(t->method, "POST") || !strcmp(t->method, "PUT") || !strcmp(t->method, "PATCH")))
        n += (size_t)snprintf(out + n, cap - n, "Content-Length: %zu\r\n", cfg.body_len);
    n += (size_t)snprintf(out + n, cap - n, "\r\n");
    if (cfg.body_len && !t->is_head && n + cfg.body_len <= cap) {
        memcpy(out + n, cfg.body, cfg.body_len);
        n += cfg.body_len;
    }
    return n;
}

// ============================================================================
// 5. HTTP/1.1 response parser (streaming, allocation-free)
// ============================================================================
enum { P_STATUS, P_HEADERS, P_BODY_LEN, P_BODY_EOF, P_CHUNK_SIZE, P_CHUNK_DATA,
       P_CHUNK_CRLF, P_TRAILER, P_DONE, P_ERROR };

enum { C_FREE = 0, C_CONNECTING, C_SENDING, C_RECV, C_IDLE, C_RETRY };

typedef struct TwNode {
    struct Conn* next;
    struct Conn* prev;
    int          linked;
} TwNode;

typedef struct Conn {
    int      fd;
    uint8_t  state, want_req, reused, got_first_byte;
    uint8_t  ps, chunked, conn_close, head_resp, extra;
    uint8_t  retries;
    uint16_t status;
    uint16_t line_len;
    int64_t  clen, remain;
    uint64_t resp_bytes;
    uint64_t t_intended, t_start, t_conn_start, t_sent, t_deadline;
    char*    pend;
    uint32_t pend_len, pend_off;
    uint32_t reqs;
    struct Conn* next_free;
    TwNode   tw;
    char     line[160];
} Conn;

static void parse_reset(Conn* c, int is_head) {
    c->ps = P_STATUS; c->line_len = 0; c->status = 0; c->clen = -1; c->remain = 0;
    c->chunked = 0; c->conn_close = 0; c->extra = 0; c->resp_bytes = 0; c->head_resp = (uint8_t)is_head;
}

static void parse_line(Conn* c) {
    char* l = c->line;
    size_t n = c->line_len;
    l[n] = 0;
    while (n && l[n - 1] == '\r') l[--n] = 0;
    switch (c->ps) {
    case P_STATUS:
        if (n < 12 || strncmp(l, "HTTP/1.", 7) != 0) { c->ps = P_ERROR; return; }
        c->status     = (uint16_t)atoi(l + 9);
        c->conn_close = (l[7] == '0');
        c->clen       = -1;
        c->chunked    = 0;
        c->ps         = P_HEADERS;
        return;
    case P_HEADERS:
        if (n == 0) {
            if (c->status < 200 && c->status != 101) { c->ps = P_STATUS; return; }
            if (c->head_resp || c->status == 204 || c->status == 304 || c->status == 101) { c->ps = P_DONE; return; }
            if (c->chunked)  { c->ps = P_CHUNK_SIZE; return; }
            if (c->clen >= 0){ c->remain = c->clen; c->ps = c->clen ? P_BODY_LEN : P_DONE; return; }
            c->conn_close = 1;
            c->ps = P_BODY_EOF;
        } else if (!strncasecmp(l, "content-length:", 15)) {
            c->clen = atoll(l + 15);
        } else if (!strncasecmp(l, "transfer-encoding:", 18)) {
            if (strcasestr(l + 18, "chunked")) c->chunked = 1;
        } else if (!strncasecmp(l, "connection:", 11)) {
            if (strcasestr(l + 11, "close"))      c->conn_close = 1;
            else if (strcasestr(l + 11, "keep-alive")) c->conn_close = 0;
        }
        return;
    case P_CHUNK_SIZE: {
        char* e;
        unsigned long long sz = strtoull(l, &e, 16);
        if (e == l) { c->ps = P_ERROR; return; }
        if (sz == 0) c->ps = P_TRAILER;
        else { c->remain = (int64_t)sz; c->ps = P_CHUNK_DATA; }
        return;
    }
    case P_CHUNK_CRLF: c->ps = P_CHUNK_SIZE; return;
    case P_TRAILER:    if (n == 0) c->ps = P_DONE; return;
    default: return;
    }
}

static size_t parse_feed(Conn* c, const char* b, size_t n) {
    size_t i = 0;
    while (i < n && c->ps != P_DONE && c->ps != P_ERROR) {
        switch (c->ps) {
        case P_STATUS: case P_HEADERS: case P_CHUNK_SIZE: case P_CHUNK_CRLF: case P_TRAILER: {
            const char* nl = memchr(b + i, '\n', n - i);
            size_t take = nl ? (size_t)(nl - (b + i)) : n - i;
            size_t room = sizeof(c->line) - 1 - c->line_len;
            size_t cp   = take < room ? take : room;
            memcpy(c->line + c->line_len, b + i, cp);
            c->line_len = (uint16_t)(c->line_len + cp);
            i += take;
            if (!nl) break;
            i++;
            parse_line(c);
            c->line_len = 0;
            break;
        }
        case P_BODY_LEN: case P_CHUNK_DATA: {
            size_t avail = n - i;
            size_t take  = (int64_t)avail < c->remain ? avail : (size_t)c->remain;
            c->remain -= (int64_t)take;
            i += take;
            if (c->remain == 0) c->ps = (c->ps == P_BODY_LEN) ? P_DONE : P_CHUNK_CRLF;
            break;
        }
        case P_BODY_EOF: i = n; break;
        default:         i = n; break;
        }
    }
    return i;
}

// ============================================================================
// 6. Timing wheel — 512 slots of 10 ms each; longer deadlines overflow into
//    a small "long" list rescanned only when the wheel wraps.
// ============================================================================
typedef struct {
    Conn* slots[WHEEL_SLOTS];
    Conn* long_list;
    uint64_t base_ns;
} Wheel;

static void wheel_init(Wheel* w) {
    memset(w->slots, 0, sizeof(w->slots));
    w->long_list = NULL;
    w->base_ns = 0;
}
static inline unsigned wheel_slot(uint64_t deadline, uint64_t base) {
    return (unsigned)(((deadline - base) / SWEEP_NS) & WHEEL_MASK);
}
static void tw_unlink(Conn** head, Conn* c) {
    TwNode* n = &c->tw;
    if (!n->linked) return;
    if (n->prev) n->prev->tw.next = n->next;
    else         *head = n->next;
    if (n->next) n->next->tw.prev = n->prev;
    n->next = n->prev = NULL;
    n->linked = 0;
}
static void tw_link(Conn** head, Conn* c) {
    TwNode* n = &c->tw;
    if (n->linked) tw_unlink(head, c);
    n->prev = NULL;
    n->next = *head;
    if (*head) (*head)->tw.prev = c;
    *head = c;
    n->linked = 1;
}
static void wheel_arm(Wheel* w, Conn* c) {
    if (w->base_ns == 0) w->base_ns = now_ns();
    uint64_t span = c->t_deadline - w->base_ns;
    if (c->t_deadline <= w->base_ns || span > WHEEL_SPAN_NS) {
        tw_link(&w->long_list, c);
        return;
    }
    tw_link(&w->slots[wheel_slot(c->t_deadline, w->base_ns)], c);
}
static void wheel_disarm(Wheel* w, Conn* c) {
    if (!c->tw.linked) return;
    tw_unlink(&w->long_list, c);
    if (c->tw.linked)
        tw_unlink(&w->slots[wheel_slot(c->t_deadline, w->base_ns)], c);
    (void)w;
}

// ============================================================================
// 7. Per-thread state
// ============================================================================
enum { E_CONNECT, E_REFUSED, E_PORTS, E_FD, E_TIMEOUT, E_RESET, E_EOF, E_PARSE, E_WRITE, E_OTHER };

typedef struct Worker {
    int    id, nconns, epfd;
    pthread_t th;
    uint64_t rng;

    uint64_t live_reqs, live_errs, live_bytes, live_lat_sum, live_lat_cnt, live_lat_max, live_active;

    uint64_t m_reqs, m_bytes, m_connects, m_stale;
    uint64_t st[6], st429, st503;
    uint64_t e_connect, e_refused, e_ports, e_fd, e_timeout, e_reset, e_eof,
             e_parse, e_write, e_other, e_overrun;
    uint64_t censored, censored_timeout, censored_overrun;
    double   cpu_sec, wall_sec;
    Hist    *lat, *svc, *conn, *ttfb, *lat_timeout, *lat_overrun;

    Conn*    conns;
    char*    rbuf;
    char*    reqbuf;
    Conn*    free_head;
    int      ready_cnt;
    uint64_t next_intended, interval_ns, timeout_ns;
    uint64_t bust_ctr;
    unsigned bind_ctr;
    Wheel    wheel;
} Worker;

static inline uint64_t rng_next(Worker* w) {
    uint64_t x = w->rng;
    x ^= x >> 12; x ^= x << 25; x ^= x >> 27;
    w->rng = x;
    return x * 2685821657736338717ULL;
}

static void w_begin(Worker* w, Conn* c, uint64_t intended, uint64_t now);
static void w_fail (Worker* w, Conn* c, int kind, uint64_t now);

static void w_push_free(Worker* w, Conn* c) {
    c->state = C_IDLE;
    c->next_free = w->free_head;
    w->free_head = c;
}
static Conn* w_pop_free(Worker* w) {
    Conn* c = w->free_head;
    if (c) { w->free_head = c->next_free; c->next_free = NULL; }
    return c;
}

static void w_close(Worker* w, Conn* c) {
    if (c->fd >= 0) {
        close(c->fd);
        c->fd = -1;
        CNT_SUB(w->live_active, 1);
    }
    if (c->pend) { free(c->pend); c->pend = NULL; }
    wheel_disarm(&w->wheel, c);
    c->state = C_FREE;
}

static const Target* pick_target(Worker* w) {
    if (cfg.ntargets == 1) return &cfg.targets[0];
    uint64_t r = rng_next(w) % cfg.total_weight, acc = 0;
    for (int i = 0; i < cfg.ntargets; i++) {
        acc += (uint64_t)cfg.targets[i].weight;
        if (r < acc) return &cfg.targets[i];
    }
    return &cfg.targets[cfg.ntargets - 1];
}

static void w_connect(Worker* w, Conn* c, uint64_t now) {
    int fd = socket(cfg.family, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) { w_fail(w, c, (errno == EMFILE || errno == ENFILE) ? E_FD : E_CONNECT, now); return; }
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    if (cfg.nbind) {
        int k = (int)((unsigned)w->id + w->bind_ctr++) % cfg.nbind;
        if (cfg.family == AF_INET)
            setsockopt(fd, IPPROTO_IP, IP_BIND_ADDRESS_NO_PORT, &one, sizeof(one));
        else
            setsockopt(fd, IPPROTO_IPV6, IPV6_BIND_ADDRESS_NO_PORT, &one, sizeof(one));
        if (bind(fd, (struct sockaddr*)&cfg.bind_addrs[k], cfg.bind_lens[k]) < 0) {
            close(fd);
            w_fail(w, c, E_CONNECT, now);
            return;
        }
    }
    if (connect(fd, (struct sockaddr*)&cfg.addr, cfg.addrlen) < 0 && errno != EINPROGRESS) {
        int e = errno;
        close(fd);
        w_fail(w, c, e == EADDRNOTAVAIL ? E_PORTS : (e == ECONNREFUSED ? E_REFUSED : E_CONNECT), now);
        return;
    }
    struct epoll_event ev = { .events = EPOLLIN | EPOLLOUT | EPOLLET, .data.ptr = c };
    if (epoll_ctl(w->epfd, EPOLL_CTL_ADD, fd, &ev) < 0) {
        close(fd);
        w_fail(w, c, E_OTHER, now);
        return;
    }
    c->fd           = fd;
    c->state        = C_CONNECTING;
    c->t_conn_start = now;
    CNT_ADD(w->live_active, 1);
}

static void w_send_req(Worker* w, Conn* c, uint64_t now) {
    const Target* t = pick_target(w);
    uint64_t bust = 0;
    if (cfg.miss_ratio > 0 && (double)(rng_next(w) % 1000000) < cfg.miss_ratio * 1000000.0)
        bust = ((uint64_t)w->id << 48) ^ (++w->bust_ctr) ^ g_measure_start;
    size_t len = build_request(w->reqbuf, cfg.max_req_len, t, bust);
    parse_reset(c, t->is_head);
    c->reqs++;
    ssize_t n = send(c->fd, w->reqbuf, len, MSG_NOSIGNAL);
    if (n == (ssize_t)len) {
        c->state  = C_RECV;
        c->t_sent = now_ns();
        wheel_arm(&w->wheel, c);
        return;
    }
    if (n >= 0 || errno == EAGAIN || errno == EWOULDBLOCK) {
        size_t off = n > 0 ? (size_t)n : 0;
        c->pend = malloc(len - off);
        if (!c->pend) { w_fail(w, c, E_OTHER, now); return; }
        memcpy(c->pend, w->reqbuf + off, len - off);
        c->pend_len = (uint32_t)(len - off);
        c->pend_off = 0;
        c->state    = C_SENDING;
        return;
    }
    if (c->reused) {
        CNT_ADD(w->m_stale, now >= g_measure_start);
        w_close(w, c);
        c->reused = 0;
        w_begin(w, c, c->t_intended, now);
        return;
    }
    w_fail(w, c, E_WRITE, now);
}

static void w_begin(Worker* w, Conn* c, uint64_t intended, uint64_t now) {
    c->t_intended     = intended;
    c->t_start        = now;
    c->t_deadline     = now + w->timeout_ns;
    c->want_req       = 1;
    c->got_first_byte = 0;
    if (c->fd >= 0) { c->reused = 1; w_send_req(w, c, now); }
    else            { c->reused = 0; w_connect(w, c, now); }
}

static void w_prewarm(Worker* w, Conn* c, uint64_t now) {
    c->t_start    = now;
    c->t_deadline = now + w->timeout_ns;
    c->want_req   = 0;
    c->reused     = 0;
    w_connect(w, c, now);
}

// FIX 2.8: all failures go through the same bounded C_RETRY path, in both
// closed-loop and open-loop modes. Previously, open-loop pushed the failed
// connection straight back to the free list, which turned a connect()
// failure into an infinite pop/connect/fail/push loop that starved the
// main loop and prevented the ramp from advancing. With this fix, the
// main loop always makes progress, and a persistently failing connection
// is released after MAX_RETRIES.
static void w_fail(Worker* w, Conn* c, int kind, uint64_t now) {
    bool meas = now >= g_measure_start;
    CNT_ADD(w->live_errs, 1);
    if (meas) {
        switch (kind) {
        case E_CONNECT: w->e_connect++; break;
        case E_REFUSED: w->e_refused++; break;
        case E_PORTS:   w->e_ports++;   break;
        case E_FD:      w->e_fd++;      break;
        case E_TIMEOUT:
            w->e_timeout++;
            w->censored++;
            w->censored_timeout++;
            hist_record(w->lat, w->timeout_ns / 1000);
            hist_record(w->lat_timeout, w->timeout_ns / 1000);
            break;
        case E_RESET:   w->e_reset++;   break;
        case E_EOF:     w->e_eof++;     break;
        case E_PARSE:   w->e_parse++;   break;
        case E_WRITE:   w->e_write++;   break;
        default:        w->e_other++;   break;
        }
    }
    w_close(w, c);
    if (g_stop) return;

    if (kind == E_CONNECT || kind == E_REFUSED || kind == E_PORTS || kind == E_FD) {
        if (++c->retries > MAX_RETRIES) {
            c->retries = 0;
            w_push_free(w, c);
            return;
        }
        c->state      = C_RETRY;
        c->t_deadline = now + BACKOFF_NS;
        wheel_arm(&w->wheel, c);
        return;
    }
    c->retries = 0;
    if (cfg.rate > 0) { w_push_free(w, c); return; }
    w_begin(w, c, now, now);
}

static void w_complete(Worker* w, Conn* c, uint64_t now) {
    uint64_t lat = (now - c->t_intended) / 1000, svc = (now - c->t_start) / 1000;
    int cls = c->status / 100;
    if (cls < 1 || cls > 5) cls = 0;
    bool is_err = (c->status >= 400 || c->status < 200);

    CNT_ADD(w->live_reqs, 1);
    CNT_ADD(w->live_bytes, c->resp_bytes);
    CNT_ADD(w->live_lat_sum, lat);
    CNT_ADD(w->live_lat_cnt, 1);
    CNT_SETMAX(w->live_lat_max, lat);
    if (is_err) CNT_ADD(w->live_errs, 1);

    if (now >= g_measure_start) {
        w->m_reqs++;
        w->m_bytes += c->resp_bytes;
        w->st[cls]++;
        if (c->status == 429) w->st429++;
        if (c->status == 503) w->st503++;
        hist_record(w->lat, lat);
        if (cfg.rate > 0) hist_record(w->svc, svc);
    }

    bool reuse = cfg.keepalive && !c->conn_close && !c->extra;
    if (!reuse) w_close(w, c);
    c->retries = 0;
    if (g_stop) return;
    if (cfg.rate > 0) { w_push_free(w, c); return; }
    w_begin(w, c, now, now);
}

static int errno_kind(int e) {
    if (e == ECONNREFUSED) return E_REFUSED;
    if (e == ECONNRESET || e == EPIPE) return E_RESET;
    if (e == EADDRNOTAVAIL) return E_PORTS;
    return E_CONNECT;
}

static void w_on_recv(Worker* w, Conn* c) {
    for (;;) {
        ssize_t r = recv(c->fd, w->rbuf, RBUF_SIZE, 0);
        uint64_t now = now_ns();
        if (r > 0) {
            if (!c->got_first_byte) {
                c->got_first_byte = 1;
                if (now >= g_measure_start) hist_record(w->ttfb, (now - c->t_sent) / 1000);
            }
            size_t used = parse_feed(c, w->rbuf, (size_t)r);
            c->resp_bytes += (uint64_t)r;
            if (c->ps == P_ERROR) { w_fail(w, c, E_PARSE, now); return; }
            if (c->ps == P_DONE) {
                if (used < (size_t)r) c->extra = 1;
                w_complete(w, c, now);
                return;
            }
            if (r < RBUF_SIZE) return;
            continue;
        }
        if (r == 0) {
            if (c->ps == P_BODY_EOF) { c->conn_close = 1; w_complete(w, c, now); return; }
            if (c->reused && !c->got_first_byte) {
                CNT_ADD(w->m_stale, now >= g_measure_start);
                w_close(w, c);
                c->reused = 0;
                w_begin(w, c, c->t_intended, now);
                return;
            }
            w_fail(w, c, E_EOF, now);
            return;
        }
        if (errno == EINTR) { if (g_abort || g_stop) return; continue; }
        if (errno == EAGAIN || errno == EWOULDBLOCK) return;
        if (c->reused && !c->got_first_byte && (errno == ECONNRESET || errno == EPIPE)) {
            CNT_ADD(w->m_stale, now >= g_measure_start);
            w_close(w, c);
            c->reused = 0;
            w_begin(w, c, c->t_intended, now);
            return;
        }
        w_fail(w, c, errno == ECONNRESET ? E_RESET : E_OTHER, now);
        return;
    }
}

static void w_on_connected(Worker* w, Conn* c, uint32_t events) {
    uint64_t now = now_ns();
    int err = 0;
    socklen_t el = sizeof(err);
    if (getsockopt(c->fd, SOL_SOCKET, SO_ERROR, &err, &el) < 0) err = EIO;
    if (err || (events & (EPOLLERR | EPOLLHUP))) {
        w_fail(w, c, errno_kind(err ? err : ECONNREFUSED), now);
        return;
    }
    if (now >= g_measure_start) { hist_record(w->conn, (now - c->t_conn_start) / 1000); w->m_connects++; }
    if (c->want_req) w_send_req(w, c, now);
    else { w->ready_cnt++; w_push_free(w, c); }
}

static void w_on_writable(Worker* w, Conn* c) {
    while (c->pend_off < c->pend_len) {
        ssize_t n = send(c->fd, c->pend + c->pend_off, c->pend_len - c->pend_off, MSG_NOSIGNAL);
        if (n > 0) { c->pend_off += (uint32_t)n; continue; }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return;
        if (n < 0 && errno == EINTR) { if (g_abort || g_stop) return; continue; }
        w_fail(w, c, E_WRITE, now_ns());
        return;
    }
    free(c->pend);
    c->pend     = NULL;
    c->state    = C_RECV;
    c->t_sent   = now_ns();
    wheel_arm(&w->wheel, c);
}

static void w_sweep(Worker* w, uint64_t now) {
    if (g_abort || g_stop) return;
    Wheel* wh = &w->wheel;
    if (wh->base_ns == 0) { wh->base_ns = now; return; }

    while (wh->base_ns + SWEEP_NS <= now) {
        if (g_abort || g_stop) return;
        unsigned s = wheel_slot(wh->base_ns + SWEEP_NS, wh->base_ns);
        Conn* head = wh->slots[s];
        wh->slots[s] = NULL;
        while (head) {
            Conn* c = head;
            head = c->tw.next;
            c->tw.next = c->tw.prev = NULL;
            c->tw.linked = 0;
            if (c->t_deadline > now) { wheel_arm(wh, c); continue; }
            if (c->state == C_CONNECTING || c->state == C_SENDING || c->state == C_RECV)
                w_fail(w, c, E_TIMEOUT, now);
            else if (c->state == C_RETRY)
                w_begin(w, c, now, now);
        }
        wh->base_ns += SWEEP_NS;
    }

    Conn** pp = &wh->long_list;
    while (*pp) {
        if (g_abort || g_stop) return;
        Conn* c = *pp;
        if (c->t_deadline <= now) {
            *pp = c->tw.next;
            if (c->tw.next) c->tw.next->tw.prev = NULL;
            c->tw.next = c->tw.prev = NULL;
            c->tw.linked = 0;
            if (c->state == C_CONNECTING || c->state == C_SENDING || c->state == C_RECV)
                w_fail(w, c, E_TIMEOUT, now);
            else if (c->state == C_RETRY)
                w_begin(w, c, now, now);
        } else {
            pp = &c->tw.next;
        }
    }
}

static void pin_thread(int id) {
    if (cfg.ncpus <= 0) return;
    cpu_set_t s;
    CPU_ZERO(&s);
    CPU_SET(cfg.cpu_list[id % cfg.ncpus], &s);
    if (pthread_setaffinity_np(pthread_self(), sizeof(s), &s) < 0)
        fprintf(stderr, "nergal: warning: cannot pin worker %d to CPU %d\n", id, cfg.cpu_list[id % cfg.ncpus]);
}

static void* worker_main(void* arg) {
    Worker* w = arg;
    if (cfg.pin) pin_thread(w->id);
    uint64_t t0 = now_ns();
    w->epfd   = epoll_create1(EPOLL_CLOEXEC);
    w->conns  = calloc((size_t)w->nconns, sizeof(Conn));
    w->rbuf   = malloc(RBUF_SIZE);
    w->reqbuf = malloc(cfg.max_req_len + 64);
    if (w->epfd < 0 || !w->conns || !w->rbuf || !w->reqbuf) { perror("worker alloc"); return NULL; }
    w->rng = 0x9E3779B97F4A7C15ULL ^ ((uint64_t)(w->id + 1) * 0xD1B54A32D192ED03ULL) ^ t0;
    w->timeout_ns = (uint64_t)(cfg.timeout * 1e9);
    wheel_init(&w->wheel);
    w->wheel.base_ns = t0;

    bool open_loop = cfg.rate > 0;
    for (int i = 0; i < w->nconns; i++) w->conns[i].fd = -1;
    if (open_loop) {
        double share = cfg.rate * (double)w->nconns / (double)cfg.conns;
        w->interval_ns = share > 0 ? (uint64_t)(1e9 / share) : 1000000000ULL;
        if (w->interval_ns < 1) w->interval_ns = 1;
    }

    int started = 0;
    uint64_t ramp_ns = (uint64_t)(cfg.ramp * 1e9);
    uint64_t next_sweep = t0 + SWEEP_NS;
    struct epoll_event evs[MAX_EVENTS];

    while (!g_stop) {
        if (g_abort) break;
        uint64_t now = now_ns();

        // Ramp: open connections gradually. In open-loop, prewarm every new
        // connection; it will be added to the free list by w_on_connected
        // once the TCP handshake completes. In closed-loop, begin
        // immediately.
        if (started < w->nconns) {
            int target = ramp_ns ? (int)((double)w->nconns * (double)(now - t0) / (double)ramp_ns) : w->nconns;
            if (target > w->nconns) target = w->nconns;
            while (started < target) {
                Conn* c = &w->conns[started++];
                if (open_loop) w_prewarm(w, c, now);
                else           w_begin(w, c, now, now);
            }
        }

        int timeout_ms = 20;
        if (open_loop) {
            if (!w->next_intended) w->next_intended = now;
            uint64_t maxlag = w->timeout_ns < OPEN_LOOP_MAXLAG_NS ? w->timeout_ns : OPEN_LOOP_MAXLAG_NS;
            if (now > w->next_intended + maxlag) {
                uint64_t skip = (now - w->next_intended - maxlag) / w->interval_ns;
                if (skip > MAX_SKIP_BATCH) skip = MAX_SKIP_BATCH;
                if (skip == 0) skip = 1;
                w->next_intended += skip * w->interval_ns;
                if (now >= g_measure_start) {
                    w->e_overrun += skip;
                    for (uint64_t i = 0; i < skip && !g_abort; i++) {
                        w->censored++;
                        w->censored_overrun++;
                        hist_record(w->lat, maxlag / 1000);
                        hist_record(w->lat_overrun, maxlag / 1000);
                    }
                }
                CNT_ADD(w->live_errs, skip);
            }
            while (w->free_head && w->next_intended <= now) {
                Conn* c = w_pop_free(w);
                w_begin(w, c, w->next_intended, now);
                w->next_intended += w->interval_ns;
            }
            if (w->next_intended > now) {
                uint64_t d = w->next_intended - now;
                timeout_ms = d >= 1000000ULL ? (int)(d / 1000000ULL) : 0;
                if (timeout_ms > 20) timeout_ms = 20;
            } else timeout_ms = 1;
        }

        int n = epoll_wait(w->epfd, evs, MAX_EVENTS, timeout_ms);
        if (n < 0 && errno == EINTR && (g_abort || g_stop)) break;
        for (int i = 0; i < n; i++) {
            Conn* c = evs[i].data.ptr;
            uint32_t e = evs[i].events;
            switch (c->state) {
            case C_CONNECTING:
                if (e & (EPOLLOUT | EPOLLERR | EPOLLHUP)) w_on_connected(w, c, e);
                break;
            case C_SENDING:
                if (e & (EPOLLERR | EPOLLHUP)) w_fail(w, c, E_WRITE, now_ns());
                else if (e & EPOLLOUT)         w_on_writable(w, c);
                break;
            case C_RECV:
                if (e & (EPOLLIN | EPOLLHUP | EPOLLERR)) w_on_recv(w, c);
                break;
            case C_IDLE:
                if (c->fd >= 0 && (e & (EPOLLIN | EPOLLHUP | EPOLLERR))) {
                    close(c->fd);
                    c->fd = -1;
                    CNT_SUB(w->live_active, 1);
                    if (w->ready_cnt > 0) w->ready_cnt--;
                }
                break;
            default: break;
            }
        }

        uint64_t t2 = now_ns();
        if (t2 >= next_sweep) { w_sweep(w, t2); next_sweep = t2 + SWEEP_NS; }
    }

    for (int i = 0; i < w->nconns; i++) if (w->conns[i].fd >= 0) w_close(w, &w->conns[i]);
    struct timespec cpu;
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &cpu);
    w->cpu_sec  = (double)cpu.tv_sec + (double)cpu.tv_nsec / 1e9;
    w->wall_sec = (double)(now_ns() - t0) / 1e9;
    close(w->epfd);
    free(w->conns); free(w->rbuf); free(w->reqbuf);
    w->conns = NULL;
    return NULL;
}

// ============================================================================
// 8. Server watch (/proc/<pid>) and NIC counters (ethtool)
// ============================================================================
typedef struct { int ok; double cores; int threads; double rss_mb; int fds; } SrvSample;
static uint64_t g_srv_prev_ticks = 0, g_srv_prev_ns = 0;

static int srv_sample_one(pid_t pid, SrvSample* s) {
    memset(s, 0, sizeof(*s));
    if (pid <= 2) return -1;
    char path[PROC_PATH_MAX], buf[2048];
    snprintf(path, sizeof(path), "/proc/%d/stat", (int)pid);
    FILE* f = fopen(path, "r");
    if (!f) return -1;
    size_t n = fread(buf, 1, sizeof(buf) - 1, f);
    fclose(f);
    buf[n] = 0;
    char* p = strrchr(buf, ')');
    if (!p) return -1;
    unsigned long ut = 0, st = 0;
    long thr = 0, rss = 0;
    {
        char* save = NULL;
        char* tok = strtok_r(p + 1, " ", &save);
        for (int i = 0; tok && i <= 21; i++, tok = strtok_r(NULL, " ", &save)) {
            if      (i == 11) ut  = strtoul(tok, NULL, 10);
            else if (i == 12) st  = strtoul(tok, NULL, 10);
            else if (i == 17) thr = atol(tok);
            else if (i == 21) rss = atol(tok);
        }
        if (!thr) return -1;
    }
    uint64_t ticks = ut + st, t = now_ns();
    long hz = sysconf(_SC_CLK_TCK);
    if (g_srv_prev_ns && t > g_srv_prev_ns) {
        double c = ((double)(ticks - g_srv_prev_ticks) / (double)hz) /
                   ((double)(t - g_srv_prev_ns) / 1e9);
        if (!isfinite(c) || c < 0) c = 0;
        if (c > 1024) c = 1024;
        s->cores = c;
    }
    g_srv_prev_ticks = ticks;
    g_srv_prev_ns    = t;
    s->threads = (int)thr;
    s->rss_mb  = (double)rss * (double)sysconf(_SC_PAGESIZE) / 1048576.0;
    snprintf(path, sizeof(path), "/proc/%d/fd", (int)pid);
    DIR* d = opendir(path);
    s->fds = -1;
    if (d) {
        int cnt = 0;
        struct dirent* de;
        while ((de = readdir(d))) if (de->d_name[0] != '.') cnt++;
        closedir(d);
        s->fds = cnt - 1;
    }
    s->ok = 1;
    return 0;
}

static int srv_sample(SrvSample* s) {
    memset(s, 0, sizeof(*s));
    if (cfg.nwatch <= 0) return -1;
    double cores = 0, rss = 0;
    int thr = 0, fds = 0, ok = 0;
    for (int i = 0; i < cfg.nwatch; i++) {
        SrvSample one;
        if (srv_sample_one(cfg.watch_pids[i], &one) == 0) {
            cores += one.cores;
            thr   += one.threads;
            rss   += one.rss_mb;
            if (one.fds >= 0) fds += one.fds;
            ok = 1;
        }
    }
    s->cores   = cores;
    s->threads = thr;
    s->rss_mb  = rss;
    s->fds     = fds;
    s->ok      = ok;
    return ok ? 0 : -1;
}

static pid_t find_pid_by_name(const char* name) {
    DIR* d = opendir("/proc");
    if (!d) return 0;
    struct dirent* de;
    pid_t found = 0;
    size_t nlen = strlen(name);
    while ((de = readdir(d))) {
        if (!isdigit((unsigned char)de->d_name[0])) continue;
        pid_t pid = (pid_t)atoi(de->d_name);
        if (pid == getpid() || pid <= 2) continue;
        char path[PROC_PATH_MAX], buf[4096];
        int w = snprintf(path, sizeof(path), "/proc/%s/comm", de->d_name);
        if (w < 0 || w >= (int)sizeof(path)) continue;
        FILE* f = fopen(path, "r");
        if (f) {
            if (fgets(buf, sizeof(buf), f)) buf[strcspn(buf, "\n")] = 0;
            fclose(f);
            if (!strcmp(buf, name)) { found = pid; break; }
        }
        w = snprintf(path, sizeof(path), "/proc/%s/cmdline", de->d_name);
        if (w < 0 || w >= (int)sizeof(path)) continue;
        f = fopen(path, "r");
        if (f) {
            size_t r = fread(buf, 1, sizeof(buf) - 1, f);
            fclose(f);
            buf[r] = 0;
            char* arg0 = buf;
            char* base = strrchr(arg0, '/');
            if (base) arg0 = base + 1;
            if (!strncmp(arg0, name, nlen)) { found = pid; break; }
        }
    }
    closedir(d);
    return found;
}

typedef struct { char name[ETH_GSTRING_LEN]; uint64_t val; } NetStat;

static int net_read(const char* ifname, NetStat** out, int* nout) {
    *out = NULL; *nout = 0;
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) return -1;
    struct ifreq ifr;
    memset(&ifr, 0, sizeof(ifr));
    snprintf(ifr.ifr_name, sizeof(ifr.ifr_name), "%s", ifname);
    struct ethtool_drvinfo di = { .cmd = ETHTOOL_GDRVINFO };
    ifr.ifr_data = (void*)&di;
    if (ioctl(fd, SIOCETHTOOL, &ifr) < 0 || di.n_stats == 0) { close(fd); return -1; }
    unsigned n = di.n_stats;
    struct ethtool_gstrings* gs = calloc(1, sizeof(*gs) + (size_t)n * ETH_GSTRING_LEN);
    struct ethtool_stats*    es = calloc(1, sizeof(*es) + (size_t)n * sizeof(uint64_t));
    NetStat* ns = calloc(n, sizeof(NetStat));
    if (!gs || !es || !ns) { close(fd); free(gs); free(es); free(ns); return -1; }
    gs->cmd = ETHTOOL_GSTRINGS; gs->string_set = ETH_SS_STATS; gs->len = n;
    ifr.ifr_data = (void*)gs;
    if (ioctl(fd, SIOCETHTOOL, &ifr) < 0) { close(fd); free(gs); free(es); free(ns); return -1; }
    es->cmd = ETHTOOL_GSTATS; es->n_stats = n;
    ifr.ifr_data = (void*)es;
    if (ioctl(fd, SIOCETHTOOL, &ifr) < 0) { close(fd); free(gs); free(es); free(ns); return -1; }
    for (unsigned i = 0; i < n; i++) {
        memcpy(ns[i].name, gs->data + (size_t)i * ETH_GSTRING_LEN, ETH_GSTRING_LEN);
        ns[i].name[ETH_GSTRING_LEN - 1] = 0;
        ns[i].val = es->data[i];
    }
    close(fd); free(gs); free(es);
    *out = ns; *nout = (int)n;
    return 0;
}

static void net_autodetect(char* out, size_t sz) {
    out[0] = 0;
    FILE* f = fopen("/proc/net/dev", "r");
    if (!f) return;
    char line[IFNAME_LINE_MAX];
    unsigned long long best = 0;
    while (fgets(line, sizeof(line), f)) {
        char* colon = strchr(line, ':');
        if (!colon) continue;
        *colon = 0;
        char* name = line;
        while (*name == ' ') name++;
        if (!strcmp(name, "lo") || !strncmp(name, "docker", 6) ||
            !strncmp(name, "veth", 4) || !strncmp(name, "br-", 3)) continue;
        if (strlen(name) >= sz) continue;
        unsigned long long rx = 0, tx = 0;
        sscanf(colon + 1, "%llu %*u %*u %*u %*u %*u %*u %*u %llu", &rx, &tx);
        if (!out[0] || rx + tx > best) {
            best = rx + tx;
            snprintf(out, sz, "%s", name);
        }
    }
    fclose(f);
}

static bool net_is_interesting(const char* n) {
    return strstr(n, "allowance_exceeded") || strstr(n, "exceeded") || strstr(n, "drop") ||
           strstr(n, "discard") || strstr(n, "timeout") || strstr(n, "tx_busy") || strstr(n, "linearize");
}
static bool net_is_shaping(const char* n) { return strstr(n, "allowance_exceeded") != NULL; }

// ============================================================================
// 9. Round results
// ============================================================================
typedef struct {
    int sec, warm;
    double rps, err_ps, mbps, avg_ms, max_ms;
    uint64_t active;
    SrvSample srv;
} TlRow;

typedef struct {
    int round;
    double elapsed;
    uint64_t reqs, bytes, errs, http_errs;
    uint64_t st[6], st429, st503;
    uint64_t e_connect, e_refused, e_ports, e_fd, e_timeout, e_reset, e_eof,
             e_parse, e_write, e_other, e_overrun;
    uint64_t censored, censored_timeout, censored_overrun, connects, stale;
    Hist *lat, *svc, *conn, *ttfb, *lat_timeout, *lat_overrun;
    double cpu_avg, cpu_max;
    TlRow* rows;
    int nrows;
    double median_rps;
    int stall_secs, stall_longest;
    int stall_list[16];
    double stall_rps[16];
    int nstall_list;
    SrvSample srv_start, srv_end;
    int srv_thr_peak;
    double srv_rss_peak;
    double rss_slope_end;
    int have_srv;
    NetStat *net_before, *net_after;
    int nnet;
    uint64_t net_shaped;
    char flags[160];
    double rps;
} Round;

static int cmp_double(const void* a, const void* b) {
    double x = *(const double*)a, y = *(const double*)b;
    return (x > y) - (x < y);
}

static void analyze_stalls(Round* r) {
    int m = 0;
    double* v = malloc(sizeof(double) * (size_t)(r->nrows + 1));
    for (int i = 0; i < r->nrows; i++) if (!r->rows[i].warm) v[m++] = r->rows[i].rps;
    if (m == 0) { free(v); return; }
    qsort(v, (size_t)m, sizeof(double), cmp_double);
    r->median_rps = v[m / 2];
    free(v);
    double ref = cfg.rate > 0 ? cfg.rate : r->median_rps;
    int run = 0;
    for (int i = 0; i < r->nrows; i++) {
        if (r->rows[i].warm) continue;
        if (ref > 0 && r->rows[i].rps < ref * STALL_FACTOR) {
            r->stall_secs++;
            run++;
            if (run > r->stall_longest) r->stall_longest = run;
            if (r->nstall_list < 16) {
                r->stall_list[r->nstall_list] = r->rows[i].sec;
                r->stall_rps[r->nstall_list++] = r->rows[i].rps;
            }
        } else run = 0;
    }
}

static void analyze_rss_slope(Round* r) {
    r->rss_slope_end = 0;
    if (!r->have_srv || r->nrows < 2) return;
    int n = 0, first = -1;
    for (int i = 0; i < r->nrows; i++) {
        if (r->rows[i].warm || !r->rows[i].srv.ok) continue;
        if (first < 0) first = i;
        n++;
    }
    if (n < 2 || first < 0) return;
    int last = first;
    for (int i = first; i < r->nrows; i++) if (!r->rows[i].warm && r->rows[i].srv.ok) last = i;
    int from = last;
    for (int i = last; i >= first; i--) {
        if (r->rows[i].sec < r->rows[last].sec - RSS_SLOPE_WINDOW) break;
        from = i;
    }
    if (last == from) return;
    double d_sec = (double)(r->rows[last].sec - r->rows[from].sec);
    double d_mb  = r->rows[last].srv.rss_mb - r->rows[from].srv.rss_mb;
    if (d_sec > 0) r->rss_slope_end = d_mb / d_sec;
}

static void print_row(const TlRow* x, bool watch) {
    printf(" %4d%s %10s %8s %8.2f %8.2f %9.1f %8" PRIu64, x->sec, x->warm ? "w" : " ",
           fmt_int((unsigned long long)x->rps), fmt_int((unsigned long long)x->err_ps), x->mbps, x->avg_ms,
           x->max_ms, x->active);
    if (watch && x->srv.ok)
        printf("  │ %6.2f %6d %8.1f %7d", x->srv.cores, x->srv.threads, x->srv.rss_mb, x->srv.fds);
    printf("\n");
    fflush(stdout);
}

static void run_round(int round_no, Round* r) {
    memset(r, 0, sizeof(*r));
    r->round = round_no;
    int T = cfg.threads;
    Worker* ws = calloc((size_t)T, sizeof(Worker));
    int base = cfg.conns / T, rem = cfg.conns % T;
    for (int i = 0; i < T; i++) {
        ws[i].id = i;
        ws[i].nconns = base + (i < rem ? 1 : 0);
        ws[i].lat          = hist_new(); ws[i].svc          = hist_new();
        ws[i].conn         = hist_new(); ws[i].ttfb         = hist_new();
        ws[i].lat_timeout  = hist_new(); ws[i].lat_overrun  = hist_new();
    }
    bool watch = cfg.nwatch > 0;
    r->have_srv = watch;
    g_srv_prev_ns = 0;
    if (watch) srv_sample(&r->srv_start);
    if (cfg.net_iface[0]) net_read(cfg.net_iface, &r->net_before, &r->nnet);

    double warmup = cfg.warmup;
    double total  = warmup + cfg.duration;
    if (total < 1.0) total = 1.0;
    int ticks = (int)ceil(total + cfg.warmup_max);
    r->rows = calloc((size_t)ticks + 2, sizeof(TlRow));

    g_stop = 0;
    uint64_t start = now_ns();
    g_measure_start = start + (uint64_t)(warmup * 1e9);
    for (int i = 0; i < T; i++) pthread_create(&ws[i].th, NULL, worker_main, &ws[i]);

    if (!cfg.quiet) {
        printf("\n  Round %d/%d\n", round_no, cfg.rounds);
        printf("  %5s %10s %8s %8s %8s %9s %8s", "sec", "req/s", "err/s", "MB/s", "avg ms", "max ms", "conns");
        if (watch) printf("  │ %6s %6s %8s %7s", "srvCPU", "thr", "rssMB", "fds");
        printf("\n");
    }

    uint64_t prev_t = start, p_reqs = 0, p_errs = 0, p_bytes = 0, p_lsum = 0, p_lcnt = 0;
    uint64_t total_ns = (uint64_t)(total * 1e9);
    bool warmup_done = cfg.warmup_auto ? false : (warmup <= 0);
    uint64_t measure_start_actual = warmup_done ? g_measure_start : 0;
    int stable_secs = 0;
    double last_rss = -1, last_rps = -1;
    uint64_t warmup_max_ns = (uint64_t)(cfg.warmup_max * 1e9);

    for (int k = 1; k <= ticks && !g_abort; k++) {
        uint64_t target = start + ((uint64_t)k * 1000000000ULL < total_ns ? (uint64_t)k * 1000000000ULL : total_ns);
        if (sleep_until(target) == -2) break;
        uint64_t t = now_ns();
        uint64_t reqs = 0, errs = 0, bytes = 0, lsum = 0, lcnt = 0, lmax = 0, active = 0;
        for (int i = 0; i < T; i++) {
            reqs += CNT_GET(ws[i].live_reqs);
            errs += CNT_GET(ws[i].live_errs);
            bytes += CNT_GET(ws[i].live_bytes);
            lsum += CNT_GET(ws[i].live_lat_sum);
            lcnt += CNT_GET(ws[i].live_lat_cnt);
            active += CNT_GET(ws[i].live_active);
            uint64_t m = __atomic_exchange_n(&ws[i].live_lat_max, 0, __ATOMIC_RELAXED);
            if (m > lmax) lmax = m;
        }
        double dt = (double)(t - prev_t) / 1e9;
        if (dt < 0.001) dt = 0.001;
        TlRow* x = &r->rows[r->nrows++];
        x->sec    = k;
        x->warm   = !warmup_done;
        x->rps    = (double)(reqs - p_reqs) / dt;
        x->err_ps = (double)(errs - p_errs) / dt;
        x->mbps   = (double)(bytes - p_bytes) / dt / 1048576.0;
        x->avg_ms = (lcnt - p_lcnt) ? (double)(lsum - p_lsum) / (double)(lcnt - p_lcnt) / 1000.0 : 0;
        x->max_ms = (double)lmax / 1000.0;
        x->active = active;
        if (watch) {
            srv_sample(&x->srv);
            if (x->srv.ok) {
                if (x->srv.threads > r->srv_thr_peak) r->srv_thr_peak = x->srv.threads;
                if (x->srv.rss_mb  > r->srv_rss_peak) r->srv_rss_peak = x->srv.rss_mb;
            }
        }
        if (!cfg.quiet) print_row(x, watch);

        if (!warmup_done && cfg.warmup_auto && watch && x->srv.ok) {
            int stable_now = 0;
            if (last_rss >= 0 && fabs(x->srv.rss_mb - last_rss) < cfg.warmup_rss_tol &&
                last_rps >= 0 && last_rps > 0 &&
                fabs(x->rps - last_rps) / last_rps < cfg.warmup_rps_tol)
                stable_now = 1;
            last_rss = x->srv.rss_mb;
            last_rps = x->rps;
            if (stable_now) {
                stable_secs++;
                if (stable_secs >= (int)cfg.warmup_stable) {
                    warmup_done = true;
                    measure_start_actual = now_ns();
                    g_measure_start = measure_start_actual;
                }
            } else stable_secs = 0;
            if ((now_ns() - start) > warmup_max_ns) {
                fprintf(stderr, "  ⚠ warm-up did not stabilise within %.0fs, starting measurement\n",
                        cfg.warmup_max);
                warmup_done = true;
                measure_start_actual = now_ns();
                g_measure_start = measure_start_actual;
            }
        } else if (!warmup_done && !cfg.warmup_auto) {
            if ((uint64_t)k * 1000000000ULL > (uint64_t)(warmup * 1e9)) {
                warmup_done = true;
                measure_start_actual = now_ns();
                g_measure_start = measure_start_actual;
            }
        }
        prev_t = t; p_reqs = reqs; p_errs = errs; p_bytes = bytes; p_lsum = lsum; p_lcnt = lcnt;

        if (warmup_done && (now_ns() >= measure_start_actual + (uint64_t)(cfg.duration * 1e9))) break;
    }
    uint64_t end = now_ns();
    g_stop = 1;
    for (int i = 0; i < T; i++) pthread_join(ws[i].th, NULL);
    if (watch) {
        g_srv_prev_ns = 0;
        srv_sample(&r->srv_end);
    }
    if (cfg.net_iface[0]) net_read(cfg.net_iface, &r->net_after, &r->nnet);

    if (measure_start_actual == 0) measure_start_actual = start;
    r->elapsed = (double)(end > measure_start_actual ? end - measure_start_actual : 0) / 1e9;
    if (r->elapsed < 0.001) r->elapsed = 0.001;
    r->lat          = hist_new(); r->svc          = hist_new();
    r->conn         = hist_new(); r->ttfb         = hist_new();
    r->lat_timeout  = hist_new(); r->lat_overrun  = hist_new();
    double cpu_sum = 0;
    for (int i = 0; i < T; i++) {
        Worker* w = &ws[i];
        r->reqs += w->m_reqs; r->bytes += w->m_bytes;
        r->connects += w->m_connects; r->stale += w->m_stale;
        for (int j = 0; j < 6; j++) r->st[j] += w->st[j];
        r->st429 += w->st429; r->st503 += w->st503;
        r->e_connect += w->e_connect; r->e_refused += w->e_refused; r->e_ports += w->e_ports;
        r->e_fd += w->e_fd; r->e_timeout += w->e_timeout; r->e_reset += w->e_reset;
        r->e_eof += w->e_eof; r->e_parse += w->e_parse; r->e_write += w->e_write;
        r->e_other += w->e_other; r->e_overrun += w->e_overrun;
        r->censored += w->censored;
        r->censored_timeout += w->censored_timeout;
        r->censored_overrun += w->censored_overrun;
        hist_merge(r->lat,         w->lat);
        hist_merge(r->svc,         w->svc);
        hist_merge(r->conn,        w->conn);
        hist_merge(r->ttfb,        w->ttfb);
        hist_merge(r->lat_timeout, w->lat_timeout);
        hist_merge(r->lat_overrun, w->lat_overrun);
        double busy = w->wall_sec > 0 ? w->cpu_sec / w->wall_sec : 0;
        cpu_sum += busy;
        if (busy > r->cpu_max) r->cpu_max = busy;
        free(w->lat); free(w->svc); free(w->conn); free(w->ttfb);
        free(w->lat_timeout); free(w->lat_overrun);
    }
    r->cpu_avg = cpu_sum / T;
    free(ws);

    r->http_errs = r->st[4] + r->st[5] + r->st[0] + r->st[1];
    uint64_t transport = r->e_connect + r->e_refused + r->e_ports + r->e_fd + r->e_timeout + r->e_reset +
                         r->e_eof + r->e_parse + r->e_write + r->e_other + r->e_overrun;
    r->errs = r->http_errs + transport;
    r->rps = (double)r->reqs / r->elapsed;
    analyze_stalls(r);
    analyze_rss_slope(r);

    if (r->net_before && r->net_after)
        for (int i = 0; i < r->nnet; i++)
            if (net_is_shaping(r->net_after[i].name) && r->net_after[i].val >= r->net_before[i].val)
                r->net_shaped += r->net_after[i].val - r->net_before[i].val;

    double attempts = (double)(r->reqs + transport);
    double err_pct  = attempts > 0 ? 100.0 * (double)r->errs / attempts : 0;
    r->flags[0] = 0;
    if (r->net_shaped > 0)           strcat(r->flags, "NET-SHAPED ");
    if (r->cpu_max > 0.90)           strcat(r->flags, "CLIENT-BOUND ");
    if (r->stall_secs > 0)           strcat(r->flags, "STALL ");
    if (err_pct > cfg.max_error_pct) strcat(r->flags, "ERRORS ");
    if (r->e_ports > 0)              strcat(r->flags, "PORT-EXHAUSTION ");
    if (r->rss_slope_end > cfg.rss_leak_threshold) strcat(r->flags, "RSS-GROWING ");
    if (!r->flags[0])                strcpy(r->flags, "VALID");
}

// ============================================================================
// 10. Reporting
// ============================================================================
static const char* cell(char* b, size_t n, uint64_t us, bool censored) {
    snprintf(b, n, "%s%.2f", censored ? ">=" : "", (double)us / 1000.0);
    return b;
}

static void print_lat_row(const char* name, const Hist* h, uint64_t censored) {
    if (!h->total) return;
    static const double P[] = { 50, 75, 90, 95, 99, 99.9, 99.99 };
    char b[32];
    printf("  %-9s %8.2f %8.2f %8.2f", name, (double)h->min / 1000.0, hist_mean(h) / 1000.0, hist_stdev(h) / 1000.0);
    for (int i = 0; i < 7; i++)
        printf(" %9s", cell(b, sizeof(b), hist_pct(h, P[i]), pct_censored(censored, h->total, P[i])));
    printf(" %9s\n", cell(b, sizeof(b), h->max, censored > 0));
}

static void print_round(const Round* r) {
    printf("\n  ╭──────────────────────────────────────────────────────────────────────────────╮\n");
    printf("  │  ROUND %d RESULT                                                              │\n", r->round);
    printf("  ╰──────────────────────────────────────────────────────────────────────────────╯\n");
    double attempts = (double)(r->reqs + r->errs - r->http_errs);
    printf("  Requests      %s completed in %.2f s  (%s req/s, %.2f MB/s, avg response %.0f B)\n",
           fmt_int(r->reqs), r->elapsed, fmt_int((unsigned long long)r->rps),
           (double)r->bytes / r->elapsed / 1048576.0,
           r->reqs ? (double)r->bytes / (double)r->reqs : 0);
    printf("  Errors        %s (%.3f%% of %s attempts)\n", fmt_int(r->errs),
           attempts > 0 ? 100.0 * (double)r->errs / attempts : 0,
           fmt_int((unsigned long long)attempts));
    printf("  Status        2xx %s · 3xx %s · 4xx %s (429: %s) · 5xx %s (503: %s) · other %s\n",
           fmt_int(r->st[2]), fmt_int(r->st[3]), fmt_int(r->st[4]), fmt_int(r->st429),
           fmt_int(r->st[5]), fmt_int(r->st503), fmt_int(r->st[0] + r->st[1]));
    uint64_t tr = r->e_connect + r->e_refused + r->e_ports + r->e_fd + r->e_timeout + r->e_reset +
                  r->e_eof + r->e_parse + r->e_write + r->e_other + r->e_overrun;
    if (tr) {
        printf("  Transport     connect %s · refused %s · ports %s · fd %s · timeout %s · reset %s · "
               "eof %s · parse %s · write %s · other %s",
               fmt_int(r->e_connect), fmt_int(r->e_refused), fmt_int(r->e_ports), fmt_int(r->e_fd),
               fmt_int(r->e_timeout), fmt_int(r->e_reset), fmt_int(r->e_eof), fmt_int(r->e_parse),
               fmt_int(r->e_write), fmt_int(r->e_other));
        if (r->e_overrun) printf(" · overrun %s", fmt_int(r->e_overrun));
        printf("\n");
    }
    if (r->stale)
        printf("  Keep-alive    %s requests retried on a fresh connection (server closed the idle one)\n",
               fmt_int(r->stale));
    if (cfg.keepalive && r->reqs && r->connects)
        printf("  Connections   %s opened · %.1f requests per connection\n",
               fmt_int(r->connects), (double)r->reqs / (double)r->connects);

    printf("\n  Latency (ms)       min      avg    stdev       p50       p75       p90       p95       p99     p99.9    p99.99       max\n");
    print_lat_row(cfg.rate > 0 ? "corrected" : "total", r->lat, r->censored);
    if (cfg.rate > 0) print_lat_row("service", r->svc, 0);
    print_lat_row("connect", r->conn, 0);
    print_lat_row("ttfb", r->ttfb, 0);
    if (r->lat_timeout->total)  print_lat_row("timeouts", r->lat_timeout, r->censored_timeout);
    if (r->lat_overrun->total)  print_lat_row("overruns", r->lat_overrun, r->censored_overrun);
    if (r->censored)
        printf("  (>= marks values inside the %s timed-out / overrun requests: real latency is at least that)\n",
               fmt_int(r->censored));
    if (cfg.rate > 0)
        printf("  (open-loop: 'corrected' is measured from the intended send time, so stalls are not hidden)\n");

    printf("\n  Client CPU    avg %.0f%% · max %.0f%% per thread%s\n", r->cpu_avg * 100, r->cpu_max * 100,
           r->cpu_max > 0.90 ? "   ⚠ the load generator may be the bottleneck" : "");
    if (r->stall_secs) {
        printf("  Stalls        %d s below %.0f%% of %s req/s (longest %d s):", r->stall_secs, STALL_FACTOR * 100,
               fmt_int((unsigned long long)(cfg.rate > 0 ? cfg.rate : r->median_rps)), r->stall_longest);
        for (int i = 0; i < r->nstall_list; i++)
            printf(" [%ds: %s]", r->stall_list[i], fmt_int((unsigned long long)r->stall_rps[i]));
        printf("\n");
    } else printf("  Stalls        none (median %s req/s)\n", fmt_int((unsigned long long)r->median_rps));
    if (r->have_srv && r->srv_end.ok) {
        printf("  Server        threads %d → %d (peak %d) · RSS %.1f → %.1f MB (peak %.1f) · fds %d → %d\n",
               r->srv_start.threads, r->srv_end.threads, r->srv_thr_peak,
               r->srv_start.rss_mb, r->srv_end.rss_mb, r->srv_rss_peak,
               r->srv_start.fds, r->srv_end.fds);
        printf("  RSS slope     %+.2f MB/s over the last %ds%s\n",
               r->rss_slope_end, RSS_SLOPE_WINDOW,
               r->rss_slope_end > cfg.rss_leak_threshold
                   ? "   ⚠ possible leak (flagged as RSS-GROWING)" : "");
    }
    if (r->net_before && r->net_after) {
        printf("  Network       %s counters (%s):", cfg.net_iface, r->net_shaped ? "SHAPED" : "no shaping");
        int shown = 0;
        for (int i = 0; i < r->nnet; i++) {
            if (!net_is_interesting(r->net_after[i].name) ||
                r->net_after[i].val < r->net_before[i].val) continue;
            uint64_t d = r->net_after[i].val - r->net_before[i].val;
            if (d && shown < 8) { printf(" %s +%s", r->net_after[i].name, fmt_int(d)); shown++; }
        }
        if (!shown) printf(" no counter moved");
        printf("\n");
        if (r->net_shaped)
            printf("                AWS limited this client: the result measures the instance allowance, not the server.\n");
    }
    printf("  Verdict       %s\n", r->flags);
}

static void print_summary(Round* rs, int n) {
    printf("\n  ╭──────────────────────────────────────────────────────────────────────────────╮\n");
    printf("  │  ROUNDS SUMMARY                                                              │\n");
    printf("  ╰──────────────────────────────────────────────────────────────────────────────╯\n");
    printf("  %5s %10s %9s %9s %8s", "round", "req/s", "p99 ms", "max ms", "err%");
    if (cfg.nwatch > 0) printf(" %8s %9s %7s", "srv thr", "rss MB", "fds");
    printf("  verdict\n");
    for (int i = 0; i < n; i++) {
        Round* r = &rs[i];
        double attempts = (double)(r->reqs + r->errs - r->http_errs);
        char b[32], m[32];
        printf("  %5d %10s %9s %9s %8.3f", r->round, fmt_int((unsigned long long)r->rps),
               cell(b, sizeof(b), hist_pct(r->lat, 99), pct_censored(r->censored, r->lat->total, 99)),
               cell(m, sizeof(m), r->lat->max, r->censored > 0),
               attempts > 0 ? 100.0 * (double)r->errs / attempts : 0);
        if (cfg.nwatch > 0) printf(" %8d %9.1f %7d", r->srv_end.threads, r->srv_end.rss_mb, r->srv_end.fds);
        printf("  %s\n", r->flags);
    }
    if (n > 1) {
        Round *a = &rs[0], *z = &rs[n - 1];
        printf("\n  Drift first → last:  req/s %+.1f%%", a->rps > 0 ? 100.0 * (z->rps - a->rps) / a->rps : 0);
        if (cfg.nwatch > 0 && a->srv_end.ok && z->srv_end.ok) {
            printf(" · server threads %+d · RSS %+.1f MB (peak %+.1f MB) · fds %+d",
                   z->srv_end.threads - a->srv_end.threads,
                   z->srv_end.rss_mb - a->srv_end.rss_mb,
                   z->srv_rss_peak - a->srv_rss_peak,
                   z->srv_end.fds - a->srv_end.fds);
            if (z->srv_end.threads - a->srv_end.threads > 16 || z->srv_end.rss_mb - a->srv_end.rss_mb > 64)
                printf("\n  ⚠ the server keeps growing between rounds (threads or memory are not being released)");
        }
        printf("\n");
    }
}

static void json_str(FILE* f, const char* s) {
    fputc('"', f);
    for (; *s; s++) {
        if (*s == '"' || *s == '\\') { fputc('\\', f); fputc(*s, f); }
        else if ((unsigned char)*s < 0x20) fprintf(f, "\\u%04x", *s);
        else fputc(*s, f);
    }
    fputc('"', f);
}
static void json_hist(FILE* f, const char* name, const Hist* h, uint64_t censored) {
    static const double P[] = { 50, 75, 90, 95, 99, 99.9, 99.99 };
    static const char* N[] = { "p50", "p75", "p90", "p95", "p99", "p999", "p9999" };
    fprintf(f, "\"%s\":{\"count\":%" PRIu64 ",\"min\":%" PRIu64 ",\"mean\":%.1f,\"stdev\":%.1f",
            name, h->total, h->total ? h->min : 0, hist_mean(h), hist_stdev(h));
    for (int i = 0; i < 7; i++) fprintf(f, ",\"%s\":%" PRIu64, N[i], hist_pct(h, P[i]));
    fprintf(f, ",\"max\":%" PRIu64 ",\"p99_censored\":%s}",
            h->max, pct_censored(censored, h->total, 99) ? "true" : "false");
}

static void write_json(const char* path, Round* rs, int n) {
    FILE* f = strcmp(path, "-") ? fopen(path, "w") : stdout;
    if (!f) { perror(path); return; }
    fprintf(f, "{\"tool\":\"nergal\",\"version\":\"" VERSION "\",\"config\":{\"url\":");
    json_str(f, cfg.url);
    fprintf(f, ",\"connections\":%d,\"threads\":%d,\"duration_s\":%.1f,\"warmup_s\":%.1f,"
               "\"timeout_s\":%.1f,\"mode\":\"%s\",\"rate\":%.0f,\"keepalive\":%s,\"miss_ratio\":%.3f},\"rounds\":[",
            cfg.conns, cfg.threads, cfg.duration, cfg.warmup, cfg.timeout,
            cfg.rate > 0 ? "open-loop" : "closed-loop", cfg.rate,
            cfg.keepalive ? "true" : "false", cfg.miss_ratio);
    for (int i = 0; i < n; i++) {
        Round* r = &rs[i];
        fprintf(f, "%s{\"round\":%d,\"elapsed_s\":%.3f,\"requests\":%" PRIu64 ",\"errors\":%" PRIu64
                   ",\"rps\":%.1f,\"mbps\":%.3f,",
                i ? "," : "", r->round, r->elapsed, r->reqs, r->errs, r->rps,
                (double)r->bytes / r->elapsed / 1048576.0);
        json_hist(f, "latency_us", r->lat, r->censored); fputc(',', f);
        json_hist(f, "connect_us", r->conn, 0);          fputc(',', f);
        json_hist(f, "ttfb_us",    r->ttfb, 0);
        if (cfg.rate > 0) { fputc(',', f); json_hist(f, "service_us", r->svc, 0); }
        if (r->lat_timeout->total) { fputc(',', f); json_hist(f, "timeout_us", r->lat_timeout, r->censored_timeout); }
        if (r->lat_overrun->total) { fputc(',', f); json_hist(f, "overrun_us", r->lat_overrun, r->censored_overrun); }
        fprintf(f, ",\"status\":{\"2xx\":%" PRIu64 ",\"3xx\":%" PRIu64 ",\"4xx\":%" PRIu64
                   ",\"429\":%" PRIu64 ",\"5xx\":%" PRIu64 ",\"503\":%" PRIu64 ",\"other\":%" PRIu64 "}",
                r->st[2], r->st[3], r->st[4], r->st429, r->st[5], r->st503, r->st[0] + r->st[1]);
        fprintf(f, ",\"transport_errors\":{\"connect\":%" PRIu64 ",\"refused\":%" PRIu64 ",\"ports\":%" PRIu64
                   ",\"fd\":%" PRIu64 ",\"timeout\":%" PRIu64 ",\"reset\":%" PRIu64 ",\"eof\":%" PRIu64
                   ",\"parse\":%" PRIu64 ",\"write\":%" PRIu64 ",\"other\":%" PRIu64 ",\"overrun\":%" PRIu64 "}",
                r->e_connect, r->e_refused, r->e_ports, r->e_fd, r->e_timeout, r->e_reset,
                r->e_eof, r->e_parse, r->e_write, r->e_other, r->e_overrun);
        fprintf(f, ",\"client_cpu\":{\"avg\":%.3f,\"max\":%.3f},\"stalls\":{\"seconds\":%d,\"longest\":%d,"
                   "\"median_rps\":%.1f}",
                r->cpu_avg, r->cpu_max, r->stall_secs, r->stall_longest, r->median_rps);
        if (r->have_srv)
            fprintf(f, ",\"server\":{\"threads_start\":%d,\"threads_end\":%d,\"threads_peak\":%d,"
                       "\"rss_start_mb\":%.1f,\"rss_end_mb\":%.1f,\"rss_peak_mb\":%.1f,"
                       "\"fds_start\":%d,\"fds_end\":%d,\"rss_slope_end_mbps\":%.3f}",
                    r->srv_start.threads, r->srv_end.threads, r->srv_thr_peak,
                    r->srv_start.rss_mb, r->srv_end.rss_mb, r->srv_rss_peak,
                    r->srv_start.fds, r->srv_end.fds, r->rss_slope_end);
        if (r->net_before && r->net_after) {
            fprintf(f, ",\"network\":{\"shaped_packets\":%" PRIu64 ",\"counters\":{", r->net_shaped);
            int first = 1;
            for (int j = 0; j < r->nnet; j++) {
                if (r->net_after[j].val < r->net_before[j].val ||
                    !net_is_interesting(r->net_after[j].name)) continue;
                uint64_t d = r->net_after[j].val - r->net_before[j].val;
                if (!d) continue;
                fprintf(f, "%s\"%s\":%" PRIu64, first ? "" : ",", r->net_after[j].name, d);
                first = 0;
            }
            fprintf(f, "}}");
        }
        fprintf(f, ",\"verdict\":");
        json_str(f, r->flags);
        fprintf(f, ",\"timeline\":[");
        for (int j = 0; j < r->nrows; j++) {
            TlRow* x = &r->rows[j];
            fprintf(f, "%s{\"sec\":%d,\"warmup\":%s,\"rps\":%.1f,\"errors_ps\":%.1f,\"mbps\":%.3f,"
                       "\"avg_ms\":%.3f,\"max_ms\":%.3f,\"conns\":%" PRIu64,
                    j ? "," : "", x->sec, x->warm ? "true" : "false", x->rps, x->err_ps,
                    x->mbps, x->avg_ms, x->max_ms, x->active);
            if (r->have_srv && x->srv.ok)
                fprintf(f, ",\"srv_cores\":%.2f,\"srv_threads\":%d,\"srv_rss_mb\":%.1f,\"srv_fds\":%d",
                        x->srv.cores, x->srv.threads, x->srv.rss_mb, x->srv.fds);
            fputc('}', f);
        }
        fprintf(f, "]}");
    }
    fprintf(f, "]}\n");
    if (f != stdout) fclose(f);
}

static void write_csv(const char* path, Round* rs, int n) {
    FILE* f = fopen(path, "w");
    if (!f) { perror(path); return; }
    fprintf(f, "round,sec,warmup,rps,errors_ps,mbps,avg_ms,max_ms,conns,srv_cores,srv_threads,srv_rss_mb,srv_fds\n");
    for (int i = 0; i < n; i++)
        for (int j = 0; j < rs[i].nrows; j++) {
            TlRow* x = &rs[i].rows[j];
            fprintf(f, "%d,%d,%d,%.1f,%.1f,%.3f,%.3f,%.3f,%" PRIu64 ",%.2f,%d,%.1f,%d\n",
                    rs[i].round, x->sec, x->warm, x->rps, x->err_ps, x->mbps, x->avg_ms,
                    x->max_ms, x->active, x->srv.cores, x->srv.threads, x->srv.rss_mb, x->srv.fds);
        }
    fclose(f);
}

static void write_hgrm(const char* path, const Hist* h) {
    FILE* f = fopen(path, "w");
    if (!f) { perror(path); return; }
    fprintf(f, "       Value     Percentile TotalCount 1/(1-Percentile)\n\n");
    if (h->total) {
        double p = 0;
        while (p < 100.0) {
            uint64_t v = hist_pct(h, p);
            uint64_t cum = 0;
            for (int i = 0; i < H_COUNTS; i++) {
                if (hist_hi(i) > v) break;
                cum += h->counts[i];
            }
            fprintf(f, "%12.3f %2.12f %10" PRIu64 " %14.2f\n",
                    (double)v / 1000.0, p / 100.0, cum,
                    p < 100 ? 1.0 / (1.0 - p / 100.0) : INFINITY);
            if (p >= 99.9999) break;
            p = (p < 50) ? p + 1.0 : p + (100.0 - p) / 2.0;
        }
        fprintf(f, "%12.3f %2.12f %10" PRIu64 " %14s\n",
                (double)h->max / 1000.0, 1.0, h->total, "inf");
    }
    fprintf(f, "#[Mean    = %12.3f, StdDeviation   = %12.3f]\n",
            hist_mean(h) / 1000.0, hist_stdev(h) / 1000.0);
    fprintf(f, "#[Max     = %12.3f, Total count    = %12" PRIu64 "]\n",
            (double)h->max / 1000.0, h->total);
    fclose(f);
}

// ============================================================================
// 11. Setup: URL, targets, system limits, preflight
// ============================================================================
static int parse_url(const char* url) {
    snprintf(cfg.url, sizeof(cfg.url), "%s", url);
    const char* p = url;
    if (!strncmp(p, "https://", 8)) {
        fprintf(stderr, "nergal: https is not supported (plain HTTP only); use the HTTP listener\n");
        return -1;
    }
    if (!strncmp(p, "http://", 7)) p += 7;
    const char* slash = strchr(p, '/');
    size_t hl = slash ? (size_t)(slash - p) : strlen(p);
    char hostport[HOST_MAX];
    if (hl == 0 || hl >= sizeof(hostport)) return -1;
    memcpy(hostport, p, hl);
    hostport[hl] = 0;
    cfg.port = 80;
    char* hp = hostport;
    if (*hp == '[') {
        char* rb = strchr(hp, ']');
        if (!rb) return -1;
        *rb = 0;
        snprintf(cfg.host, sizeof(cfg.host), "%s", hp + 1);
        if (rb[1] == ':') cfg.port = atoi(rb + 2);
        int w = snprintf(cfg.host_hdr, sizeof(cfg.host_hdr), "[%s]:%d", cfg.host, cfg.port);
        if (w < 0 || w >= (int)sizeof(cfg.host_hdr)) return -1;
    } else {
        char* colon = strrchr(hp, ':');
        if (colon) { *colon = 0; cfg.port = atoi(colon + 1); }
        snprintf(cfg.host, sizeof(cfg.host), "%s", hp);
        if (cfg.port == 80) {
            int w = snprintf(cfg.host_hdr, sizeof(cfg.host_hdr), "%s", cfg.host);
            if (w < 0 || w >= (int)sizeof(cfg.host_hdr)) return -1;
        } else {
            int w = snprintf(cfg.host_hdr, sizeof(cfg.host_hdr), "%s:%d", cfg.host, cfg.port);
            if (w < 0 || w >= (int)sizeof(cfg.host_hdr)) return -1;
        }
    }
    if (cfg.port <= 0 || cfg.port > 65535) return -1;
    cfg.targets = calloc(1, sizeof(Target));
    cfg.ntargets = 1;
    snprintf(cfg.targets[0].method, sizeof(cfg.targets[0].method), "%s", "GET");
    snprintf(cfg.targets[0].path,   sizeof(cfg.targets[0].path),   "%s", slash ? slash : "/");
    cfg.targets[0].weight = 1;
    return 0;
}

static int resolve_target(void) {
    struct addrinfo hints, *res;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family   = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    char ps[16];
    snprintf(ps, sizeof(ps), "%d", cfg.port);
    int rc = getaddrinfo(cfg.host, ps, &hints, &res);
    if (rc != 0) {
        fprintf(stderr, "nergal: cannot resolve %s: %s\n", cfg.host, gai_strerror(rc));
        return -1;
    }
    memcpy(&cfg.addr, res->ai_addr, res->ai_addrlen);
    cfg.addrlen = res->ai_addrlen;
    cfg.family  = res->ai_family;
    void* a = cfg.family == AF_INET ? (void*)&((struct sockaddr_in*)&cfg.addr)->sin_addr
                                    : (void*)&((struct sockaddr_in6*)&cfg.addr)->sin6_addr;
    inet_ntop(cfg.family, a, cfg.ipstr, sizeof(cfg.ipstr));

    if (cfg.family == AF_INET) {
        uint32_t ip = ntohl(((struct sockaddr_in*)&cfg.addr)->sin_addr.s_addr);
        cfg.is_loopback = (ip >> 24 == 127);
    } else if (cfg.family == AF_INET6) {
        cfg.is_loopback = (memcmp(&((struct sockaddr_in6*)&cfg.addr)->sin6_addr, &in6addr_loopback,
                                  sizeof(struct in6_addr)) == 0);
    } else cfg.is_loopback = 0;
    freeaddrinfo(res);
    return 0;
}

static int load_paths(const char* file) {
    FILE* f = fopen(file, "r");
    if (!f) { perror(file); return -1; }
    free(cfg.targets);
    cfg.targets = NULL; cfg.ntargets = 0;
    char line[2048];
    int cap = 0;
    while (fgets(line, sizeof(line), f)) {
        char* s = line;
        while (isspace((unsigned char)*s)) s++;
        if (!*s || *s == '#') continue;
        s[strcspn(s, "\r\n")] = 0;
        char* t[3] = { NULL, NULL, NULL };
        int nt = 0;
        for (char* tok = strtok(s, " \t"); tok && nt < 3; tok = strtok(NULL, " \t")) t[nt++] = tok;
        Target tg;
        memset(&tg, 0, sizeof(tg));
        tg.weight = 1;
        snprintf(tg.method, sizeof(tg.method), "GET");
        int wi = 1;
        if (t[1] && t[1][0] == '/' && isupper((unsigned char)t[0][0])) {
            snprintf(tg.method, sizeof(tg.method), "%s", t[0]);
            snprintf(tg.path,   sizeof(tg.path),   "%s", t[1]);
            wi = 2;
        } else if (t[0]) {
            snprintf(tg.path, sizeof(tg.path), "%s", t[0]);
        } else continue;
        if (t[wi] && atoi(t[wi]) > 0) tg.weight = atoi(t[wi]);
        tg.is_head = !strcmp(tg.method, "HEAD");
        if (cfg.ntargets == cap) {
            cap = cap ? cap * 2 : 16;
            cfg.targets = realloc(cfg.targets, (size_t)cap * sizeof(Target));
        }
        cfg.targets[cfg.ntargets++] = tg;
    }
    fclose(f);
    if (!cfg.ntargets) {
        fprintf(stderr, "nergal: %s has no usable paths\n", file);
        return -1;
    }
    return 0;
}

static int read_file(const char* path, char** out, size_t* len) {
    FILE* f = fopen(path, "rb");
    if (!f) { perror(path); return -1; }
    fseek(f, 0, SEEK_END);
    long sz = ftell(f);
    fseek(f, 0, SEEK_SET);
    if (sz < 0 || sz > 16 * 1024 * 1024) {
        fclose(f);
        fprintf(stderr, "nergal: %s too large (max 16 MB)\n", path);
        return -1;
    }
    *out = malloc((size_t)sz + 1);
    *len = fread(*out, 1, (size_t)sz, f);
    fclose(f);
    return 0;
}

static void parse_cpu_list(const char* s) {
    char* dup = strdup(s);
    for (char* tok = strtok(dup, ","); tok; tok = strtok(NULL, ",")) {
        int a = atoi(tok), b = a;
        char* dash = strchr(tok, '-');
        if (dash) b = atoi(dash + 1);
        for (int c = a; c <= b && c < CPU_SETSIZE && cfg.ncpus < CPU_SETSIZE; c++)
            cfg.cpu_list[cfg.ncpus++] = c;
    }
    free(dup);
}

static void allowed_cpus(void) {
    cpu_set_t s;
    CPU_ZERO(&s);
    sched_getaffinity(0, sizeof(s), &s);
    cfg.ncpus = 0;
    for (int c = 0; c < CPU_SETSIZE; c++)
        if (CPU_ISSET(c, &s)) cfg.cpu_list[cfg.ncpus++] = c;
}

static void filter_cpus_to_allowed(void) {
    cpu_set_t s;
    CPU_ZERO(&s);
    sched_getaffinity(0, sizeof(s), &s);
    int n = 0;
    for (int i = 0; i < cfg.ncpus; i++)
        if (cfg.cpu_list[i] < CPU_SETSIZE && CPU_ISSET(cfg.cpu_list[i], &s))
            cfg.cpu_list[n++] = cfg.cpu_list[i];
    if (n == 0) {
        fprintf(stderr, "nergal: none of the requested CPUs are in the allowed set; falling back to all allowed CPUs\n");
        allowed_cpus();
    } else cfg.ncpus = n;
}

static int check_limits(void) {
    struct rlimit rl;
    long need = (long)cfg.conns + (long)cfg.threads * 2 + 64;
    if (getrlimit(RLIMIT_NOFILE, &rl) == 0) {
        if (rl.rlim_cur < rl.rlim_max) {
            rl.rlim_cur = rl.rlim_max;
            setrlimit(RLIMIT_NOFILE, &rl);
            getrlimit(RLIMIT_NOFILE, &rl);
        }
        if ((long)rl.rlim_cur < need) {
            fprintf(stderr, "nergal: open-files limit is %lu but %ld are needed. "
                            "Raise it (ulimit -n %ld) or lower -c.\n",
                    (unsigned long)rl.rlim_cur, need, need);
            return -1;
        }
    }
    long lo = 32768, hi = 60999;
    FILE* f = fopen("/proc/sys/net/ipv4/ip_local_port_range", "r");
    if (f) {
        if (fscanf(f, "%ld %ld", &lo, &hi) != 2) { lo = 32768; hi = 60999; }
        fclose(f);
    }
    long ports = (hi - lo + 1) * (cfg.nbind > 0 ? cfg.nbind : 1);
    if (cfg.conns > ports) {
        fprintf(stderr, "nergal: %d connections need %d distinct source ports to one server address, "
                        "but only %ld are available (ip_local_port_range %ld-%ld × %d source IPs). "
                        "Use --bind-ips with more addresses or widen the range: "
                        "sysctl -w net.ipv4.ip_local_port_range=\"1024 65535\"\n",
                cfg.conns, cfg.conns, ports, lo, hi, cfg.nbind > 0 ? cfg.nbind : 1);
        return -1;
    }
    if (!cfg.keepalive && cfg.conns > (int)(ports * 8 / 10))
        fprintf(stderr, "nergal: warning: %d connections use over 80%% of the %ld source ports; "
                        "connect failures (EADDRNOTAVAIL) are likely\n", cfg.conns, ports);
    return 0;
}

static int preflight(void) {
    int fd = socket(cfg.family, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) { perror("preflight socket"); return -1; }
    uint64_t t0 = now_ns();
    int rc = connect(fd, (struct sockaddr*)&cfg.addr, cfg.addrlen);
    if (rc < 0 && errno != EINPROGRESS) {
        fprintf(stderr, "nergal: preflight connect to %s:%d failed: %s\n", cfg.ipstr, cfg.port, strerror(errno));
        close(fd);
        return -1;
    }
    struct pollfd pf = { fd, POLLOUT, 0 };
    if (poll(&pf, 1, 5000) <= 0) {
        fprintf(stderr, "nergal: preflight connect timed out (%s:%d)\n", cfg.ipstr, cfg.port);
        close(fd);
        return -1;
    }
    int err = 0; socklen_t el = sizeof(err);
    getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &el);
    if (err) {
        fprintf(stderr, "nergal: preflight connect to %s:%d failed: %s\n", cfg.ipstr, cfg.port, strerror(err));
        close(fd);
        return -1;
    }
    double connect_ms = (double)(now_ns() - t0) / 1e6;

    char* req = malloc(cfg.max_req_len + 64);
    size_t len = build_request(req, cfg.max_req_len, &cfg.targets[0], 0);
    uint64_t t1 = now_ns();
    if (send(fd, req, len, MSG_NOSIGNAL) != (ssize_t)len) {
        fprintf(stderr, "nergal: preflight send failed\n");
        close(fd); free(req);
        return -1;
    }
    free(req);

    Conn c;
    memset(&c, 0, sizeof(c));
    parse_reset(&c, cfg.targets[0].is_head);
    char buf[8192];
    uint64_t bytes = 0;
    uint64_t first_byte_ns = 0;
    bool eof = false;
    bool has_ct = false;
    char srv_header[64] = "";
    while (c.ps != P_DONE && c.ps != P_ERROR) {
        pf.events = POLLIN;
        if (poll(&pf, 1, 5000) <= 0) {
            fprintf(stderr, "nergal: preflight: no response within 5 s\n");
            close(fd);
            return -1;
        }
        ssize_t r = recv(fd, buf, sizeof(buf), 0);
        if (r == 0) { eof = true; break; }
        if (r < 0) { if (errno == EAGAIN || errno == EINTR) continue; break; }
        if (!first_byte_ns) first_byte_ns = now_ns();
        if (!has_ct) has_ct = memmem(buf, (size_t)r, "Content-Type:", 13) != NULL;
        if (!srv_header[0]) {
            const char* p = memmem(buf, (size_t)r, "Server:", 7);
            if (p) {
                const char* e = memchr(p, '\r', (size_t)r - (size_t)(p - buf));
                if (e) {
                    size_t sl = (size_t)(e - (p + 7));
                    while (sl && p[7] == ' ') { p++; sl--; }
                    if (sl > 60) sl = 60;
                    memcpy(srv_header, p + 7, sl);
                    srv_header[sl] = 0;
                }
            }
        }
        bytes += (uint64_t)r;
        parse_feed(&c, buf, (size_t)r);
    }
    double rtt_ms = first_byte_ns ? (double)(first_byte_ns - t1) / 1e6 : 0;
    double total_ms = (double)(now_ns() - t1) / 1e6;
    close(fd);
    if (c.ps == P_ERROR || (c.ps != P_DONE && !(eof && c.ps == P_BODY_EOF))) {
        fprintf(stderr, "nergal: preflight: the target did not return a valid HTTP/1.x response\n");
        return -1;
    }
    printf("  Preflight     %s:%d · connect %.2f ms · ttfb %.2f ms · total %.2f ms · HTTP %d · %s B · %s\n",
           cfg.ipstr, cfg.port, connect_ms, rtt_ms, total_ms, c.status, fmt_int(bytes),
           c.conn_close ? "server closes the connection after the response"
                        : "server keeps the connection open");
    if (srv_header[0])     printf("  Server hdr    %s\n", srv_header);
    if (bytes < 100 && c.status < 300)
        printf("  ⚠ response is only %" PRIu64 " B — check the endpoint returns what you expect\n", bytes);
    if (rtt_ms > 1000)
        printf("  ⚠ TTFB is %.0f ms — the server is unusually slow before the body\n", rtt_ms);
    if (!has_ct && c.status < 300 && bytes > 0)
        printf("  ⚠ no Content-Type header in the response\n");
    if (c.status >= 400)
        printf("  ⚠ the target answers HTTP %d: every request will count as an error\n", c.status);
    if (c.status >= 300 && c.status < 400)
        printf("  ⚠ the target redirects (HTTP %d); redirects are not followed\n", c.status);
    if (cfg.keepalive && c.conn_close) {
        printf("  ⚠ -k requested but the server closes after each response\n");
        printf("  → continuing WITHOUT -k (server does not support keep-alive)\n");
        cfg.keepalive = 0;
    }
    if (!cfg.keepalive && !c.conn_close)
        printf("  Note          the server would keep connections open; Nergal sends Connection: close "
               "(use -k to reuse them)\n");
    return 0;
}

// ============================================================================
// 12. CLI
// ============================================================================
static void usage(const char* p) {
    printf(
"Nergal " VERSION " — load, stress and latency tester for Ereshkigal\n\n"
"Usage: %s [options] URL\n\n"
"Load\n"
"  -c, --connections N    concurrent connections (default 100)\n"
"  -t, --threads N        worker threads (default: allowed CPUs; 'auto' = all allowed)\n"
"  -d, --duration T       measured time: 30, 30s, 5m, 1h (default 10s)\n"
"      --warmup T         run first, excluded from the results (default 0)\n"
"      --warmup-auto      extend the warm-up until the server RSS and the\n"
"                         throughput have been stable for --warmup-stable s\n"
"      --warmup-stable T  stability window for --warmup-auto (default 5s)\n"
"      --warmup-max T     hard cap for --warmup-auto (default 60s)\n"
"      --warmup-tolerance MBPS\n"
"                         RSS tolerance for --warmup-auto (default 5 MB/s)\n"
"      --warmup-tolerance-rps P\n"
"                         RPS tolerance for --warmup-auto, 0..1 (default 0.05)\n"
"      --ramp T           open the connections gradually over T\n"
"  -R, --rate N           open-loop: N requests/s in total; latency is measured from the\n"
"                         intended send time (corrects coordinated omission)\n"
"  -k, --keep-alive       reuse connections (default: one connection per request)\n"
"      --rounds N         repeat the whole test N times (default 1) and compare them\n"
"      --round-pause T    pause between rounds (default 2s)\n\n"
"Request\n"
"  -X, --method M         GET (default), POST, PUT, HEAD ...\n"
"  -i, --head             same as -X HEAD\n"
"  -H, --header 'K: V'    extra header (repeatable)\n"
"  -b, --body STR         request body        --body-file FILE   body from a file\n"
"      --paths FILE       weighted paths, one per line: [METHOD] /path [weight]\n"
"      --miss-ratio P     fraction 0..1 of requests with a unique query string (cache misses)\n\n"
"Client\n"
"      --timeout T        per-request timeout (default 10s); timeouts are censored samples\n"
"      --bind-ips A,B,..  round-robin source addresses (passes the ephemeral-port limit)\n"
"      --pin              pin worker threads to the allowed CPUs\n"
"      --cpus LIST        pin to a CPU list, e.g. 0-7 or 2,4,6\n\n"
"Observe\n"
"      --watch PID|NAME[,PID|NAME...]\n"
"                         sample one or more local servers each second: CPU cores,\n"
"                         threads, RSS, fds. System processes (PID <= 2) are skipped.\n"
"      --rss-leak-threshold MBPS\n"
"                         RSS slope above this is flagged RSS-GROWING (default 2.0)\n"
"      --net-stats IF     NIC/ENA counters before and after (IF or 'auto'); flags AWS shaping\n"
"      --json FILE|-      full machine-readable result     --csv FILE   per-second timeline\n"
"      --hgrm FILE        HdrHistogram percentile distribution (ms)\n"
"  -q, --quiet            no per-second timeline\n"
"      --no-preflight     skip the single-request check\n"
"      --max-error-pct P  errors above P%% flag the round (default 1)\n"
"      --fail-on-errors   exit with status 2 when a round is flagged\n"
"      --fail-on-flag L   exit with status 2 when a round has one of these verdicts\n"
"                         (comma-separated, e.g. CLIENT-BOUND,STALL,RSS-GROWING)\n"
"  -h, --help  -V, --version\n\n"
"Examples\n"
"  %s -c 1000 -t 8 -d 20s --warmup 5s -k --watch ezmu_httpd http://10.0.0.5:8080/\n"
"  %s -c 20000 -R 100000 -d 30s --net-stats auto --json run.json http://10.0.0.5/index.html\n"
"  %s -c 500 -k --rounds 5 --watch ezmu_httpd http://127.0.0.1:8080/   # thread/memory accumulation\n"
"  %s -c 1000 -t 1 -R 500000 -d 10s -k --fail-on-flag CLIENT-BOUND http://127.0.0.1:8080/  # CI gate\n",
    p, p, p, p, p);
}

enum { O_WARMUP = 1000, O_WARMUP_AUTO, O_WARMUP_STABLE, O_WARMUP_MAX, O_WARMUP_TOL, O_WARMUP_TOL_RPS,
       O_RAMP, O_ROUNDS, O_PAUSE, O_BODYFILE, O_PATHS, O_MISS, O_TIMEOUT, O_BIND, O_PIN, O_CPUS,
       O_WATCH, O_RSS_LEAK, O_NET, O_JSON, O_CSV, O_HGRM, O_NOPRE, O_MAXERR, O_FAIL, O_FAIL_FLAG,
       O_LATENCY };

int main(int argc, char** argv) {
    memset(&cfg, 0, sizeof(cfg));
    cfg.conns            = 100;
    cfg.duration         = 10;
    cfg.timeout          = 10;
    cfg.rounds           = 1;
    cfg.round_pause      = 2;
    cfg.preflight        = 1;
    cfg.max_error_pct    = 1.0;
    cfg.warmup_max       = 60.0;
    cfg.warmup_stable    = 5.0;
    cfg.warmup_rss_tol   = 5.0;
    cfg.warmup_rps_tol   = 0.05;
    cfg.rss_leak_threshold = 2.0;
    cfg.net_iface[0]     = 0;
    char method[16] = "";
    const char* paths_file = NULL;
    const char* body_file  = NULL;
    const char* bind_list  = NULL;
    const char* watch_arg  = NULL;
    const char* net_arg    = NULL;

    static struct option lo[] = {
        {"connections", 1, 0, 'c'}, {"threads", 1, 0, 't'}, {"duration", 1, 0, 'd'}, {"rate", 1, 0, 'R'},
        {"keep-alive",  0, 0, 'k'}, {"method",  1, 0, 'X'}, {"head",     0, 0, 'i'}, {"header", 1, 0, 'H'},
        {"body",        1, 0, 'b'}, {"quiet",   0, 0, 'q'}, {"help",     0, 0, 'h'}, {"version", 0, 0, 'V'},
        {"warmup", 1, 0, O_WARMUP}, {"warmup-auto", 0, 0, O_WARMUP_AUTO},
        {"warmup-stable", 1, 0, O_WARMUP_STABLE}, {"warmup-max", 1, 0, O_WARMUP_MAX},
        {"warmup-tolerance", 1, 0, O_WARMUP_TOL}, {"warmup-tolerance-rps", 1, 0, O_WARMUP_TOL_RPS},
        {"ramp", 1, 0, O_RAMP}, {"rounds", 1, 0, O_ROUNDS}, {"round-pause", 1, 0, O_PAUSE},
        {"body-file", 1, 0, O_BODYFILE}, {"paths", 1, 0, O_PATHS}, {"miss-ratio", 1, 0, O_MISS},
        {"timeout", 1, 0, O_TIMEOUT}, {"bind-ips", 1, 0, O_BIND}, {"pin", 0, 0, O_PIN},
        {"cpus", 1, 0, O_CPUS}, {"watch", 1, 0, O_WATCH}, {"rss-leak-threshold", 1, 0, O_RSS_LEAK},
        {"net-stats", 1, 0, O_NET}, {"json", 1, 0, O_JSON}, {"csv", 1, 0, O_CSV},
        {"hgrm", 1, 0, O_HGRM}, {"no-preflight", 0, 0, O_NOPRE}, {"max-error-pct", 1, 0, O_MAXERR},
        {"fail-on-errors", 0, 0, O_FAIL}, {"fail-on-flag", 1, 0, O_FAIL_FLAG},
        {"latency", 0, 0, O_LATENCY}, {0, 0, 0, 0}
    };
    int opt, threads_arg = 0;
    bool threads_auto = false;
    while ((opt = getopt_long(argc, argv, "c:t:d:R:kX:iH:b:qhV", lo, NULL)) != -1) {
        switch (opt) {
        case 'c': cfg.conns = atoi(optarg); break;
        case 't':
            if (!strcmp(optarg, "auto")) { threads_auto = true; threads_arg = 0; }
            else threads_arg = atoi(optarg);
            break;
        case 'd': if (parse_time_sec(optarg, &cfg.duration) || cfg.duration <= 0) {
                      fprintf(stderr, "bad --duration\n"); return 1; } break;
        case 'R': cfg.rate = atof(optarg); break;
        case 'k': cfg.keepalive = 1; break;
        case 'X': snprintf(method, sizeof(method), "%s", optarg); break;
        case 'i': snprintf(method, sizeof(method), "HEAD"); break;
        case 'H':
            cfg.headers = realloc(cfg.headers, sizeof(char*) * (size_t)(cfg.nheaders + 1));
            cfg.headers[cfg.nheaders++] = optarg;
            if (!strncasecmp(optarg, "host:", 5)) cfg.custom_host = 1;
            if (!strncasecmp(optarg, "user-agent:", 11)) cfg.custom_ua = 1;
            break;
        case 'b': cfg.body = optarg; cfg.body_len = strlen(optarg); break;
        case 'q': cfg.quiet = 1; break;
        case 'h': usage(argv[0]); return 0;
        case 'V': printf("nergal " VERSION "\n"); return 0;
        case O_WARMUP:        if (parse_time_sec(optarg, &cfg.warmup))        { fprintf(stderr, "bad --warmup\n"); return 1; } break;
        case O_WARMUP_AUTO:   cfg.warmup_auto = 1; break;
        case O_WARMUP_STABLE: if (parse_time_sec(optarg, &cfg.warmup_stable)) { fprintf(stderr, "bad --warmup-stable\n"); return 1; } break;
        case O_WARMUP_MAX:    if (parse_time_sec(optarg, &cfg.warmup_max))    { fprintf(stderr, "bad --warmup-max\n");    return 1; } break;
        case O_WARMUP_TOL:    cfg.warmup_rss_tol = atof(optarg); if (cfg.warmup_rss_tol <= 0) cfg.warmup_rss_tol = 5.0; break;
        case O_WARMUP_TOL_RPS:cfg.warmup_rps_tol = atof(optarg); if (cfg.warmup_rps_tol <= 0) cfg.warmup_rps_tol = 0.05; break;
        case O_RAMP:   if (parse_time_sec(optarg, &cfg.ramp))   { fprintf(stderr, "bad --ramp\n");   return 1; } break;
        case O_ROUNDS: cfg.rounds = atoi(optarg); break;
        case O_PAUSE:  if (parse_time_sec(optarg, &cfg.round_pause)) { fprintf(stderr, "bad --round-pause\n"); return 1; } break;
        case O_BODYFILE: body_file = optarg; break;
        case O_PATHS:    paths_file = optarg; break;
        case O_MISS:     cfg.miss_ratio = atof(optarg); break;
        case O_TIMEOUT:  if (parse_time_sec(optarg, &cfg.timeout) || cfg.timeout <= 0) {
                             fprintf(stderr, "bad --timeout\n"); return 1; } break;
        case O_BIND:     bind_list = optarg; break;
        case O_PIN:      cfg.pin = 1; break;
        case O_CPUS:     cfg.pin = 1; cfg.cpus_explicit = 1; parse_cpu_list(optarg); break;
        case O_WATCH:    watch_arg = optarg; break;
        case O_RSS_LEAK:
            cfg.rss_leak_threshold = atof(optarg);
            if (cfg.rss_leak_threshold < 0) {
                cfg.rss_leak_threshold = 2.0;
            }
            break;
        case O_NET:      net_arg = optarg; break;
        case O_JSON:     cfg.json_path = optarg; break;
        case O_CSV:      cfg.csv_path  = optarg; break;
        case O_HGRM:     cfg.hgrm_path = optarg; break;
        case O_NOPRE:    cfg.preflight = 0; break;
        case O_MAXERR:   cfg.max_error_pct = atof(optarg); break;
        case O_FAIL:     cfg.fail_on_errors = 1; break;
        case O_FAIL_FLAG:
            snprintf(cfg.fail_flags, sizeof(cfg.fail_flags), "%s", optarg);
            cfg.has_fail_flags = 1;
            break;
        case O_LATENCY:  break;
        default: usage(argv[0]); return 1;
        }
    }
    if (optind >= argc) { usage(argv[0]); return 1; }
    if (cfg.conns < 1 || cfg.conns > MAX_CONNECTIONS) {
        fprintf(stderr, "nergal: -c must be 1..%d\n", MAX_CONNECTIONS); return 1;
    }
    if (cfg.rounds < 1) cfg.rounds = 1;
    if (cfg.miss_ratio < 0 || cfg.miss_ratio > 1) {
        fprintf(stderr, "nergal: --miss-ratio must be 0..1\n"); return 1;
    }
    if (parse_url(argv[optind]) < 0) { fprintf(stderr, "nergal: invalid URL\n"); return 1; }
    if (paths_file && load_paths(paths_file) < 0) return 1;
    if (body_file  && read_file(body_file, &cfg.body, &cfg.body_len) < 0) return 1;
    for (int i = 0; i < cfg.ntargets; i++) {
        if (method[0] && !paths_file)
            snprintf(cfg.targets[i].method, sizeof(cfg.targets[i].method), "%s", method);
        else if (method[0] && !strcmp(cfg.targets[i].method, "GET"))
            snprintf(cfg.targets[i].method, sizeof(cfg.targets[i].method), "%s", method);
        if (cfg.body_len && !strcmp(cfg.targets[i].method, "GET"))
            snprintf(cfg.targets[i].method, sizeof(cfg.targets[i].method), "POST");
        cfg.targets[i].is_head = !strcmp(cfg.targets[i].method, "HEAD");
        cfg.total_weight += (uint64_t)cfg.targets[i].weight;
    }
    size_t maxpath = 0, hdrs = 0;
    for (int i = 0; i < cfg.ntargets; i++)
        if (strlen(cfg.targets[i].path) > maxpath) maxpath = strlen(cfg.targets[i].path);
    for (int i = 0; i < cfg.nheaders; i++) hdrs += strlen(cfg.headers[i]) + 2;
    cfg.max_req_len = 1024 + maxpath + hdrs + cfg.body_len;

    if (!cfg.cpus_explicit) {
        allowed_cpus();
    } else {
        filter_cpus_to_allowed();
    }
    int allowed = cfg.ncpus > 0 ? cfg.ncpus : 1;
    if (threads_auto) {
        cfg.threads = allowed;
    } else if (threads_arg > 0) {
        cfg.threads = threads_arg;
    } else {
        cfg.threads = allowed;
    }
    if (cfg.threads > MAX_THREADS) cfg.threads = MAX_THREADS;
    if (cfg.threads > cfg.conns)   cfg.threads = cfg.conns;
    if (cfg.rate > 0 && cfg.rate < (double)cfg.threads)
        cfg.threads = (int)cfg.rate > 0 ? (int)cfg.rate : 1;
    if (cfg.threads < 1) cfg.threads = 1;

    if (resolve_target() < 0) return 1;

    if (bind_list) {
        char* dup = strdup(bind_list);
        for (char* tok = strtok(dup, ","); tok && cfg.nbind < MAX_BIND_IPS; tok = strtok(NULL, ",")) {
            struct sockaddr_in*  a4 = (struct sockaddr_in*) &cfg.bind_addrs[cfg.nbind];
            struct sockaddr_in6* a6 = (struct sockaddr_in6*)&cfg.bind_addrs[cfg.nbind];
            if (cfg.family == AF_INET && inet_pton(AF_INET, tok, &a4->sin_addr) == 1) {
                a4->sin_family = AF_INET;
                cfg.bind_lens[cfg.nbind++] = sizeof(*a4);
            } else if (cfg.family == AF_INET6 && inet_pton(AF_INET6, tok, &a6->sin6_addr) == 1) {
                a6->sin6_family = AF_INET6;
                cfg.bind_lens[cfg.nbind++] = sizeof(*a6);
            } else {
                fprintf(stderr, "nergal: bad --bind-ips address '%s'\n", tok);
                free(dup);
                return 1;
            }
        }
        free(dup);
    }

    if (watch_arg) {
        const char* tokens[MAX_WATCH_PIDS];
        int ntok = split_csv(watch_arg, tokens, MAX_WATCH_PIDS);
        for (int i = 0; i < ntok; i++) {
            char tok[64];
            size_t tl = strcspn(tokens[i], ",");
            if (tl > sizeof(tok) - 1) tl = sizeof(tok) - 1;
            memcpy(tok, tokens[i], tl); tok[tl] = 0;
            pid_t pid;
            if (isdigit((unsigned char)tok[0])) pid = (pid_t)atoi(tok);
            else pid = find_pid_by_name(tok);
            if (!pid) {
                fprintf(stderr, "nergal: warning: no local process named '%s'; continuing without it\n", tok);
                continue;
            }
            cfg.watch_pids[cfg.nwatch++] = pid;
            if (i == 0 && !isdigit((unsigned char)tok[0]))
                snprintf(cfg.watch_name, sizeof(cfg.watch_name), "%s", tok);
        }
        if (cfg.nwatch == 0) {
            fprintf(stderr, "nergal: warning: --watch had no usable targets; continuing without server watch\n");
        }
    }
    if (net_arg) {
        if (!strcmp(net_arg, "auto")) {
            if (cfg.is_loopback) {
                fprintf(stderr, "nergal: warning: --net-stats auto skipped (target is loopback)\n");
                net_arg = NULL;
            } else {
                net_autodetect(cfg.net_iface, sizeof(cfg.net_iface));
            }
        } else {
            snprintf(cfg.net_iface, sizeof(cfg.net_iface), "%s", net_arg);
        }
        if (net_arg) {
            NetStat* t; int tn;
            if (!cfg.net_iface[0] || net_read(cfg.net_iface, &t, &tn) < 0) {
                fprintf(stderr, "nergal: warning: no NIC counters available on '%s' "
                                "(ethtool stats unsupported); continuing without them\n",
                        cfg.net_iface[0] ? cfg.net_iface : "?");
                cfg.net_iface[0] = 0;
            } else free(t);
        }
    }
    if (check_limits() < 0) return 1;

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_sigint;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGQUIT, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);

    printf("\n  ╔══════════════════════════════════════════════════════════════════════════════╗\n");
    printf("  ║  NERGAL %s · load, stress and latency tester for Ereshkigal                 ║\n", VERSION);
    printf("  ╚══════════════════════════════════════════════════════════════════════════════╝\n");
    printf("  Target        %s  (%s)\n", cfg.url, cfg.ipstr);
    printf("  Load          %d connections · %d threads · %s%s%s\n", cfg.conns, cfg.threads,
           cfg.rate > 0 ? "open-loop " : "closed-loop",
           cfg.rate > 0 ? fmt_int((unsigned long long)cfg.rate) : "",
           cfg.rate > 0 ? " req/s" : "");
    printf("  Mode          keep-alive %s · timeout %.1fs · %d target path%s%s\n",
           cfg.keepalive ? "ON" : "OFF", cfg.timeout, cfg.ntargets,
           cfg.ntargets == 1 ? "" : "s", cfg.miss_ratio > 0 ? " · cache-miss ratio set" : "");
    printf("  Duration      %.1fs measured%s%s · %d round%s\n", cfg.duration,
           (cfg.warmup > 0 || cfg.warmup_auto) ? " + warm-up " : "",
           cfg.warmup_auto ? "auto" :
             (cfg.warmup > 0 ? fmt_int((unsigned long long)cfg.warmup) : ""),
           cfg.rounds, cfg.rounds == 1 ? "" : "s");
    if (cfg.warmup_auto)
        printf("  Warmup tol    RSS %.1f MB/s · RPS %.1f%% · stable %.1fs · max %.1fs\n",
               cfg.warmup_rss_tol, cfg.warmup_rps_tol * 100, cfg.warmup_stable, cfg.warmup_max);
    if (cfg.pin) printf("  Pinning       %d CPUs (%d..%d)\n", cfg.ncpus,
                        cfg.cpu_list[0], cfg.cpu_list[cfg.ncpus - 1]);
    if (cfg.nbind) printf("  Source IPs    %d (IP_BIND_ADDRESS_NO_PORT)\n", cfg.nbind);
    if (cfg.nwatch) {
        printf("  Watching      ");
        for (int i = 0; i < cfg.nwatch; i++)
            printf("%s%d", i ? "," : "", (int)cfg.watch_pids[i]);
        printf("%s%s\n", cfg.watch_name[0] ? " " : "", cfg.watch_name);
    }
    if (cfg.net_iface[0]) printf("  NIC counters  %s\n", cfg.net_iface);
    if (cfg.rss_leak_threshold != 2.0)
        printf("  RSS threshold %.1f MB/s\n", cfg.rss_leak_threshold);
    if (cfg.preflight && preflight() < 0) return 1;

    Round* rs = calloc((size_t)cfg.rounds, sizeof(Round));
    int done = 0;
    for (int i = 0; i < cfg.rounds && !g_abort; i++) {
        run_round(i + 1, &rs[i]);
        done++;
        if (!g_abort || rs[i].reqs) print_round(&rs[i]);
        if (i + 1 < cfg.rounds && !g_abort) {
            printf("\n  … pausing %.1fs before the next round\n", cfg.round_pause);
            sleep_until(now_ns() + (uint64_t)(cfg.round_pause * 1e9));
        }
    }
    if (done > 1) print_summary(rs, done);
    if (g_abort) printf("\n  Interrupted: partial results above.\n");

    if (cfg.json_path) write_json(cfg.json_path, rs, done);
    if (cfg.csv_path)  write_csv (cfg.csv_path,  rs, done);
    if (cfg.hgrm_path && done) {
        Hist* all = hist_new();
        for (int i = 0; i < done; i++) hist_merge(all, rs[i].lat);
        write_hgrm(cfg.hgrm_path, all);
        free(all);
    }

    int bad = 0, bad_flag = 0;
    const char* flag_tokens[16];
    int nflag_tokens = cfg.has_fail_flags ? split_csv(cfg.fail_flags, flag_tokens, 16) : 0;
    for (int i = 0; i < done; i++) {
        if (strcmp(rs[i].flags, "VALID")) bad = 1;
        if (!cfg.has_fail_flags) continue;
        for (int t = 0; t < nflag_tokens; t++) {
            char tok[32];
            size_t tl = strcspn(flag_tokens[t], ",");
            if (tl > sizeof(tok) - 1) tl = sizeof(tok) - 1;
            memcpy(tok, flag_tokens[t], tl); tok[tl] = 0;
            if (strstr(rs[i].flags, tok)) { bad_flag = 1; break; }
        }
        if (bad_flag) break;
    }
    printf("\n");
    if ((cfg.fail_on_errors && bad) || bad_flag) return 2;
    return 0;
}
