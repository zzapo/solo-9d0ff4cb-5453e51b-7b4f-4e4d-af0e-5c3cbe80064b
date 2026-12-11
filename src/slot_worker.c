/*
 * slot_worker.c —— 老化架槽位子进程（本地 Linux ELF）
 *
 * 职责：
 *   - 启动时通过 prctl(PR_SET_PDEATHSIG, SIGTERM) 挂上"父退急停"。
 *   - 按两段（或多段）升温曲线跑温度：初温 25，逐段叠加温升。
 *   - 首段到温后进入 HOLD 停检，等待控台放行（gate 文件出现）。
 *   - 每 100ms 在"账本锁"内原子写一次自身状态 JSON，供排障网页读取。
 *   - 停检期间接受控台下发的整数温漂脉冲（累计补正末段目标温度）。
 *   - 收到终止信号时 100ms 内落盘 ESTOP（实收信号、停在多少度），不出合格单。
 *   - 全部段位跑完才写合格单并以 0 退出。
 *
 * 直采自锁（排障演示）：
 *   进程是单线程的。HOLD 停检写账本时，控台可异步投递"原样直采"请求
 *   （SIGUSR1）。原样直采回调会再次申请同一把账本锁 —— 持锁线程就是
 *   它自己，于是自锁卡死：放行不再推进、SIGTERM 也只置位不退出，
 *   状态文件里保留"存活线程数=1、持锁线程号=自身"的诊断。只有 SIGKILL
 *   强制回收才能结束进程。这是本页要诊断的第二个典型故障。
 */
#define _GNU_SOURCE
#include <ctype.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

/* 路径均走定长缓冲 + snprintf 安全截断，运行期为短路径，抑制理论截断告警 */
#pragma GCC diagnostic ignored "-Wformat-truncation"

#define TICK_MS        100
#define HEAT_TICKS     20                 /* 每段升温 20 拍 ≈ 2 秒 */
#define MAX_SEG        8
#define PATH_LEN       512
#define STATE_JSON_SZ  4096

#ifndef PR_SET_NAME
#define PR_SET_NAME    15
#endif

#define gettid() ((pid_t)syscall(SYS_gettid))

static volatile sig_atomic_t g_sig = 0;
static void on_term(int sig) { g_sig = sig; }   /* 仅置位，主循环安全落盘 */

/* ---------------- 账本锁 / 异步直采 ---------------- */
/*
 * 单线程子进程写"账本"（状态 JSON）时持有 g_ledger_lock。
 * 异步直采回调（SIGUSR1 置位后，在下一次账本写入临界区内执行）原样地
 * 再次申请同一把锁；持锁者正是本线程，因此必然自锁。这里刻意使用普通
 * 互斥量而不是递归锁，用以复现真实故障。
 */
static pthread_mutex_t g_ledger_lock = PTHREAD_MUTEX_INITIALIZER;
static volatile sig_atomic_t g_sample_req = 0;   /* 异步直采请求（信号置位） */
static volatile sig_atomic_t g_sample_done = 0;
static int g_ledger_writes = 0;                  /* 账本写入笔数（诊断） */
static int g_lock_holder_tid = 0;                /* 当前持锁线程号（0=未持锁） */

enum { SAMPLE_NONE = 0, SAMPLE_ARMED = 1, SAMPLE_DEADLOCK = 2 };
static const char *SAMPLE_NAME[] = { "NONE", "ARMED", "DEADLOCK" };

static void on_direct_sample(int sig) {
    (void)sig;
    g_sample_req = 1;   /* 异步直采：只置位，实际重入发生在账本临界区 */
}

enum { PHASE_HEAT1 = 0, PHASE_HOLD, PHASE_HEAT2, PHASE_DONE, PHASE_ESTOP };
static const char *PHASE_NAME[] = { "HEAT1", "HOLD", "HEAT2", "DONE", "ESTOP" };

struct worker {
    int  slot;
    int  init_temp;
    int  nseg;
    int  segments[MAX_SEG];
    int  targets[MAX_SEG];
    char state_path[PATH_LEN];
    char gate_path[PATH_LEN];
    char report_dir[PATH_LEN];
    char comp_path[PATH_LEN];      /* 控台下发的温漂补正文件 */
    int  ready_fd;                 /* 握手管道：prctl 完成后写一个字节 */
    int  hold_first;               /* 首段到温后是否停检等放行 */
    int  phase;
    int  temp;
    int  term_sig;
    int  exit_code;
    int  sample_state;             /* SAMPLE_NONE / ARMED / DEADLOCK */
    int  temp_comp;                /* 累计温漂补正 */
    int  pulse_count;              /* 已接收脉冲笔数 */
    int  base_final;               /* 未补正前的末段目标 */
    int  final_target;             /* 补正后的末段目标 */
    char report_path[PATH_LEN];
};

static long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static const char *sig_name(int sig) {
    switch (sig) {
        case SIGHUP:  return "SIGHUP";
        case SIGINT:  return "SIGINT";
        case SIGQUIT: return "SIGQUIT";
        case SIGKILL: return "SIGKILL";
        case SIGTERM: return "SIGTERM";
        case SIGUSR1: return "SIGUSR1";
        default:      return "SIGOTHER";
    }
}

static int self_thread_count(void) {
    DIR *d = opendir("/proc/self/task");
    if (!d) return 1;
    int n = 0;
    struct dirent *de;
    while ((de = readdir(d))) if (de->d_name[0] != '.') n++;
    closedir(d);
    return n < 1 ? 1 : n;
}

/* 极简整数字段取值（状态/补正文件均自产，格式可控） */
static int file_json_int(const char *buf, const char *key, int dflt) {
    char pat[64];
    snprintf(pat, sizeof(pat), "\"%s\"", key);
    const char *p = strstr(buf, pat);
    if (!p) return dflt;
    p = strchr(p + strlen(pat), ':');
    if (!p) return dflt;
    p++;
    while (*p == ' ' || *p == '\t') p++;
    int neg = 0;
    if (*p == '-') { neg = 1; p++; }
    if (*p < '0' || *p > '9') return dflt;
    int v = atoi(p);
    return neg ? -v : v;
}

static void atomic_write(const char *path, const char *tmp_suffix, const char *body) {
    char tmp[PATH_LEN];
    snprintf(tmp, sizeof(tmp), "%s%s", path, tmp_suffix);
    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return;
    size_t len = strlen(body), off = 0;
    while (off < len) {
        ssize_t n = write(fd, body + off, len - off);
        if (n <= 0) break;
        off += (size_t)n;
    }
    fsync(fd);
    close(fd);
    rename(tmp, path);
}

/* 读取控台补正文件：{"comp":N,"pulses":M} */
static void refresh_comp(struct worker *w) {
    int comp = 0, pulses = 0;
    if (w->comp_path[0]) {
        int fd = open(w->comp_path, O_RDONLY);
        if (fd >= 0) {
            char buf[512];
            ssize_t rn = read(fd, buf, sizeof(buf) - 1);
            close(fd);
            if (rn > 0) {
                buf[rn] = 0;
                comp = file_json_int(buf, "comp", 0);
                pulses = file_json_int(buf, "pulses", 0);
            }
        }
    }
    w->temp_comp = comp;
    w->pulse_count = pulses;
    /* base_final 在启动时由原始段位算定，补正只在它之上叠加，绝不回写基准 */
    w->final_target = w->base_final + w->temp_comp;
}

static void append_targets(char *body, int *np, const struct worker *w) {
    int n = *np;
    for (int i = 0; i < w->nseg && n < STATE_JSON_SZ - 800; i++) {
        int t = (i == w->nseg - 1) ? w->final_target : w->targets[i];
        n += snprintf(body + n, STATE_JSON_SZ - n, "%s%d", i ? "," : "", t);
    }
    *np = n;
}

static void write_state_file(struct worker *w) {
    refresh_comp(w);

    char body[STATE_JSON_SZ];
    int n = snprintf(body, sizeof(body),
        "{\"slot\":%d,\"pid\":%d,\"ppid\":%d,\"comm\":\"slot-worker\","
        "\"phase\":\"%s\",\"temp\":%d,\"init_temp\":%d,\"segments\":[",
        w->slot, (int)getpid(), (int)getppid(), PHASE_NAME[w->phase], w->temp,
        w->init_temp);
    for (int i = 0; i < w->nseg && n < (int)sizeof(body) - 400; i++)
        n += snprintf(body + n, sizeof(body) - n, "%s%d", i ? "," : "", w->segments[i]);
    n += snprintf(body + n, sizeof(body) - n, "],\"targets\":[");
    append_targets(body, &n, w);

    int tid = (int)gettid();
    int tc = self_thread_count();
    int lh = g_lock_holder_tid;
    int same = (lh > 0 && lh == tid && tc == 1);
    char lhbuf[24], selfbuf[24];
    if (lh > 0) snprintf(lhbuf, sizeof(lhbuf), "%d", lh);
    else        snprintf(lhbuf, sizeof(lhbuf), "null");
    snprintf(selfbuf, sizeof(selfbuf), "%d", tid);

    n += snprintf(body + n, sizeof(body) - n,
        "],\"thread_count\":%d,\"self_tid\":%d,"
        "\"lock_holder_tid\":%s,\"lock_holder_is_self\":%s,"
        "\"direct_sample\":{\"mode\":\"as_is\",\"state\":\"%s\",\"requested\":%s,"
        "\"lock_holder_tid\":%s,\"self_tid\":%s,"
        "\"thread_count\":%d,\"same_thread\":%s},"
        "\"ledger\":{\"write_count\":%d,\"locked\":%s},"
        "\"temp_comp\":%d,\"pulse_count\":%d,\"comp_active\":%s,"
        "\"base_final_target\":%d,\"final_target\":%d,\"tripped\":false,",
        tc, tid, lhbuf, same ? "true" : "false",
        SAMPLE_NAME[w->sample_state],
        w->sample_state == SAMPLE_NONE ? "false" : "true",
        lhbuf, selfbuf, tc, same ? "true" : "false",
        g_ledger_writes, lh > 0 ? "true" : "false",
        w->temp_comp, w->pulse_count,
        (w->phase == PHASE_HOLD) ? "true" : "false",
        w->base_final, w->final_target);

    if (w->phase == PHASE_ESTOP)
        n += snprintf(body + n, sizeof(body) - n,
            "\"alive\":false,\"term_sig\":%d,\"term_sig_name\":\"%s\","
            "\"exit_code\":%d,\"report\":null,\"updated_at_ms\":%ld}\n",
            w->term_sig, sig_name(w->term_sig), w->exit_code, now_ms());
    else if (w->phase == PHASE_DONE)
        n += snprintf(body + n, sizeof(body) - n,
            "\"alive\":false,\"term_sig\":null,\"term_sig_name\":null,"
            "\"exit_code\":0,\"report\":\"%s\",\"updated_at_ms\":%ld}\n",
            w->report_path, now_ms());
    else
        n += snprintf(body + n, sizeof(body) - n,
            "\"alive\":true,\"term_sig\":null,\"term_sig_name\":null,"
            "\"exit_code\":null,\"report\":null,\"updated_at_ms\":%ld}\n",
            now_ms());
    atomic_write(w->state_path, ".tmp", body);
}

/*
 * 原样直采：账本锁已被本线程持有，回调仍再次申请同一把锁。
 * 先把诊断落盘（存活线程数、持锁线程号=自身），随后自锁，永不返回。
 */
static void direct_sample_reenter_locked(struct worker *w) {
    w->sample_state = SAMPLE_DEADLOCK;
    g_lock_holder_tid = (int)gettid();
    write_state_file(w);
    pthread_mutex_lock(&g_ledger_lock);   /* 自锁：原样复现 */
    /* 下面代码在自锁下不可达；若将来改为递归锁/无锁直采才会执行 */
    g_ledger_writes++;
    pthread_mutex_unlock(&g_ledger_lock);
}

/* 所有账本写入统一走这里：持锁写状态；停检期间若直采请求已置位则重入自锁 */
static void ledger_write(struct worker *w) {
    pthread_mutex_lock(&g_ledger_lock);
    g_lock_holder_tid = (int)gettid();
    g_ledger_writes++;
    /* 直采只在停检（HOLD）阶段受理；其他阶段出现请求一律丢弃 */
    if (g_sample_req && !g_sample_done && w->phase != PHASE_HOLD)
        g_sample_req = 0;
    if (g_sample_req && !g_sample_done && w->phase == PHASE_HOLD) {
        g_sample_req = 0;
        g_sample_done = 1;
        w->sample_state = SAMPLE_ARMED;
        direct_sample_reenter_locked(w);   /* 不返回 */
    }
    write_state_file(w);
    g_lock_holder_tid = 0;
    pthread_mutex_unlock(&g_ledger_lock);
}

static void write_report(struct worker *w) {
    char name[PATH_LEN];
    snprintf(name, sizeof(name), "%s/slot%d-%ld.json", w->report_dir, w->slot, now_ms());
    refresh_comp(w);
    char body[2048];
    int n = snprintf(body, sizeof(body),
        "{\"report_id\":\"slot%d-%ld\",\"slot\":%d,\"qualified\":true,"
        "\"init_temp\":%d,\"final_temp\":%d,\"worker_pid\":%d,\"console_pid\":%d,"
        "\"segments\":[", w->slot, now_ms(), w->slot, w->init_temp, w->temp,
        (int)getpid(), (int)getppid());
    for (int i = 0; i < w->nseg; i++)
        n += snprintf(body + n, sizeof(body) - n, "%s%d", i ? "," : "", w->segments[i]);
    n += snprintf(body + n, sizeof(body) - n, "],\"targets\":[");
    for (int i = 0; i < w->nseg; i++) {
        int t = (i == w->nseg - 1) ? w->final_target : w->targets[i];
        n += snprintf(body + n, sizeof(body) - n, "%s%d", i ? "," : "", t);
    }
    n += snprintf(body + n, sizeof(body) - n,
        "],\"temp_comp\":%d,\"pulse_count\":%d,"
        "\"compensation\":{\"cumulative\":%d,\"pulse_count\":%d,"
        "\"base_target\":%d,\"adjusted_target\":%d},",
        w->temp_comp, w->pulse_count, w->temp_comp, w->pulse_count,
        w->base_final, w->final_target);
    snprintf(body + n, sizeof(body) - n,
        "\"issued_at_ms\":%ld,\"note\":\"aging-rack qualified report\"}\n",
        now_ms());
    atomic_write(name, ".tmp", body);
    snprintf(w->report_path, sizeof(w->report_path), "%s", name);
}

static void sleep_tick(struct worker *w) {
    struct timespec ts = { TICK_MS / 1000, (TICK_MS % 1000) * 1000000L };
    nanosleep(&ts, NULL);
    ledger_write(w);
}

static void heat_segment(struct worker *w, int seg_idx) {
    int start = w->temp;
    int target = w->targets[seg_idx];
    if (seg_idx == w->nseg - 1) {
        /* 末段目标接受停检温漂补正：base_final + 累计脉冲 */
        refresh_comp(w);
        target = w->final_target;
    }
    int span = target - start;
    for (int tick = 1; tick <= HEAT_TICKS; tick++) {
        if (g_sig) return;
        w->temp = start + span * tick / HEAT_TICKS;
        w->phase = (seg_idx == 0) ? PHASE_HEAT1 : PHASE_HEAT2;
        sleep_tick(w);
    }
    w->temp = target;   /* 段位末温度取整到目标值 */
    ledger_write(w);
}

static void usage(const char *p) {
    fprintf(stderr,
        "usage: %s --slot N --init T --segments a,b[,...] --state F "
        "--gate F --reports DIR --ready-fd N [--comp F] [--hold-first 0|1]\n", p);
    exit(2);
}

int main(int argc, char **argv) {
    struct worker w;
    memset(&w, 0, sizeof(w));
    w.slot = 1; w.init_temp = 25; w.ready_fd = -1;
    const char *seg_arg = NULL;

    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--slot") && i + 1 < argc)       w.slot = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--init") && i + 1 < argc)  w.init_temp = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--segments") && i + 1 < argc) seg_arg = argv[++i];
        else if (!strcmp(argv[i], "--state") && i + 1 < argc)
            snprintf(w.state_path, sizeof(w.state_path), "%s", argv[++i]);
        else if (!strcmp(argv[i], "--gate") && i + 1 < argc)
            snprintf(w.gate_path, sizeof(w.gate_path), "%s", argv[++i]);
        else if (!strcmp(argv[i], "--reports") && i + 1 < argc)
            snprintf(w.report_dir, sizeof(w.report_dir), "%s", argv[++i]);
        else if (!strcmp(argv[i], "--comp") && i + 1 < argc)
            snprintf(w.comp_path, sizeof(w.comp_path), "%s", argv[++i]);
        else if (!strcmp(argv[i], "--ready-fd") && i + 1 < argc)
            w.ready_fd = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--hold-first") && i + 1 < argc)
            w.hold_first = atoi(argv[++i]);
        else usage(argv[0]);
    }
    if (!seg_arg || !w.state_path[0] || !w.gate_path[0] || !w.report_dir[0])
        usage(argv[0]);

    /* ---- 父退急停：父（创建本进程的线程）终止即收 SIGTERM ---- */
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_term;
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);
    prctl(PR_SET_PDEATHSIG, SIGTERM);
    prctl(PR_SET_NAME, "slot-worker");

    /* ---- 异步直采请求：SIGUSR1 仅置位，重入发生在账本临界区 ---- */
    struct sigaction ssa;
    memset(&ssa, 0, sizeof(ssa));
    ssa.sa_handler = on_direct_sample;
    sigaction(SIGUSR1, &ssa, NULL);

    /* 解析温升段并推算各段目标温度（初温 25 起步累计） */
    char *copy = strdup(seg_arg);
    char *save = NULL, *tok;
    w.temp = w.init_temp;
    while ((tok = strtok_r(copy, ",", &save)) && w.nseg < MAX_SEG) {
        w.segments[w.nseg] = atoi(tok);
        w.temp += w.segments[w.nseg];
        w.targets[w.nseg] = w.temp;
        w.nseg++;
        copy = NULL;
    }
    free(copy);
    w.temp = w.init_temp;
    if (w.nseg > 0) {
        w.base_final = w.targets[w.nseg - 1];
        w.final_target = w.base_final;
    }
    unlink(w.gate_path);

    /* 握手：告诉控台 pdeath 已安装完毕，接单线程此刻退出才无竞态 */
    if (w.ready_fd >= 0) { (void)write(w.ready_fd, "R", 1); close(w.ready_fd); }

    ledger_write(&w);

    for (int seg = 0; seg < w.nseg; seg++) {
        heat_segment(&w, seg);
        if (g_sig) break;

        /* 首段到温后停检，等待控台放行（hold_first=0 时两段连跑） */
        if (seg == 0 && w.nseg > 1 && w.hold_first) {
            w.phase = PHASE_HOLD;
            refresh_comp(&w);
            ledger_write(&w);
            while (access(w.gate_path, F_OK) != 0) {
                if (g_sig) break;
                sleep_tick(&w);
            }
            if (g_sig) break;
            refresh_comp(&w);   /* 放行前再取一次补正，末段按补正后目标升温 */
        }
    }

    if (g_sig) {
        w.phase = PHASE_ESTOP;
        w.term_sig = (int)g_sig;
        w.exit_code = 128 + w.term_sig;
        refresh_comp(&w);
        ledger_write(&w);    /* 急停：只留未完检状态，绝不出合格单 */
        _exit(w.exit_code);
    }

    w.phase = PHASE_DONE;
    refresh_comp(&w);
    w.temp = w.final_target;   /* 末段按补正后的目标收温 */
    write_report(&w);        /* 全部段位合格才出单 */
    ledger_write(&w);
    _exit(0);
}
