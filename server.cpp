/*
 * flexql-server — single-file implementation
 *
 * Architecture:
 *   WAL      → append-only logical log, statement flush
 *   BufPool  → shared page cache with LRU-style eviction and page pinning
 *   BPlusTree→ on-disk B+ tree index per primary-key column;
 *              leaf chain enables O(n) range scans
 *   Table    → page-file (4 KB pages); page 0 = schema, pages 1+ = row data
 *   Parser   → hand-written recursive-descent parser for the supported SQL subset
 *   Executor → CREATE / INSERT (batch) / SELECT (index or scan) / INNER JOIN
 *   Network  → TCP :9000, thread-pool (16 workers), length-prefixed protocol
 */

#include <algorithm>
#include <atomic>
#include <cassert>
#include <climits>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <functional>
#include <iostream>
#include <memory>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <signal.h>
#include <sstream>
#include <stdexcept>
#include <string>
#include <fstream>
#include <chrono>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <unistd.h>
#include <unordered_map>
#include <vector>

/* ────────────────────────────────────────────────────────────────────────── */
/*  Constants                                                                  */
/* ────────────────────────────────────────────────────────────────────────── */

static constexpr int      PORT             = 9000;
static constexpr int      THREAD_POOL_SZ   = 16;
static constexpr int      ACCEPT_BACKLOG   = 256;
static constexpr size_t   PAGE_SZ          = 4096;
static constexpr size_t   POOL_PAGES       = 32768;   /* 128 MB              */
static constexpr size_t   WAL_BATCH        = 512;     /* records per fsync   */
static constexpr size_t   PREFETCH_AHEAD   = 8;       /* pages               */
static constexpr uint32_t HOT_THRESH       = 5;       /* accesses → pin      */
static constexpr int      BTREE_ORDER      = 100;     /* max keys per node   */
static constexpr uint32_t PAGE_MAGIC       = 0xFDB1'0101u;

static const char *DATA_DIR = "data/tables";
static const char *IDX_DIR  = "data/indexes";
static const char *WAL_DIR  = "data/wal";
static const char *WAL_FILE = "data/wal/wal.log";

static volatile sig_atomic_t g_terminate = 0;
static int g_listen_fd = -1;

struct PerfCounters {
    std::atomic<uint64_t> insert_statements{0};
    std::atomic<uint64_t> insert_rows{0};
    std::atomic<uint64_t> insert_total_us{0};
    std::atomic<uint64_t> row_serialize_us{0};
    std::atomic<uint64_t> page_mutation_us{0};
    std::atomic<uint64_t> page_select_us{0};
    std::atomic<uint64_t> page_copy_us{0};
    std::atomic<uint64_t> page_publish_us{0};
    std::atomic<uint64_t> insert_new_pages{0};
    std::atomic<uint64_t> insert_page_publishes{0};
    std::atomic<uint64_t> index_insert_us{0};
    std::atomic<uint64_t> wal_append_us{0};
    std::atomic<uint64_t> wal_flush_us{0};
    std::atomic<uint64_t> btree_read_ns{0};
    std::atomic<uint64_t> data_pin_ns{0};
    std::atomic<uint64_t> btree_read_calls{0};
    std::atomic<uint64_t> data_pin_calls{0};
    std::atomic<uint64_t> pk_eq_selects{0};
    std::atomic<uint64_t> pk_eq_lookup_us{0};
    std::atomic<uint64_t> pk_eq_read_row_us{0};
    std::atomic<uint64_t> pk_eq_send_row_us{0};
    std::atomic<uint64_t> table_wr_wait_us{0};
    std::atomic<uint64_t> table_wr_hold_us{0};
    std::atomic<uint64_t> table_wr_locks{0};
};

static PerfCounters g_perf;

static inline uint64_t now_us() {
    using namespace std::chrono;
    return (uint64_t)duration_cast<microseconds>(
        steady_clock::now().time_since_epoch()).count();
}

static inline uint64_t now_ns() {
    using namespace std::chrono;
    return (uint64_t)duration_cast<nanoseconds>(
        steady_clock::now().time_since_epoch()).count();
}

/* ────────────────────────────────────────────────────────────────────────── */
/*  Utilities                                                                  */
/* ────────────────────────────────────────────────────────────────────────── */

static void mkdirp(const char *path) {
    char tmp[512];
    snprintf(tmp, sizeof tmp, "%s", path);
    for (char *p = tmp + 1; *p; ++p)
        if (*p == '/') { *p = '\0'; mkdir(tmp, 0755); *p = '/'; }
    mkdir(tmp, 0755);
}

static std::string trim(const std::string &s) {
    auto a = s.find_first_not_of(" \t\r\n");
    auto b = s.find_last_not_of(" \t\r\n");
    return a == std::string::npos ? "" : s.substr(a, b - a + 1);
}

static std::string upper(std::string s) {
    for (auto &c : s) c = (char)toupper((unsigned char)c);
    return s;
}

static bool wra(int fd, const void *buf, size_t n) {
    const char *p = (const char *)buf;
    while (n) { ssize_t w = write(fd, p, n); if (w <= 0) return false; p += w; n -= (size_t)w; }
    return true;
}
static bool rda(int fd, void *buf, size_t n) {
    char *p = (char *)buf;
    while (n) { ssize_t r = read(fd, p, n); if (r <= 0) return false; p += r; n -= (size_t)r; }
    return true;
}

/* ────────────────────────────────────────────────────────────────────────── */
/*  Schema / Row                                                               */
/* ────────────────────────────────────────────────────────────────────────── */

enum class ColType : uint32_t { INT = 0, DECIMAL = 1, VARCHAR = 2, DATETIME = 3 };

struct Column {
    std::string name;
    ColType     type        = ColType::VARCHAR;
    int32_t     varchar_len = 255;
    bool        primary_key = false;
    bool        not_null    = false;
};

struct Schema {
    std::string         table_name;
    std::vector<Column> cols;
    int                 pk_col = -1;

    int col_idx(const std::string &n) const {
        auto u = upper(n);
        for (int i = 0; i < (int)cols.size(); ++i)
            if (upper(cols[i].name) == u) return i;
        return -1;
    }
};

struct Row { std::vector<std::string> vals; };

/* ────────────────────────────────────────────────────────────────────────── */
/*  WAL — write-ahead log                                                      */
/* ────────────────────────────────────────────────────────────────────────── */

struct WALRec {
    uint64_t lsn;
    uint32_t tid;
    uint64_t pgid;
    uint32_t slot;
    uint32_t plen;
};

class WAL {
    int             fd_  = -1;
    uint64_t        lsn_ = 0;
    pthread_mutex_t mu_;
    size_t          bn_ = 0;
    std::vector<uint8_t> buf_;
public:
    WAL()  { pthread_mutex_init(&mu_, nullptr); }
    ~WAL() { flush(); if (fd_ >= 0) close(fd_); pthread_mutex_destroy(&mu_); }

    void open(const char *p) {
        mkdirp(WAL_DIR);
        fd_ = ::open(p, O_WRONLY | O_CREAT | O_APPEND, 0644);
        if (fd_ < 0) throw std::runtime_error(std::string("WAL open: ") + p);
    }

    uint64_t append(uint32_t tid, uint64_t pgid, uint32_t slot, const uint8_t *data, uint32_t len) {
        pthread_mutex_lock(&mu_);
        uint64_t lsn = ++lsn_;
        WALRec r{lsn, tid, pgid, slot, len};
        size_t off = buf_.size();
        buf_.resize(off + sizeof(WALRec) + len);
        memcpy(buf_.data() + off, &r, sizeof(WALRec));
        if (len) memcpy(buf_.data() + off + sizeof(WALRec), data, len);
        ++bn_;
        pthread_mutex_unlock(&mu_);
        return lsn;
    }

    void flush() { pthread_mutex_lock(&mu_); flush_locked(); pthread_mutex_unlock(&mu_); }

    void replay(const std::function<void(uint32_t, uint64_t, uint32_t, const uint8_t *, uint32_t)> &apply) {
        flush();
        int rfd = ::open(WAL_FILE, O_RDONLY);
        if (rfd < 0) return;
        while (true) {
            WALRec rec{};
            ssize_t hr = read(rfd, &rec, sizeof rec);
            if (hr == 0) break;
            if (hr != (ssize_t)sizeof rec || rec.plen > PAGE_SZ) break;
            std::vector<uint8_t> row(rec.plen);
            if (rec.plen && read(rfd, row.data(), rec.plen) != (ssize_t)rec.plen) break;
            apply(rec.tid, rec.pgid, rec.slot, row.data(), rec.plen);
        }
        close(rfd);
    }

    void reset() {
        pthread_mutex_lock(&mu_);
        bn_ = 0;
        buf_.clear();
        if (fd_ >= 0) {
            if (ftruncate(fd_, 0) == 0) lseek(fd_, 0, SEEK_SET);
        }
        pthread_mutex_unlock(&mu_);
    }

private:
    void flush_locked() {
        if (!buf_.empty()) {
            ssize_t w = write(fd_, buf_.data(), buf_.size());
            (void)w;
            if (fdatasync(fd_) != 0) fsync(fd_);
            buf_.clear();
        }
        bn_ = 0;
    }
};
static WAL g_wal;

/* ────────────────────────────────────────────────────────────────────────── */
/*  Buffer Pool — LRU + hot-tier + async prefetch + predictive promotion      */
/* ────────────────────────────────────────────────────────────────────────── */

struct Frame {
    uint64_t key  = UINT64_MAX;  /* (tid << 32) | pgid */
    uint8_t  data[PAGE_SZ];
    bool     dirty  = false;
    bool     pinned = false;     /* pinned pages are skipped by eviction */
    uint64_t lu     = 0;         /* last-use clock          */
    int      fd     = -1;
    uint64_t pgid   = 0;
};

class BufferPool {
    std::vector<Frame>                    frames_;
    std::unordered_map<uint64_t, size_t>  idx_;    /* key → frame index */
    std::unordered_map<uint64_t, uint32_t> freq_;  /* key → access count */
    uint64_t         clk_ = 0;
    pthread_rwlock_t lk_;
public:
    BufferPool() { frames_.resize(POOL_PAGES); pthread_rwlock_init(&lk_, nullptr); }
    ~BufferPool() { flush_all(); pthread_rwlock_destroy(&lk_); }

    static uint64_t mk_key(uint32_t tid, uint64_t pgid) {
        return ((uint64_t)tid << 32) | (pgid & 0xFFFF'FFFFull);
    }

    /* Return pointer to page data; page loaded from disk on miss. */
    uint8_t *pin(uint32_t tid, uint64_t pgid, int fd) {
        return pin_impl(tid, pgid, fd, true);
    }

    /* Insert-path page touches do not need cache-hotness promotion. */
    uint8_t *pin_transient(uint32_t tid, uint64_t pgid, int fd) {
        return pin_impl(tid, pgid, fd, false);
    }

private:
    uint8_t *pin_impl(uint32_t tid, uint64_t pgid, int fd, bool promote_hotness) {
        uint64_t k = mk_key(tid, pgid);
        pthread_rwlock_wrlock(&lk_);
        auto it = idx_.find(k);
        if (it != idx_.end()) {
            Frame &f = frames_[it->second];
            f.lu = ++clk_;
            if (promote_hotness && ++freq_[k] >= HOT_THRESH) f.pinned = true;
            pthread_rwlock_unlock(&lk_);
            return f.data;
        }
        /* cache miss */
        size_t i = evict_one();
        Frame &f = frames_[i];
        f.key   = k; f.dirty = false; f.pinned = false;
        f.lu    = ++clk_; f.fd = fd; f.pgid = pgid;
        idx_[k] = i;
        if (promote_hotness) freq_[k] = 1;
        else freq_.erase(k);
        memset(f.data, 0, PAGE_SZ);
        pread(fd, f.data, PAGE_SZ, (off_t)pgid * PAGE_SZ);
        pthread_rwlock_unlock(&lk_);

        return f.data;
    }

public:
    void mark_dirty(uint32_t tid, uint64_t pgid) {
        uint64_t k = mk_key(tid, pgid);
        pthread_rwlock_wrlock(&lk_);
        auto it = idx_.find(k);
        if (it != idx_.end()) frames_[it->second].dirty = true;
        pthread_rwlock_unlock(&lk_);
    }

    /* Insert a page directly (used by prefetch and new-page allocation). */
    void insert(uint32_t tid, uint64_t pgid, const uint8_t *data, int fd, bool dirty = false) {
        uint64_t k = mk_key(tid, pgid);
        pthread_rwlock_wrlock(&lk_);
        size_t i;
        auto it = idx_.find(k);
        if (it != idx_.end()) i = it->second;
        else { i = evict_one(); frames_[i].key = k; idx_[k] = i; }
        Frame &f = frames_[i];
        memcpy(f.data, data, PAGE_SZ);
        f.dirty = dirty; f.lu = ++clk_; f.fd = fd; f.pgid = pgid;
        pthread_rwlock_unlock(&lk_);
    }


    void flush_table(uint32_t tid) {
        pthread_rwlock_wrlock(&lk_);
        for (auto &[k, i] : idx_)
            if ((uint32_t)(k >> 32) == tid) writeback(frames_[i]);
        pthread_rwlock_unlock(&lk_);
    }

    void flush_all() {
        pthread_rwlock_wrlock(&lk_);
        for (auto &f : frames_) writeback(f);
        pthread_rwlock_unlock(&lk_);
    }

    void discard(uint32_t tid, uint64_t pgid) {
        uint64_t k = mk_key(tid, pgid);
        pthread_rwlock_wrlock(&lk_);
        auto it = idx_.find(k);
        if (it != idx_.end()) {
            frames_[it->second].key = UINT64_MAX;
            frames_[it->second].dirty = false;
            idx_.erase(it);
        }
        pthread_rwlock_unlock(&lk_);
    }

    void writeback(Frame &f) {
        if (f.dirty && f.fd >= 0) {
            pwrite(f.fd, f.data, PAGE_SZ, (off_t)f.pgid * PAGE_SZ);
            f.dirty = false;
        }
    }

    /* Must be called with write-lock held. Returns frame index. */
    size_t evict_one() {
        size_t best = 0; uint64_t best_lu = UINT64_MAX;
        for (size_t i = 0; i < frames_.size(); ++i) {
            if (frames_[i].key == UINT64_MAX) return i;      /* empty slot */
            if (!frames_[i].pinned && frames_[i].lu < best_lu)
                { best_lu = frames_[i].lu; best = i; }
        }
        writeback(frames_[best]);
        idx_.erase(frames_[best].key);
        frames_[best].key = UINT64_MAX;
        return best;
    }

    struct PFArg { uint32_t tid; uint64_t start_pg; int fd; BufferPool *bp; };

    static void *pf_thread(void *arg) {
        auto *a = (PFArg *)arg;
        uint8_t buf[PAGE_SZ];
        for (size_t i = 0; i < PREFETCH_AHEAD; ++i) {
            off_t off = (off_t)(a->start_pg + i) * PAGE_SZ;
            if (pread(a->fd, buf, PAGE_SZ, off) > 0)
                a->bp->insert(a->tid, a->start_pg + i, buf, a->fd, false);
        }
        delete a; return nullptr;
    }

    void prefetch_async(uint32_t tid, uint64_t start, int fd) {
        pthread_t t; pthread_attr_t at;
        pthread_attr_init(&at);
        pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
        pthread_create(&t, &at, pf_thread, new PFArg{tid, start, fd, this});
        pthread_attr_destroy(&at);
    }
};
static BufferPool g_buf;

/* ────────────────────────────────────────────────────────────────────────── */
/*  B+ Tree — on-disk, fixed order BTREE_ORDER                                */
/*                                                                             */
/*  File layout:                                                               */
/*    Page 0:  BTreeMeta struct                                                */
/*    Page N:  [is_leaf:1][count:4] + entries                                 */
/*             Leaf entry: [klen:4][key:klen][pgid:8][slot:4]                 */
/*             Internal:   [klen:4][key:klen][child:8]                        */
/*             Leaf page trailer: [next_leaf:8]                               */
/* ────────────────────────────────────────────────────────────────────────── */

struct BTreeMeta { uint64_t root; uint32_t order; uint64_t next_pg; };

struct BNode {
    bool                      leaf = true;
    std::vector<std::string>  keys;
    std::vector<uint64_t>     children;  /* internal: child page ids        */
    std::vector<uint64_t>     lpids;     /* leaf: data page ids (parallel)  */
    std::vector<uint32_t>     lslots;    /* leaf: slot ids (parallel)       */
    uint64_t                  next = 0;  /* leaf linked-list next page      */
};

class BPlusTree {
    int         fd_  = -1;
    BTreeMeta   meta_{};
    pthread_rwlock_t lk_;
public:
    BPlusTree()  { pthread_rwlock_init(&lk_, nullptr); }
    ~BPlusTree() { if (fd_ >= 0) { write_meta(); close(fd_); } pthread_rwlock_destroy(&lk_); }

    void open(const std::string &path, bool create) {
        mkdirp(IDX_DIR);
        int fl = O_RDWR | O_CREAT | (create ? O_TRUNC : 0);
        fd_ = ::open(path.c_str(), fl, 0644);
        if (fd_ < 0) throw std::runtime_error("BTree open: " + path);
        if (create) {
            meta_ = {1u, (uint32_t)BTREE_ORDER, 2u};
            write_meta();
            BNode root; root.leaf = true;
            write_node(1, root);
        } else {
            read_meta();
        }
    }

    void insert(const std::string &key, uint64_t pgid, uint32_t slot) {
        pthread_rwlock_wrlock(&lk_);
        std::string prom; uint64_t nc = 0;
        ins(meta_.root, key, pgid, slot, prom, nc);
        if (nc) {
            BNode nr; nr.leaf = false;
            nr.keys = {prom}; nr.children = {meta_.root, nc};
            uint64_t np = meta_.next_pg++;
            write_node(np, nr); meta_.root = np; write_meta();
        }
        pthread_rwlock_unlock(&lk_);
    }

    bool lookup(const std::string &key, uint64_t &pgid, uint32_t &slot) {
        pthread_rwlock_rdlock(&lk_);
        bool f = look(meta_.root, key, pgid, slot);
        pthread_rwlock_unlock(&lk_);
        return f;
    }

    /* op: 0=eq 1=gt 2=lt 3=gte 4=lte */
    std::vector<std::pair<uint64_t, uint32_t>> range_scan(const std::string &val, int op) {
        pthread_rwlock_rdlock(&lk_);
        std::vector<std::pair<uint64_t, uint32_t>> res;
        uint64_t lf = leftmost(meta_.root);
        while (lf) {
            BNode n = read_node(lf);
            for (size_t i = 0; i < n.keys.size(); ++i)
                if (cmp_key(n.keys[i], val, op))
                    res.push_back({n.lpids[i], n.lslots[i]});
            lf = n.next;
        }
        pthread_rwlock_unlock(&lk_);
        return res;
    }

private:
    static bool cmp_key(const std::string &a, const std::string &b, int op) {
        char *ea, *eb;
        double da = strtod(a.c_str(), &ea), db = strtod(b.c_str(), &eb);
        bool num = (*ea == '\0' && *eb == '\0');
        int c = num ? (da < db ? -1 : da > db ? 1 : 0) : a.compare(b);
        switch (op) {
            case 0: return c == 0; case 1: return c >  0;
            case 2: return c <  0; case 3: return c >= 0; case 4: return c <= 0;
        }
        return false;
    }

    uint64_t leftmost(uint64_t pg) {
        BNode n = read_node(pg);
        return n.leaf ? pg : leftmost(n.children[0]);
    }

    bool look(uint64_t pg, const std::string &k, uint64_t &pgid, uint32_t &slot) {
        BNode n = read_node(pg);
        if (n.leaf) {
            for (size_t i = 0; i < n.keys.size(); ++i)
                if (n.keys[i] == k) { pgid = n.lpids[i]; slot = n.lslots[i]; return true; }
            return false;
        }
        size_t i = 0;
        while (i < n.keys.size() && k >= n.keys[i]) ++i;
        return look(n.children[i], k, pgid, slot);
    }

    void ins(uint64_t pg, const std::string &k, uint64_t pgid, uint32_t slot,
             std::string &prom, uint64_t &nc) {
        BNode n = read_node(pg); prom.clear(); nc = 0;
        if (n.leaf) {
            auto it = std::lower_bound(n.keys.begin(), n.keys.end(), k);
            size_t pos = (size_t)(it - n.keys.begin());
            n.keys.insert(it, k);
            n.lpids.insert(n.lpids.begin() + (ptrdiff_t)pos, pgid);
            n.lslots.insert(n.lslots.begin() + (ptrdiff_t)pos, slot);
            if ((int)n.keys.size() > BTREE_ORDER) {
                size_t mid = n.keys.size() / 2;
                BNode r; r.leaf = true;
                r.keys  = {n.keys.begin()  + (ptrdiff_t)mid, n.keys.end()};
                r.lpids = {n.lpids.begin() + (ptrdiff_t)mid, n.lpids.end()};
                r.lslots= {n.lslots.begin()+ (ptrdiff_t)mid, n.lslots.end()};
                r.next  = n.next;
                n.keys.resize(mid); n.lpids.resize(mid); n.lslots.resize(mid);
                uint64_t rp = meta_.next_pg++; n.next = rp;
                write_node(rp, r); write_node(pg, n);
                prom = r.keys[0]; nc = rp; write_meta();
            } else write_node(pg, n);
        } else {
            size_t i = 0;
            while (i < n.keys.size() && k >= n.keys[i]) ++i;
            std::string cp; uint64_t cnc;
            ins(n.children[i], k, pgid, slot, cp, cnc);
            if (cnc) {
                n.keys.insert(n.keys.begin() + (ptrdiff_t)i, cp);
                n.children.insert(n.children.begin() + (ptrdiff_t)i + 1, cnc);
                if ((int)n.keys.size() > BTREE_ORDER) {
                    size_t mid = n.keys.size() / 2;
                    BNode r; r.leaf = false;
                    prom = n.keys[mid];
                    r.keys     = {n.keys.begin()    + (ptrdiff_t)mid + 1, n.keys.end()};
                    r.children = {n.children.begin()+ (ptrdiff_t)mid + 1, n.children.end()};
                    n.keys.resize(mid); n.children.resize(mid + 1);
                    uint64_t rp = meta_.next_pg++;
                    write_node(rp, r); write_node(pg, n);
                    nc = rp; write_meta();
                } else write_node(pg, n);
            } else write_node(pg, n);
        }
    }

    /* ── Serialisation ───────────────────────────────────────────────────── */
    void write_meta() {
        uint8_t buf[PAGE_SZ] = {};
        memcpy(buf, &meta_, sizeof meta_);
        pwrite(fd_, buf, PAGE_SZ, 0);
    }
    void read_meta() {
        uint8_t buf[PAGE_SZ] = {};
        pread(fd_, buf, PAGE_SZ, 0);
        memcpy(&meta_, buf, sizeof meta_);
    }

    BNode read_node(uint64_t pg) {
        uint64_t t0 = now_ns();
        uint8_t buf[PAGE_SZ] = {};
        pread(fd_, buf, PAGE_SZ, (off_t)pg * PAGE_SZ);
        g_perf.btree_read_ns.fetch_add(now_ns() - t0, std::memory_order_relaxed);
        g_perf.btree_read_calls.fetch_add(1, std::memory_order_relaxed);
        BNode n; size_t off = 0;
        n.leaf = buf[off++];
        uint32_t cnt; memcpy(&cnt, buf + off, 4); off += 4;
        for (uint32_t i = 0; i < cnt; ++i) {
            uint32_t kl; memcpy(&kl, buf + off, 4); off += 4;
            n.keys.push_back(std::string((char *)(buf + off), kl)); off += kl;
            if (n.leaf) {
                uint64_t p; uint32_t s;
                memcpy(&p, buf + off, 8); off += 8;
                memcpy(&s, buf + off, 4); off += 4;
                n.lpids.push_back(p); n.lslots.push_back(s);
            } else {
                uint64_t c; memcpy(&c, buf + off, 8); off += 8;
                n.children.push_back(c);
            }
        }
        if (!n.leaf) {
            uint64_t lc; memcpy(&lc, buf + off, 8);
            n.children.push_back(lc);
        } else {
            memcpy(&n.next, buf + off, 8);
        }
        return n;
    }

    void write_node(uint64_t pg, const BNode &n) {
        uint8_t buf[PAGE_SZ] = {}; size_t off = 0;
        buf[off++] = n.leaf ? 1 : 0;
        uint32_t cnt = (uint32_t)n.keys.size();
        memcpy(buf + off, &cnt, 4); off += 4;
        for (uint32_t i = 0; i < cnt; ++i) {
            uint32_t kl = (uint32_t)n.keys[i].size();
            memcpy(buf + off, &kl, 4); off += 4;
            memcpy(buf + off, n.keys[i].data(), kl); off += kl;
            if (n.leaf) {
                memcpy(buf + off, &n.lpids[i],  8); off += 8;
                memcpy(buf + off, &n.lslots[i], 4); off += 4;
            } else {
                memcpy(buf + off, &n.children[i], 8); off += 8;
            }
        }
        if (!n.leaf && !n.children.empty()) {
            memcpy(buf + off, &n.children.back(), 8);
        } else {
            memcpy(buf + off, &n.next, 8);
        }
        pwrite(fd_, buf, PAGE_SZ, (off_t)pg * PAGE_SZ);
    }
};

/* ────────────────────────────────────────────────────────────────────────── */
/*  Table — page-based row store                                               */
/*                                                                             */
/*  Page 0 (schema):                                                           */
/*    [magic:4][col_count:4][pk_col:4][name_len:4][name:N]                    */
/*    per col: [name_len:4][name:N][type:4][varchar_len:4][flags:4]           */
/*                                                                             */
/*  Data page (page >= 1):                                                     */
/*    PageHeader (16 bytes) + row slots                                        */
/*    Slot: [valid:1][row_byte_len:4][col_count:4][per col: len:4, data:N]]   */
/* ────────────────────────────────────────────────────────────────────────── */

struct PgHdr { uint64_t pgid; uint32_t row_cnt; uint32_t free_off; };
static constexpr size_t PGHDR_SZ = sizeof(PgHdr);

class Table {
public:
    Schema    schema;
    uint32_t  tid      = 0;
    int       fd       = -1;
    uint64_t  pg_count = 0;
    uint64_t  append_hint_pg = 0;
    BPlusTree index;
    pthread_rwlock_t lk_;

    Table()  { pthread_rwlock_init(&lk_, nullptr); }
    ~Table() {
        if (fd >= 0) { g_buf.flush_table(tid); close(fd); }
        pthread_rwlock_destroy(&lk_);
    }

    static uint32_t hash_name(const std::string &n) {
        uint32_t h = 5381u;
        for (char c : n) h = ((h << 5) + h) + (unsigned char)toupper(c);
        return h;
    }

    void create(const Schema &s) {
        schema = s; tid = hash_name(s.table_name);
        mkdirp(DATA_DIR);
        mkdirp(IDX_DIR);
        std::string p = std::string(DATA_DIR) + "/" + upper(s.table_name) + ".tbl";
        fd = ::open(p.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) throw std::runtime_error("Cannot create: " + p);
        write_schema_page(); pg_count = 1;
        append_hint_pg = 0;
        index.open(std::string(IDX_DIR) + "/" + upper(s.table_name) + "_pk.idx", true);
    }

    void load(const std::string &name) {
        tid = hash_name(name);
        std::string p = std::string(DATA_DIR) + "/" + upper(name) + ".tbl";
        fd = ::open(p.c_str(), O_RDWR, 0644);
        if (fd < 0) throw std::runtime_error("Cannot open: " + p);
        uint8_t buf[PAGE_SZ] = {}; pread(fd, buf, PAGE_SZ, 0);
        deser_schema(buf);
        off_t sz = lseek(fd, 0, SEEK_END);
        pg_count = (uint64_t)(sz / PAGE_SZ);
        append_hint_pg = pg_count > 1 ? pg_count - 1 : 0;
        index.open(std::string(IDX_DIR) + "/" + upper(name) + "_pk.idx", false);
    }

    void insert_rows_generic(const std::vector<Row> &rows) {
        uint64_t ser_us = 0, wal_us = 0, idx_us = 0;
        uint64_t select_us = 0, copy_us = 0;
        uint64_t new_pages = 0;
        struct EncodedRow {
            std::vector<uint8_t> data;
            const std::string *pk = nullptr;
            uint32_t len = 0;
            uint32_t need = 0;
        };
        struct Placement {
            uint64_t pgid = 0;
            uint32_t slot = 0;
            const EncodedRow *row = nullptr;
        };

        std::vector<EncodedRow> enc;
        enc.reserve(rows.size());
        for (const auto &row : rows) {
            uint64_t t0 = now_us();
            auto rd = ser_row(row);
            uint64_t t1 = now_us();
            EncodedRow er;
            er.len = (uint32_t)rd.size();
            er.need = er.len + 5u;
            er.data = std::move(rd);
            if (schema.pk_col >= 0 && schema.pk_col < (int)row.vals.size())
                er.pk = &row.vals[schema.pk_col];
            enc.push_back(std::move(er));
            ser_us += t1 - t0;
        }
        std::vector<Placement> placements;
        placements.reserve(enc.size());

        uint64_t tw0 = now_us();
        pthread_rwlock_wrlock(&lk_);
        uint64_t tw1 = now_us();

        for (const auto &er : enc) {
            uint64_t ts0 = now_us();
            uint64_t tpg = 0; bool found = false;
            if (append_hint_pg >= 1 && append_hint_pg < pg_count) {
                uint8_t *cand = g_buf.pin_transient(tid, append_hint_pg, fd);
                PgHdr ch; memcpy(&ch, cand, PGHDR_SZ);
                if (PAGE_SZ - ch.free_off >= er.need) {
                    tpg = append_hint_pg;
                    found = true;
                }
            }

            uint64_t start = pg_count > 4 ? pg_count - 4 : 1;
            for (uint64_t pg = start; pg < pg_count && !found; ++pg) {
                if (pg == append_hint_pg) continue;
                uint8_t *cand = g_buf.pin_transient(tid, pg, fd);
                PgHdr ch; memcpy(&ch, cand, PGHDR_SZ);
                if (PAGE_SZ - ch.free_off >= er.need) {
                    tpg = pg;
                    found = true;
                }
            }

            if (!found) {
                tpg = pg_count++;
                uint8_t np[PAGE_SZ] = {};
                PgHdr nh{tpg, 0, (uint32_t)PGHDR_SZ};
                memcpy(np, &nh, PGHDR_SZ);
                g_buf.insert(tid, tpg, np, fd, false);
                ++new_pages;
            }
            uint64_t ts1 = now_us();

            uint64_t tc0 = now_us();
            uint8_t *pd = g_buf.pin_transient(tid, tpg, fd);
            PgHdr h; memcpy(&h, pd, PGHDR_SZ);
            uint32_t slot = h.row_cnt;
            uint32_t off = h.free_off;
            pd[off++] = 1;
            memcpy(pd + off, &er.len, 4); off += 4;
            memcpy(pd + off, er.data.data(), er.len); off += er.len;
            h.row_cnt++;
            h.free_off = off;
            memcpy(pd, &h, PGHDR_SZ);
            append_hint_pg = tpg;
            g_buf.mark_dirty(tid, tpg);
            placements.push_back(Placement{tpg, slot, &er});
            uint64_t tc1 = now_us();
            select_us += ts1 - ts0;
            copy_us += tc1 - tc0;
        }

        uint64_t tw2 = now_us();
        pthread_rwlock_unlock(&lk_);
        for (const auto &pl : placements) {
            uint64_t wa0 = now_us();
            g_wal.append(tid, pl.pgid, pl.slot, pl.row->data.data(), pl.row->len);
            uint64_t wa1 = now_us();
            wal_us += wa1 - wa0;

            uint64_t ti0 = now_us();
            if (pl.row->pk) index.insert(*pl.row->pk, pl.pgid, pl.slot);
            uint64_t ti1 = now_us();
            idx_us += ti1 - ti0;
        }
        g_perf.table_wr_wait_us.fetch_add(tw1 - tw0, std::memory_order_relaxed);
        g_perf.table_wr_hold_us.fetch_add(tw2 - tw1, std::memory_order_relaxed);
        g_perf.table_wr_locks.fetch_add(1, std::memory_order_relaxed);
        g_perf.row_serialize_us.fetch_add(ser_us, std::memory_order_relaxed);
        g_perf.page_mutation_us.fetch_add(tw2 - tw1, std::memory_order_relaxed);
        g_perf.page_select_us.fetch_add(select_us, std::memory_order_relaxed);
        g_perf.page_copy_us.fetch_add(copy_us, std::memory_order_relaxed);
        g_perf.insert_new_pages.fetch_add(new_pages, std::memory_order_relaxed);
        g_perf.wal_append_us.fetch_add(wal_us, std::memory_order_relaxed);
        g_perf.index_insert_us.fetch_add(idx_us, std::memory_order_relaxed);
    }

    void insert_rows_append_fast(const std::vector<Row> &rows) {
        uint64_t ser_us = 0, mut_us = 0, wal_us = 0, idx_us = 0;
        uint64_t select_us = 0, copy_us = 0, publish_us = 0;
        uint64_t new_pages = 0, page_publishes = 0;
        struct EncodedRow {
            std::vector<uint8_t> data;
            const std::string *pk = nullptr;
            uint32_t len = 0;
            uint32_t need = 0;
        };
        struct Placement {
            uint64_t pgid = 0;
            uint32_t slot = 0;
            const EncodedRow *row = nullptr;
        };
        std::vector<EncodedRow> enc;
        enc.reserve(rows.size());

        for (const auto &row : rows) {
            uint64_t t0 = now_us();
            auto rd = ser_row(row);
            uint64_t t1 = now_us();
            uint32_t rlen = (uint32_t)rd.size();
            EncodedRow er;
            er.len = rlen;
            er.need = rlen + 5u;
            er.data = std::move(rd);
            if (schema.pk_col >= 0 && schema.pk_col < (int)row.vals.size())
                er.pk = &row.vals[schema.pk_col];
            enc.push_back(std::move(er));
            ser_us += t1 - t0;
        }

        uint64_t tw0 = now_us();
        pthread_rwlock_wrlock(&lk_);
        uint64_t tw1 = now_us();

        std::vector<uint8_t> pagebuf(PAGE_SZ);
        std::vector<Placement> placements;
        placements.reserve(enc.size());
        PgHdr h{};
        uint64_t tpg = 0;
        bool page_loaded = false;
        bool page_dirty = false;

        auto finish_page = [&]() {
            if (page_loaded && page_dirty) {
                uint64_t tp0 = now_us();
                memcpy(pagebuf.data(), &h, PGHDR_SZ);
                g_buf.insert(tid, tpg, pagebuf.data(), fd, true);
                uint64_t tp1 = now_us();
                publish_us += tp1 - tp0;
                ++page_publishes;
            }
            page_dirty = false;
        };

        auto acquire_page = [&](uint32_t need) {
            uint64_t ts0 = now_us();
            if (page_loaded && PAGE_SZ - h.free_off >= need) return;

            finish_page();
            page_loaded = false;

            bool found = false;
            uint64_t target_pg = 0;

            if (append_hint_pg >= 1 && append_hint_pg < pg_count) {
                uint8_t *cand = g_buf.pin_transient(tid, append_hint_pg, fd);
                PgHdr ch; memcpy(&ch, cand, PGHDR_SZ);
                if (PAGE_SZ - ch.free_off >= need) {
                    target_pg = append_hint_pg;
                    found = true;
                    memcpy(pagebuf.data(), cand, PAGE_SZ);
                    h = ch;
                }
            }

            if (!found) {
                target_pg = pg_count++;
                std::fill(pagebuf.begin(), pagebuf.end(), 0);
                h = PgHdr{target_pg, 0, (uint32_t)PGHDR_SZ};
                ++new_pages;
            }

            tpg = target_pg;
            page_loaded = true;
            uint64_t ts1 = now_us();
            select_us += ts1 - ts0;
        };

        for (const auto &er : enc) {
            uint64_t tm0 = now_us();
            acquire_page(er.need);

            uint32_t slot = h.row_cnt;
            uint32_t off = h.free_off;
            pagebuf[off++] = 1;
            memcpy(pagebuf.data() + off, &er.len, 4); off += 4;
            memcpy(pagebuf.data() + off, er.data.data(), er.len); off += er.len;
            h.row_cnt++;
            h.free_off = off;
            append_hint_pg = tpg;
            page_dirty = true;
            uint64_t tm1 = now_us();
            placements.push_back(Placement{tpg, slot, &er});
            mut_us += tm1 - tm0;
            copy_us += tm1 - tm0;
        }

        finish_page();
        uint64_t tw2 = now_us();
        pthread_rwlock_unlock(&lk_);

        for (const auto &pl : placements) {
            uint64_t wa0 = now_us();
            g_wal.append(tid, pl.pgid, pl.slot, pl.row->data.data(), pl.row->len);
            uint64_t wa1 = now_us();
            wal_us += wa1 - wa0;

            uint64_t ti0 = now_us();
            if (pl.row->pk) index.insert(*pl.row->pk, pl.pgid, pl.slot);
            uint64_t ti1 = now_us();
            idx_us += ti1 - ti0;
        }

        g_perf.table_wr_wait_us.fetch_add(tw1 - tw0, std::memory_order_relaxed);
        g_perf.table_wr_hold_us.fetch_add(tw2 - tw1, std::memory_order_relaxed);
        g_perf.table_wr_locks.fetch_add(1, std::memory_order_relaxed);
        g_perf.row_serialize_us.fetch_add(ser_us, std::memory_order_relaxed);
        g_perf.page_mutation_us.fetch_add(mut_us, std::memory_order_relaxed);
        g_perf.page_select_us.fetch_add(select_us, std::memory_order_relaxed);
        g_perf.page_copy_us.fetch_add(copy_us, std::memory_order_relaxed);
        g_perf.page_publish_us.fetch_add(publish_us, std::memory_order_relaxed);
        g_perf.insert_new_pages.fetch_add(new_pages, std::memory_order_relaxed);
        g_perf.insert_page_publishes.fetch_add(page_publishes, std::memory_order_relaxed);
        g_perf.wal_append_us.fetch_add(wal_us, std::memory_order_relaxed);
        g_perf.index_insert_us.fetch_add(idx_us, std::memory_order_relaxed);
    }

    void insert_rows(const std::vector<Row> &rows) {
        static constexpr size_t FAST_INSERT_ROWS = 128;
        if (rows.size() >= FAST_INSERT_ROWS) insert_rows_append_fast(rows);
        else insert_rows_generic(rows);
    }

    /* Full scan. Callback returns false to abort. */
    void scan(const std::function<bool(const Row &, uint64_t, uint32_t)> &cb) {
        pthread_rwlock_rdlock(&lk_);
        for (uint64_t pg = 1; pg < pg_count; ++pg) {
            uint8_t *pd = g_buf.pin(tid, pg, fd);
            PgHdr h; memcpy(&h, pd, PGHDR_SZ);
            uint32_t off = PGHDR_SZ;
            for (uint32_t s = 0; s < h.row_cnt; ++s) {
                if (off + 5 > PAGE_SZ) break;
                uint8_t valid = pd[off++];
                uint32_t rlen; memcpy(&rlen, pd + off, 4); off += 4;
                if (off + rlen > PAGE_SZ) break;
                if (valid) {
                    Row row = deser_row(pd + off, rlen);
                    if (!cb(row, pg, s)) { pthread_rwlock_unlock(&lk_); return; }
                }
                off += rlen;
            }
        }
        pthread_rwlock_unlock(&lk_);
    }

    void scan_serialized(const std::function<bool(const uint8_t *, uint32_t, uint64_t, uint32_t)> &cb) {
        pthread_rwlock_rdlock(&lk_);
        for (uint64_t pg = 1; pg < pg_count; ++pg) {
            uint8_t *pd = g_buf.pin(tid, pg, fd);
            PgHdr h; memcpy(&h, pd, PGHDR_SZ);
            uint32_t off = PGHDR_SZ;
            for (uint32_t s = 0; s < h.row_cnt; ++s) {
                if (off + 5 > PAGE_SZ) break;
                uint8_t valid = pd[off++];
                uint32_t rlen; memcpy(&rlen, pd + off, 4); off += 4;
                if (off + rlen > PAGE_SZ) break;
                if (valid) {
                    if (!cb(pd + off, rlen, pg, s)) { pthread_rwlock_unlock(&lk_); return; }
                }
                off += rlen;
            }
        }
        pthread_rwlock_unlock(&lk_);
    }

    bool read_row(uint64_t pg, uint32_t slot, Row &out) {
        if (pg >= pg_count) return false;
        uint64_t t0 = now_ns();
        uint8_t *pd = g_buf.pin(tid, pg, fd);
        g_perf.data_pin_ns.fetch_add(now_ns() - t0, std::memory_order_relaxed);
        g_perf.data_pin_calls.fetch_add(1, std::memory_order_relaxed);
        uint32_t off = PGHDR_SZ; uint32_t s = 0;
        PgHdr h; memcpy(&h, pd, PGHDR_SZ);
        while (s <= slot && off + 5 <= PAGE_SZ) {
            uint8_t valid = pd[off++];
            uint32_t rlen; memcpy(&rlen, pd + off, 4); off += 4;
            if (off + rlen > PAGE_SZ) return false;
            if (s == slot) {
                if (!valid) return false;
                out = deser_row(pd + off, rlen); return true;
            }
            off += rlen; ++s;
        }
        return false;
    }

    void replay_insert_row(uint64_t pgid, uint32_t slot, const uint8_t *data, uint32_t len) {
        if (fd < 0) return;

        if (pgid >= pg_count) {
            for (uint64_t pg = pg_count; pg <= pgid; ++pg) {
                uint8_t np[PAGE_SZ] = {};
                PgHdr h{pg, 0, (uint32_t)PGHDR_SZ};
                memcpy(np, &h, PGHDR_SZ);
                pwrite(fd, np, PAGE_SZ, (off_t)pg * PAGE_SZ);
            }
            pg_count = pgid + 1;
        }

        uint8_t page[PAGE_SZ] = {};
        pread(fd, page, PAGE_SZ, (off_t)pgid * PAGE_SZ);
        PgHdr h; memcpy(&h, page, PGHDR_SZ);
        if (h.row_cnt > slot) {
            append_hint_pg = pgid;
            return;
        }
        if (h.row_cnt != slot || PAGE_SZ - h.free_off < len + 5u) return;

        uint32_t off = h.free_off;
        page[off++] = 1;
        memcpy(page + off, &len, 4); off += 4;
        memcpy(page + off, data, len); off += len;
        h.row_cnt++;
        h.free_off = off;
        memcpy(page, &h, PGHDR_SZ);
        pwrite(fd, page, PAGE_SZ, (off_t)pgid * PAGE_SZ);
        append_hint_pg = pgid;
    }

public:
    /* Row wire format: [col_count:4] + per-col [val_len:4][val_bytes:N] */
    static std::vector<uint8_t> ser_row(const Row &row) {
        size_t total = 4;
        for (auto &v : row.vals) total += 4 + v.size();
        std::vector<uint8_t> b;
        b.reserve(total);
        uint32_t nc = (uint32_t)row.vals.size();
        b.resize(4); memcpy(b.data(), &nc, 4);
        for (auto &v : row.vals) {
            uint32_t l = (uint32_t)v.size();
            size_t o = b.size(); b.resize(o + 4 + l);
            memcpy(b.data() + o, &l, 4);
            memcpy(b.data() + o + 4, v.data(), l);
        }
        return b;
    }

    static Row deser_row(const uint8_t *d, uint32_t len) {
        Row row; if (len < 4) return row;
        uint32_t nc; memcpy(&nc, d, 4); size_t off = 4;
        for (uint32_t i = 0; i < nc && off + 4 <= len; ++i) {
            uint32_t vl; memcpy(&vl, d + off, 4); off += 4;
            if (off + vl > len) break;
            row.vals.push_back(std::string((char *)(d + off), vl)); off += vl;
        }
        return row;
    }

    static bool project_row_fields(const uint8_t *d, uint32_t len, int pred_idx,
                                   const std::vector<int> &proj, std::string *pred_val, Row &out) {
        out.vals.assign(proj.size(), "");
        if (pred_val) pred_val->clear();
        if (len < 4) return false;

        uint32_t nc; memcpy(&nc, d, 4);
        size_t off = 4;
        for (uint32_t i = 0; i < nc && off + 4 <= len; ++i) {
            uint32_t vl; memcpy(&vl, d + off, 4); off += 4;
            if (off + vl > len) return false;
            const char *vp = (const char *)(d + off);

            if ((int)i == pred_idx && pred_val)
                pred_val->assign(vp, vl);

            for (size_t p = 0; p < proj.size(); ++p)
                if (proj[p] == (int)i)
                    out.vals[p].assign(vp, vl);

            off += vl;
        }
        return true;
    }

private:
    void write_schema_page() {
        uint8_t buf[PAGE_SZ] = {}; size_t off = 0;
        auto w4 = [&](uint32_t v) { memcpy(buf + off, &v, 4); off += 4; };
        auto ws = [&](const std::string &s) { w4((uint32_t)s.size()); memcpy(buf + off, s.data(), s.size()); off += s.size(); };
        w4(PAGE_MAGIC); w4((uint32_t)schema.cols.size()); w4((uint32_t)(int32_t)schema.pk_col);
        ws(schema.table_name);
        for (auto &c : schema.cols) {
            ws(c.name); w4((uint32_t)c.type); w4((uint32_t)c.varchar_len);
            w4((c.primary_key ? 1u : 0u) | (c.not_null ? 2u : 0u));
        }
        pwrite(fd, buf, PAGE_SZ, 0);
    }

    void deser_schema(const uint8_t *buf) {
        size_t off = 0;
        auto r4 = [&]() -> uint32_t { uint32_t v; memcpy(&v, buf + off, 4); off += 4; return v; };
        auto rs = [&]() -> std::string { uint32_t l = r4(); std::string s((char *)(buf + off), l); off += l; return s; };
        r4(); /* magic */
        uint32_t nc = r4();
        schema.pk_col = (int)(int32_t)r4();
        schema.table_name = rs();
        schema.cols.clear();
        for (uint32_t i = 0; i < nc; ++i) {
            Column c;
            c.name        = rs();
            c.type        = (ColType)r4();
            c.varchar_len = (int32_t)r4();
            uint32_t fl   = r4();
            c.primary_key = (fl & 1); c.not_null = (fl & 2);
            schema.cols.push_back(c);
        }
    }
};

/* ────────────────────────────────────────────────────────────────────────── */
/*  Database — table registry                                                  */
/* ────────────────────────────────────────────────────────────────────────── */

class Database {
    std::unordered_map<std::string, std::shared_ptr<Table>> tables_;
    std::unordered_map<uint32_t, std::shared_ptr<Table>> tables_by_tid_;
    pthread_rwlock_t lk_;
public:
    Database()  { pthread_rwlock_init(&lk_, nullptr); load_all(); }
    ~Database() { pthread_rwlock_destroy(&lk_); }

    std::shared_ptr<Table> get(const std::string &n) {
        auto u = upper(n);
        pthread_rwlock_rdlock(&lk_);
        auto it = tables_.find(u);
        auto t  = (it != tables_.end()) ? it->second : nullptr;
        pthread_rwlock_unlock(&lk_); return t;
    }

    std::shared_ptr<Table> create_table(const Schema &s) {
        auto u = upper(s.table_name);
        pthread_rwlock_wrlock(&lk_);
        if (tables_.count(u)) {
            pthread_rwlock_unlock(&lk_);
            throw std::runtime_error("Table already exists: " + u);
        }
        auto t = std::make_shared<Table>(); t->create(s); tables_[u] = t; tables_by_tid_[t->tid] = t;
        pthread_rwlock_unlock(&lk_); return t;
    }

    std::shared_ptr<Table> get_by_tid(uint32_t tid) {
        pthread_rwlock_rdlock(&lk_);
        auto it = tables_by_tid_.find(tid);
        auto t = (it != tables_by_tid_.end()) ? it->second : nullptr;
        pthread_rwlock_unlock(&lk_);
        return t;
    }

    void checkpoint() {
        pthread_rwlock_rdlock(&lk_);
        g_buf.flush_all();
        for (auto &[_, t] : tables_) {
            if (t && t->fd >= 0) fsync(t->fd);
        }
        pthread_rwlock_unlock(&lk_);
    }

private:
    void load_all() {
        DIR *d = opendir(DATA_DIR); if (!d) return;
        struct dirent *e;
        while ((e = readdir(d))) {
            std::string nm = e->d_name;
            if (nm.size() > 4 && nm.substr(nm.size() - 4) == ".tbl") {
                std::string tn = nm.substr(0, nm.size() - 4);
                try {
                    auto t = std::make_shared<Table>(); t->load(tn);
                    tables_[upper(tn)] = t;
                    tables_by_tid_[t->tid] = t;
                } catch (...) {}
            }
        }
        closedir(d);
    }
};
static Database *g_db = nullptr;

/* ────────────────────────────────────────────────────────────────────────── */
/*  Parser — hand-written recursive descent                                    */
/*                                                                             */
/*  Grammar (simplified):                                                      */
/*    stmt    ::= create | insert | select                                     */
/*    create  ::= CREATE TABLE name '(' col_def (',' col_def)* ')'           */
/*    col_def ::= name type [PRIMARY KEY] [NOT NULL]                          */
/*             |  PRIMARY KEY '(' name ')'                                    */
/*    type    ::= INT | DECIMAL | DATETIME | VARCHAR '(' n ')'                */
/*    insert  ::= INSERT INTO name [col_list] VALUES val_list (',' val_list)* */
/*    select  ::= SELECT cols FROM name [join] [where]                        */
/*    join    ::= INNER JOIN name ON col_ref '=' col_ref                      */
/*    where   ::= WHERE col_ref op literal                                    */
/*    op      ::= '=' | '>' | '<' | '>=' | '<='                              */
/* ────────────────────────────────────────────────────────────────────────── */

enum class StmtKind { CREATE, INSERT, SELECT, UNKNOWN };
struct WhereClause { std::string col; int op = 0; std::string val; bool active = false; };
struct JoinClause  { std::string tbl, ca, cb;                        bool active = false; };

struct ParsedStmt {
    StmtKind type = StmtKind::UNKNOWN;
    Schema   schema;
    std::string                  itbl;          /* INSERT table */
    std::vector<Row>             irows;          /* INSERT batch */
    std::string                  stbl;           /* SELECT table */
    std::vector<std::string>     scols;          /* SELECT cols (empty = *) */
    WhereClause  where;
    JoinClause   join;
    std::string  err;
};

class Parser {
    const char *p_, *end_;

    void skip()  { while (p_ < end_ && isspace((unsigned char)*p_)) ++p_; }
    bool eof()   { skip(); return p_ >= end_; }

    /* Read next token: quoted string, operator, or bare identifier. */
    std::string tok() {
        skip(); if (p_ >= end_) return "";
        if (*p_ == '\'' || *p_ == '"') {
            char q = *p_++; const char *s = p_;
            while (p_ < end_ && *p_ != q) ++p_;
            std::string r(s, p_); if (p_ < end_) ++p_; return r;
        }
        if (*p_ == '>' || *p_ == '<' || *p_ == '=') {
            const char *s = p_; ++p_;
            if (p_ < end_ && *p_ == '=') ++p_;
            return std::string(s, p_);
        }
        const char *s = p_;
        while (p_ < end_ && !isspace((unsigned char)*p_)
               && *p_ != ',' && *p_ != '(' && *p_ != ')'
               && *p_ != ';' && *p_ != '=' && *p_ != '>' && *p_ != '<')
            ++p_;
        return std::string(s, p_);
    }

    /* Match keyword (case-insensitive), advances p_ on match. */
    bool kw(const char *w) {
        skip(); size_t l = strlen(w);
        if ((size_t)(end_ - p_) < l) return false;
        if (strncasecmp(p_, w, l) == 0 &&
            (p_ + l >= end_ || !isalnum((unsigned char)p_[l]))) {
            p_ += l; return true;
        }
        return false;
    }
    /* Peek keyword without consuming. */
    bool pkw(const char *w) { const char *s = p_; bool ok = kw(w); if (!ok) p_ = s; return ok; }

    bool eat(char c) { skip(); if (p_ < end_ && *p_ == c) { ++p_; return true; } return false; }

    /* Read comparison operator, return 0=eq 1=gt 2=lt 3=gte 4=lte or -1. */
    int op() {
        skip(); if (p_ >= end_) return -1;
        if (p_+1 < end_ && *p_ == '>' && *(p_+1) == '=') { p_ += 2; return 3; }
        if (p_+1 < end_ && *p_ == '<' && *(p_+1) == '=') { p_ += 2; return 4; }
        if (*p_ == '=') { ++p_; return 0; }
        if (*p_ == '>') { ++p_; return 1; }
        if (*p_ == '<') { ++p_; return 2; }
        return -1;
    }

    /* Read possibly-qualified column ref "TABLE.COL" or just "COL".
       Returns {table_part (may be ""), col_part}. */
    std::pair<std::string, std::string> col_ref() {
        std::string t = tok(); skip();
        if (p_ < end_ && *p_ == '.') { ++p_; return {upper(t), upper(tok())}; }
        return {"", upper(t)};
    }

    ColType parse_col_type(const std::string &s, int32_t &vlen) {
        auto u = upper(s);
        if (u == "INT")      return ColType::INT;
        if (u == "DECIMAL")  return ColType::DECIMAL;
        if (u == "DATETIME") return ColType::DATETIME;
        /* VARCHAR — length may follow */
        vlen = 255;
        if (p_ < end_ && *p_ == '(') { eat('('); vlen = atoi(tok().c_str()); eat(')'); }
        return ColType::VARCHAR;
    }

    ParsedStmt do_create() {
        ParsedStmt st; st.type = StmtKind::CREATE;
        if (!kw("TABLE")) { st.err = "Expected TABLE"; return st; }
        st.schema.table_name = upper(tok());
        if (!eat('(')) { st.err = "Expected ("; return st; }
        int ci = 0;
        while (!eof() && !pkw(")")) {
            std::string nm = tok();
            if (upper(nm) == "PRIMARY") {         /* standalone PRIMARY KEY (col) */
                kw("KEY"); eat('(');
                std::string pn = upper(tok()); eat(')');
                for (auto &c : st.schema.cols)
                    if (upper(c.name) == pn) c.primary_key = true;
                eat(','); continue;
            }
            Column c; c.name = upper(nm);
            std::string tp = tok(); int32_t vl = 255;
            c.type = parse_col_type(tp, vl); c.varchar_len = vl;
            while (!eof()) {
                if      (pkw("PRIMARY")) { kw("KEY"); c.primary_key = true; }
                else if (pkw("NOT"))     { kw("NULL"); c.not_null  = true; }
                else break;
            }
            if (c.primary_key) st.schema.pk_col = ci;
            st.schema.cols.push_back(c); ++ci; eat(',');
        }
        eat(')'); eat(';'); return st;
    }

    Row val_list() {
        Row r; eat('(');
        while (!eof() && !pkw(")")) { r.vals.push_back(tok()); eat(','); }
        eat(')'); return r;
    }

    ParsedStmt do_insert() {
        ParsedStmt st; st.type = StmtKind::INSERT;
        if (!kw("INTO")) { st.err = "Expected INTO"; return st; }
        st.itbl = upper(tok());
        skip();
        if (p_ < end_ && *p_ == '(') {  /* skip optional column list */
            int depth = 0;
            while (p_ < end_) {
                if (*p_ == '(') ++depth; else if (*p_ == ')') { --depth; if (!depth) { ++p_; break; } }
                ++p_;
            }
        }
        if (!kw("VALUES")) { st.err = "Expected VALUES"; return st; }
        while (!eof() && p_ < end_ && *p_ != ';') {
            skip(); if (*p_ != '(') break;
            st.irows.push_back(val_list()); skip();
            if (p_ < end_ && *p_ == ',') { ++p_; continue; } break;
        }
        eat(';'); return st;
    }

    ParsedStmt do_select() {
        ParsedStmt st; st.type = StmtKind::SELECT;
        skip();
        if (p_ < end_ && *p_ == '*') { ++p_; }  /* SELECT * */
        else {
            while (!eof() && !pkw("FROM")) {
                auto [t, c] = col_ref();
                st.scols.push_back(t.empty() ? c : t + "." + c);
                skip(); if (p_ < end_ && *p_ == ',') { ++p_; continue; } break;
            }
        }
        if (!kw("FROM")) { st.err = "Expected FROM"; return st; }
        st.stbl = upper(tok());

        if (pkw("INNER")) {
            if (!kw("JOIN")) { st.err = "Expected JOIN"; return st; }
            st.join.tbl = upper(tok());
            if (!kw("ON"))   { st.err = "Expected ON";   return st; }
            auto [ta, ca] = col_ref(); eat('=');
            auto [tb, cb] = col_ref();
            st.join.ca = ta.empty() ? ca : ta + "." + ca;
            st.join.cb = tb.empty() ? cb : tb + "." + cb;
            st.join.active = true;
        }

        if (pkw("WHERE")) {
            auto [t, c] = col_ref(); st.where.col = t.empty() ? c : t + "." + c;
            int ov = op(); if (ov < 0) { st.err = "Bad operator"; return st; }
            st.where.op = ov; st.where.val = tok(); st.where.active = true;
        }
        eat(';'); return st;
    }

public:
    ParsedStmt parse(const std::string &sql) {
        auto tr = trim(sql); p_ = tr.c_str(); end_ = p_ + tr.size();
        if (eof()) { ParsedStmt s; s.err = "Empty query"; return s; }
        auto kw_s = upper(tok());
        if (kw_s == "CREATE") return do_create();
        if (kw_s == "INSERT") return do_insert();
        if (kw_s == "SELECT") return do_select();
        ParsedStmt s; s.err = "Unknown statement: " + kw_s; return s;
    }
};

/* ────────────────────────────────────────────────────────────────────────── */
/*  Executor                                                                   */
/* ────────────────────────────────────────────────────────────────────────── */

struct ExecResult {
    bool                     err = false;
    std::string              errmsg;
    std::vector<std::string> cols;
    std::vector<Row>         rows;
};

struct SelectPlan {
    std::shared_ptr<Table> ta;
    std::shared_ptr<Table> tb;
    std::vector<int> cia;
    std::vector<int> cib;
    std::vector<std::string> cols;
    int wca = -1, wcb = -1;
    int jca = -1, jcb = -1;
    bool where_lit_numeric = false;
    double where_lit_dval = 0.0;
};

static bool val_match(const std::string &cell, const std::string &val, int op,
                      bool literal_is_numeric = false, double literal_dval = 0.0) {
    char *ec;
    double dc = strtod(cell.c_str(), &ec);
    bool cell_num = (*ec == '\0');
    bool num = false;
    double dv = 0.0;
    if (literal_is_numeric && cell_num) {
        num = true;
        dv = literal_dval;
    } else {
        char *ev;
        dv = strtod(val.c_str(), &ev);
        num = (cell_num && *ev == '\0');
    }
    int c = num ? (dc < dv ? -1 : dc > dv ? 1 : 0) : cell.compare(val);
    switch (op) {
        case 0: return c == 0; case 1: return c >  0;
        case 2: return c <  0; case 3: return c >= 0; case 4: return c <= 0;
    }
    return false;
}

/* Resolve "TABLE.COL" or "COL" against schema. Returns col index or -1. */
static int resolve_col(const Schema &s, const std::string &ref, const std::string &tname) {
    std::string col = ref;
    auto dot = ref.find('.');
    if (dot != std::string::npos) {
        if (upper(ref.substr(0, dot)) != upper(tname)) return -1;
        col = ref.substr(dot + 1);
    }
    return s.col_idx(col);
}

/* Try both qualified and bare column name against schema. */
static int try_resolve(const Schema &s, const std::string &ref, const std::string &tname) {
    int i = resolve_col(s, ref, tname);
    if (i >= 0) return i;
    /* try bare */
    auto dot = ref.find('.');
    std::string bare = dot != std::string::npos ? ref.substr(dot + 1) : ref;
    return s.col_idx(bare);
}

static bool build_select_plan(const ParsedStmt &st, SelectPlan &plan, std::string &errmsg) {
    plan = SelectPlan{};
    plan.ta = g_db->get(st.stbl);
    if (!plan.ta) { errmsg = "No table: " + st.stbl; return false; }

    if (st.join.active) {
        plan.tb = g_db->get(st.join.tbl);
        if (!plan.tb) { errmsg = "No table: " + st.join.tbl; return false; }
    }

    if (st.scols.empty()) {
        for (int i = 0; i < (int)plan.ta->schema.cols.size(); ++i) {
            plan.cia.push_back(i); plan.cib.push_back(-1);
            plan.cols.push_back(upper(plan.ta->schema.table_name) + "." + upper(plan.ta->schema.cols[i].name));
        }
        if (plan.tb) for (int i = 0; i < (int)plan.tb->schema.cols.size(); ++i) {
            plan.cia.push_back(-1); plan.cib.push_back(i);
            plan.cols.push_back(upper(plan.tb->schema.table_name) + "." + upper(plan.tb->schema.cols[i].name));
        }
    } else {
        for (auto &ref : st.scols) {
            int ia = try_resolve(plan.ta->schema, ref, plan.ta->schema.table_name);
            int ib = -1;
            if (ia < 0 && plan.tb) ib = try_resolve(plan.tb->schema, ref, plan.tb->schema.table_name);
            if (ia < 0 && ib < 0) { errmsg = "Unknown column: " + ref; return false; }
            plan.cia.push_back(ia); plan.cib.push_back(ib); plan.cols.push_back(upper(ref));
        }
    }

    if (st.where.active) {
        plan.wca = try_resolve(plan.ta->schema, st.where.col, plan.ta->schema.table_name);
        if (plan.wca < 0 && plan.tb) plan.wcb = try_resolve(plan.tb->schema, st.where.col, plan.tb->schema.table_name);
        char *end = nullptr;
        plan.where_lit_dval = strtod(st.where.val.c_str(), &end);
        plan.where_lit_numeric = (end && *end == '\0');
    }

    if (st.join.active && plan.tb) {
        auto strip = [](const std::string &s) {
            auto d = s.find('.'); return d != std::string::npos ? s.substr(d + 1) : s;
        };
        plan.jca = plan.ta->schema.col_idx(strip(st.join.ca));
        plan.jcb = plan.tb->schema.col_idx(strip(st.join.cb));
        if (plan.jca < 0 || plan.jcb < 0) {
            plan.jca = plan.ta->schema.col_idx(strip(st.join.cb));
            plan.jcb = plan.tb->schema.col_idx(strip(st.join.ca));
        }
        if (plan.jca < 0 || plan.jcb < 0) { errmsg = "Invalid JOIN columns"; return false; }
    }
    return true;
}

static ExecResult execute(const ParsedStmt &st) {
    ExecResult r;
    if (!st.err.empty()) { r.err = true; r.errmsg = st.err; return r; }

    /* ── CREATE TABLE ─────────────────────────────────────────────────── */
    if (st.type == StmtKind::CREATE) {
        try { g_db->create_table(st.schema); }
        catch (std::exception &e) { r.err = true; r.errmsg = e.what(); }
        return r;
    }

    /* ── INSERT ───────────────────────────────────────────────────────── */
    if (st.type == StmtKind::INSERT) {
        auto tbl = g_db->get(st.itbl);
        if (!tbl) { r.err = true; r.errmsg = "No table: " + st.itbl; return r; }
        uint64_t ts0 = now_us();
        for (auto &row : st.irows) {
            if ((int)row.vals.size() != (int)tbl->schema.cols.size()) {
                r.err = true; r.errmsg = "Column count mismatch"; return r;
            }
        }
        tbl->insert_rows(st.irows);
        uint64_t tf0 = now_us();
        g_wal.flush();
        uint64_t tf1 = now_us();
        g_perf.insert_statements.fetch_add(1, std::memory_order_relaxed);
        g_perf.insert_rows.fetch_add(st.irows.size(), std::memory_order_relaxed);
        g_perf.insert_total_us.fetch_add(tf1 - ts0, std::memory_order_relaxed);
        g_perf.wal_flush_us.fetch_add(tf1 - tf0, std::memory_order_relaxed);
        return r;
    }

    /* ── SELECT ───────────────────────────────────────────────────────── */
    if (st.type != StmtKind::SELECT) {
        r.err = true; r.errmsg = "Unknown statement"; return r;
    }

    SelectPlan plan;
    if (!build_select_plan(st, plan, r.errmsg)) { r.err = true; return r; }
    r.cols = plan.cols;

    /* Row builder. */
    auto build = [&](const Row &ra, const Row *rb) -> Row {
        Row out;
        for (size_t i = 0; i < plan.cia.size(); ++i) {
            int ia = plan.cia[i], ib = i < plan.cib.size() ? plan.cib[i] : -1;
            if (ia >= 0 && ia < (int)ra.vals.size())
                out.vals.push_back(ra.vals[ia]);
            else if (ib >= 0 && rb && ib < (int)rb->vals.size())
                out.vals.push_back(rb->vals[ib]);
            else
                out.vals.push_back("");
        }
        return out;
    };

    if (!st.join.active) {
        /* Use B+ tree index iff WHERE is on the primary key column. */
        bool use_idx = st.where.active && plan.wca >= 0 && plan.ta->schema.pk_col == plan.wca;
        if (use_idx) {
            if (st.where.op == 0) {
                uint64_t pid = 0; uint32_t sid = 0;
                uint64_t tl0 = now_us();
                bool found = plan.ta->index.lookup(st.where.val, pid, sid);
                uint64_t tl1 = now_us();
                g_perf.pk_eq_selects.fetch_add(1, std::memory_order_relaxed);
                g_perf.pk_eq_lookup_us.fetch_add(tl1 - tl0, std::memory_order_relaxed);
                if (found) {
                    Row ra;
                    uint64_t tr0 = now_us();
                    bool ok = plan.ta->read_row(pid, sid, ra);
                    uint64_t tr1 = now_us();
                    g_perf.pk_eq_read_row_us.fetch_add(tr1 - tr0, std::memory_order_relaxed);
                    if (ok) {
                        uint64_t tb0 = now_us();
                        r.rows.push_back(build(ra, nullptr));
                        uint64_t tb1 = now_us();
                        g_perf.pk_eq_send_row_us.fetch_add(tb1 - tb0, std::memory_order_relaxed);
                    }
                }
            } else {
                auto pos = plan.ta->index.range_scan(st.where.val, st.where.op);
                for (auto &[pid, sid] : pos) {
                    Row ra; if (plan.ta->read_row(pid, sid, ra)) r.rows.push_back(build(ra, nullptr));
                }
            }
        } else {
            plan.ta->scan_serialized([&](const uint8_t *raw, uint32_t raw_len, uint64_t, uint32_t) -> bool {
                Row out;
                std::string pred;
                if (!Table::project_row_fields(raw, raw_len,
                                               st.where.active ? plan.wca : -1,
                                               plan.cia, st.where.active ? &pred : nullptr, out))
                    return true;
                if (st.where.active && plan.wca >= 0 &&
                    !val_match(pred, st.where.val, st.where.op,
                               plan.where_lit_numeric, plan.where_lit_dval))
                    return true;
                r.rows.push_back(std::move(out));
                return true;
            });
        }
    } else {
        /* INNER JOIN.
           If join column is PK of inner table, use index probes.
           Otherwise build a query-local hash table on the inner side. */
        bool bpk = (plan.tb->schema.pk_col == plan.jcb);
        if (bpk) {
            plan.ta->scan([&](const Row &ra, uint64_t, uint32_t) -> bool {
                if (st.where.active && plan.wca >= 0) {
                    if (plan.wca >= (int)ra.vals.size()) return true;
                    if (!val_match(ra.vals[plan.wca], st.where.val, st.where.op,
                                   plan.where_lit_numeric, plan.where_lit_dval)) return true;
                }
                if (plan.jca >= (int)ra.vals.size()) return true;
                const std::string &jv = ra.vals[plan.jca];
                uint64_t pid = 0; uint32_t sid = 0;
                if (plan.tb->index.lookup(jv, pid, sid)) {
                    Row rb; if (!plan.tb->read_row(pid, sid, rb)) return true;
                    if (st.where.active && plan.wcb >= 0 && plan.wcb < (int)rb.vals.size())
                        if (!val_match(rb.vals[plan.wcb], st.where.val, st.where.op,
                                       plan.where_lit_numeric, plan.where_lit_dval)) return true;
                    r.rows.push_back(build(ra, &rb));
                }
                return true;
            });
        } else {
            std::unordered_map<std::string, std::vector<Row>> rhs;
            plan.tb->scan([&](const Row &rb, uint64_t, uint32_t) -> bool {
                if (plan.jcb >= (int)rb.vals.size()) return true;
                if (st.where.active && plan.wcb >= 0) {
                    if (plan.wcb >= (int)rb.vals.size()) return true;
                    if (!val_match(rb.vals[plan.wcb], st.where.val, st.where.op,
                                   plan.where_lit_numeric, plan.where_lit_dval)) return true;
                }
                rhs[rb.vals[plan.jcb]].push_back(rb);
                return true;
            });

            plan.ta->scan([&](const Row &ra, uint64_t, uint32_t) -> bool {
                if (st.where.active && plan.wca >= 0) {
                    if (plan.wca >= (int)ra.vals.size()) return true;
                    if (!val_match(ra.vals[plan.wca], st.where.val, st.where.op,
                                   plan.where_lit_numeric, plan.where_lit_dval)) return true;
                }
                if (plan.jca >= (int)ra.vals.size()) return true;
                auto it = rhs.find(ra.vals[plan.jca]);
                if (it == rhs.end()) return true;
                for (const Row &rb : it->second)
                    r.rows.push_back(build(ra, &rb));
                return true;
            });
        }
    }
    return r;
}

/* ────────────────────────────────────────────────────────────────────────── */
/*  Wire protocol                                                              */
/*                                                                             */
/*  Client → Server: [sql_len:4][sql_bytes:N]                                 */
/*  Server → Client: [status:1]                                               */
/*    status=1 (error):  [msg_len:4][msg:N]                                   */
/*    status=0 (ok):     for each row: [col_count:4]                          */
/*                         per col: [name_len:4][name:N][val_len:4][val:N]    */
/*                       end: [0xFFFFFFFF:4]                                  */
/* ────────────────────────────────────────────────────────────────────────── */

static void send_error(int fd, const std::string &msg) {
    uint8_t st = 1; wra(fd, &st, 1);
    uint32_t l = (uint32_t)msg.size(); wra(fd, &l, 4); wra(fd, msg.data(), l);
}

static void send_ok(int fd) {
    uint8_t st = 0; wra(fd, &st, 1);
    uint32_t end = 0xFFFF'FFFFu; wra(fd, &end, 4);
}

static inline void append_u32(std::vector<char> &buf, uint32_t v) {
    size_t off = buf.size();
    buf.resize(off + sizeof(v));
    memcpy(buf.data() + off, &v, sizeof(v));
}

static bool send_row(int fd, const std::vector<std::string> &cols, const Row &row) {
    uint32_t cc = (uint32_t)cols.size();
    size_t need = sizeof(cc);
    for (size_t i = 0; i < cols.size(); ++i) {
        const auto &nm = cols[i];
        const auto &val = i < row.vals.size() ? row.vals[i] : std::string{};
        need += sizeof(uint32_t) * 2 + nm.size() + val.size();
    }

    std::vector<char> wire;
    wire.reserve(need);
    append_u32(wire, cc);
    for (size_t i = 0; i < cols.size(); ++i) {
        const auto &nm = cols[i];
        const auto &val = i < row.vals.size() ? row.vals[i] : std::string{};
        uint32_t nl = (uint32_t)nm.size(), vl = (uint32_t)val.size();
        append_u32(wire, nl);
        wire.insert(wire.end(), nm.begin(), nm.end());
        append_u32(wire, vl);
        wire.insert(wire.end(), val.begin(), val.end());
    }
    return wra(fd, wire.data(), wire.size());
}

static bool send_rows_begin(int fd) {
    uint8_t st = 0;
    return wra(fd, &st, 1);
}

static bool send_rows_end(int fd) {
    uint32_t end = 0xFFFF'FFFFu;
    return wra(fd, &end, 4);
}

static void send_rows(int fd, const ExecResult &res) {
    for (auto &row : res.rows) {
        if (!send_row(fd, res.cols, row)) return;
    }
}

static bool stream_select(int fd, const ParsedStmt &st) {
    SelectPlan plan;
    std::string errmsg;
    if (!build_select_plan(st, plan, errmsg)) {
        send_error(fd, errmsg);
        return true;
    }

    auto build = [&](const Row &ra, const Row *rb) -> Row {
        Row out;
        for (size_t i = 0; i < plan.cia.size(); ++i) {
            int ia = plan.cia[i], ib = i < plan.cib.size() ? plan.cib[i] : -1;
            if (ia >= 0 && ia < (int)ra.vals.size())
                out.vals.push_back(ra.vals[ia]);
            else if (ib >= 0 && rb && ib < (int)rb->vals.size())
                out.vals.push_back(rb->vals[ib]);
            else
                out.vals.push_back("");
        }
        return out;
    };

    if (!send_rows_begin(fd)) return false;

    if (!st.join.active) {
        bool use_idx = st.where.active && plan.wca >= 0 && plan.ta->schema.pk_col == plan.wca;
        if (use_idx) {
            if (st.where.op == 0) {
                uint64_t pid = 0; uint32_t sid = 0;
                uint64_t tl0 = now_us();
                bool found = plan.ta->index.lookup(st.where.val, pid, sid);
                uint64_t tl1 = now_us();
                g_perf.pk_eq_selects.fetch_add(1, std::memory_order_relaxed);
                g_perf.pk_eq_lookup_us.fetch_add(tl1 - tl0, std::memory_order_relaxed);
                if (found) {
                    Row ra;
                    uint64_t tr0 = now_us();
                    bool ok = plan.ta->read_row(pid, sid, ra);
                    uint64_t tr1 = now_us();
                    g_perf.pk_eq_read_row_us.fetch_add(tr1 - tr0, std::memory_order_relaxed);
                    if (ok) {
                        Row out = build(ra, nullptr);
                        uint64_t ts0 = now_us();
                        bool sent = send_row(fd, plan.cols, out);
                        uint64_t ts1 = now_us();
                        g_perf.pk_eq_send_row_us.fetch_add(ts1 - ts0, std::memory_order_relaxed);
                        if (!sent) return false;
                    }
                }
            } else {
                auto pos = plan.ta->index.range_scan(st.where.val, st.where.op);
                for (auto &[pid, sid] : pos) {
                    Row ra;
                    if (plan.ta->read_row(pid, sid, ra) && !send_row(fd, plan.cols, build(ra, nullptr)))
                        return false;
                }
            }
        } else {
            bool ok = true;
            plan.ta->scan_serialized([&](const uint8_t *raw, uint32_t raw_len, uint64_t, uint32_t) -> bool {
                Row out;
                std::string pred;
                if (!Table::project_row_fields(raw, raw_len,
                                               st.where.active ? plan.wca : -1,
                                               plan.cia, st.where.active ? &pred : nullptr, out))
                    return true;
                if (st.where.active && plan.wca >= 0 &&
                    !val_match(pred, st.where.val, st.where.op,
                               plan.where_lit_numeric, plan.where_lit_dval))
                    return true;
                ok = send_row(fd, plan.cols, out);
                return ok;
            });
            if (!ok) return false;
        }
        return send_rows_end(fd);
    }

    bool bpk = (plan.tb->schema.pk_col == plan.jcb);
    if (bpk) {
        bool ok = true;
        plan.ta->scan([&](const Row &ra, uint64_t, uint32_t) -> bool {
            if (st.where.active && plan.wca >= 0) {
                if (plan.wca >= (int)ra.vals.size()) return true;
                if (!val_match(ra.vals[plan.wca], st.where.val, st.where.op,
                               plan.where_lit_numeric, plan.where_lit_dval)) return true;
            }
            if (plan.jca >= (int)ra.vals.size()) return true;
            uint64_t pid = 0; uint32_t sid = 0;
            if (plan.tb->index.lookup(ra.vals[plan.jca], pid, sid)) {
                Row rb;
                if (!plan.tb->read_row(pid, sid, rb)) return true;
                if (st.where.active && plan.wcb >= 0 && plan.wcb < (int)rb.vals.size())
                    if (!val_match(rb.vals[plan.wcb], st.where.val, st.where.op,
                                   plan.where_lit_numeric, plan.where_lit_dval)) return true;
                ok = send_row(fd, plan.cols, build(ra, &rb));
                if (!ok) return false;
            }
            return true;
        });
        return ok && send_rows_end(fd);
    }

    std::unordered_map<std::string, std::vector<Row>> rhs;
    plan.tb->scan([&](const Row &rb, uint64_t, uint32_t) -> bool {
        if (plan.jcb >= (int)rb.vals.size()) return true;
        if (st.where.active && plan.wcb >= 0) {
            if (plan.wcb >= (int)rb.vals.size()) return true;
            if (!val_match(rb.vals[plan.wcb], st.where.val, st.where.op,
                           plan.where_lit_numeric, plan.where_lit_dval)) return true;
        }
        rhs[rb.vals[plan.jcb]].push_back(rb);
        return true;
    });

    bool ok = true;
    plan.ta->scan([&](const Row &ra, uint64_t, uint32_t) -> bool {
        if (st.where.active && plan.wca >= 0) {
            if (plan.wca >= (int)ra.vals.size()) return true;
            if (!val_match(ra.vals[plan.wca], st.where.val, st.where.op,
                           plan.where_lit_numeric, plan.where_lit_dval)) return true;
        }
        if (plan.jca >= (int)ra.vals.size()) return true;
        auto it = rhs.find(ra.vals[plan.jca]);
        if (it == rhs.end()) return true;
        for (const Row &rb : it->second) {
            ok = send_row(fd, plan.cols, build(ra, &rb));
            if (!ok) return false;
        }
        return true;
    });
    return ok && send_rows_end(fd);
}

static void checkpoint_and_truncate_wal() {
    if (!g_db) return;
    g_wal.flush();
    g_db->checkpoint();
    g_wal.reset();
}

static void print_perf_summary() {
    uint64_t stmts = g_perf.insert_statements.load(std::memory_order_relaxed);
    uint64_t rows = g_perf.insert_rows.load(std::memory_order_relaxed);
    if (!stmts && !rows) return;

    std::cerr << "\n[perf] insert statements: " << stmts << "\n";
    std::cerr << "[perf] insert rows: " << rows << "\n";
    std::cerr << "[perf] insert total us: " << g_perf.insert_total_us.load(std::memory_order_relaxed) << "\n";
    std::cerr << "[perf] row serialize us: " << g_perf.row_serialize_us.load(std::memory_order_relaxed) << "\n";
    std::cerr << "[perf] page mutation us: " << g_perf.page_mutation_us.load(std::memory_order_relaxed) << "\n";
    std::cerr << "[perf] page select us: " << g_perf.page_select_us.load(std::memory_order_relaxed) << "\n";
    std::cerr << "[perf] page copy us: " << g_perf.page_copy_us.load(std::memory_order_relaxed) << "\n";
    std::cerr << "[perf] page publish us: " << g_perf.page_publish_us.load(std::memory_order_relaxed) << "\n";
    std::cerr << "[perf] insert new pages: " << g_perf.insert_new_pages.load(std::memory_order_relaxed) << "\n";
    std::cerr << "[perf] insert page publishes: " << g_perf.insert_page_publishes.load(std::memory_order_relaxed) << "\n";
    std::cerr << "[perf] index insert us: " << g_perf.index_insert_us.load(std::memory_order_relaxed) << "\n";
    std::cerr << "[perf] wal append us: " << g_perf.wal_append_us.load(std::memory_order_relaxed) << "\n";
    std::cerr << "[perf] wal flush us: " << g_perf.wal_flush_us.load(std::memory_order_relaxed) << "\n";
    uint64_t btree_ns = g_perf.btree_read_ns.load(std::memory_order_relaxed);
    uint64_t data_ns = g_perf.data_pin_ns.load(std::memory_order_relaxed);
    uint64_t btree_calls = g_perf.btree_read_calls.load(std::memory_order_relaxed);
    uint64_t data_calls = g_perf.data_pin_calls.load(std::memory_order_relaxed);
    if (btree_calls) {
        std::cerr << "[perf] btree read ns: " << btree_ns << "\n";
        std::cerr << "[perf] btree read calls: " << btree_calls << "\n";
    }
    if (data_calls) {
        std::cerr << "[perf] data pin ns: " << data_ns << "\n";
        std::cerr << "[perf] data pin calls: " << data_calls << "\n";
    }
    uint64_t pk_eq = g_perf.pk_eq_selects.load(std::memory_order_relaxed);
    if (pk_eq) {
        std::cerr << "[perf] pk eq selects: " << pk_eq << "\n";
        std::cerr << "[perf] pk eq lookup us: " << g_perf.pk_eq_lookup_us.load(std::memory_order_relaxed) << "\n";
        std::cerr << "[perf] pk eq read_row us: " << g_perf.pk_eq_read_row_us.load(std::memory_order_relaxed) << "\n";
        std::cerr << "[perf] pk eq send/build us: " << g_perf.pk_eq_send_row_us.load(std::memory_order_relaxed) << "\n";
    }
    uint64_t twlocks = g_perf.table_wr_locks.load(std::memory_order_relaxed);
    if (twlocks) {
        std::cerr << "[perf] table wr locks: " << twlocks << "\n";
        std::cerr << "[perf] table wr wait us: " << g_perf.table_wr_wait_us.load(std::memory_order_relaxed) << "\n";
        std::cerr << "[perf] table wr hold us: " << g_perf.table_wr_hold_us.load(std::memory_order_relaxed) << "\n";
    }
}

/* ────────────────────────────────────────────────────────────────────────── */
/*  Thread pool                                                                */
/* ────────────────────────────────────────────────────────────────────────── */

static int      g_queue[8192];
static int      g_qh = 0, g_qt = 0;
static bool     g_stop = false;
static pthread_mutex_t g_qmu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  g_qcv = PTHREAD_COND_INITIALIZER;
static pthread_mutex_t g_clients_mu = PTHREAD_MUTEX_INITIALIZER;
static std::vector<int> g_clients;

static void q_push(int fd) {
    pthread_mutex_lock(&g_qmu);
    g_queue[g_qt++ % 8192] = fd;
    pthread_cond_signal(&g_qcv);
    pthread_mutex_unlock(&g_qmu);
}
static int q_pop() {
    pthread_mutex_lock(&g_qmu);
    while (g_qh == g_qt && !g_stop) pthread_cond_wait(&g_qcv, &g_qmu);
    if (g_stop && g_qh == g_qt) { pthread_mutex_unlock(&g_qmu); return -1; }
    int fd = g_queue[g_qh++ % 8192];
    pthread_mutex_unlock(&g_qmu); return fd;
}

static void register_client(int fd) {
    pthread_mutex_lock(&g_clients_mu);
    g_clients.push_back(fd);
    pthread_mutex_unlock(&g_clients_mu);
}

static void unregister_client(int fd) {
    pthread_mutex_lock(&g_clients_mu);
    for (size_t i = 0; i < g_clients.size(); ++i) {
        if (g_clients[i] == fd) {
            g_clients[i] = g_clients.back();
            g_clients.pop_back();
            break;
        }
    }
    pthread_mutex_unlock(&g_clients_mu);
}

static void shutdown_all_clients() {
    std::vector<int> clients;
    pthread_mutex_lock(&g_clients_mu);
    clients = g_clients;
    pthread_mutex_unlock(&g_clients_mu);
    for (int fd : clients) shutdown(fd, SHUT_RDWR);
}

static void handle_client(int fd) {
    register_client(fd);
    int flag = 1; setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &flag, sizeof flag);
    Parser parser;
    while (true) {
        uint32_t sql_len = 0;
        if (!rda(fd, &sql_len, 4)) break;
        if (!sql_len || sql_len > 16u * 1024u * 1024u) break;
        std::string sql(sql_len, '\0');
        if (!rda(fd, &sql[0], sql_len)) break;
        ParsedStmt st = parser.parse(sql);
        if (st.type == StmtKind::SELECT && st.err.empty()) {
            if (!stream_select(fd, st)) break;
            continue;
        }
        auto res = execute(st);
        if (res.err) send_error(fd, res.errmsg);
        else if (!res.cols.empty() || !res.rows.empty()) {
            if (!send_rows_begin(fd)) break;
            send_rows(fd, res);
            if (!send_rows_end(fd)) break;
        } else send_ok(fd);
    }
    unregister_client(fd);
    close(fd);
}

static void *worker(void *) {
    while (true) { int fd = q_pop(); if (fd < 0) break; handle_client(fd); }
    return nullptr;
}

static void on_signal(int) {
    g_terminate = 1;
    g_stop = true;
    pthread_cond_broadcast(&g_qcv);
    if (g_listen_fd >= 0) close(g_listen_fd);
}

/* ────────────────────────────────────────────────────────────────────────── */
/*  main                                                                       */
/* ────────────────────────────────────────────────────────────────────────── */

int main() {
    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);
    mkdirp(DATA_DIR); mkdirp(IDX_DIR); mkdirp(WAL_DIR);

    g_wal.open(WAL_FILE);
    g_db = new Database();
    g_wal.replay([](uint32_t tid, uint64_t pgid, uint32_t slot, const uint8_t *data, uint32_t len) {
        if (!g_db) return;
        auto t = g_db->get_by_tid(tid);
        if (!t) return;
        t->replay_insert_row(pgid, slot, data, len);
    });
    g_db->checkpoint();
    g_wal.reset();

    pthread_t ws[THREAD_POOL_SZ];
    for (int i = 0; i < THREAD_POOL_SZ; ++i)
        pthread_create(&ws[i], nullptr, worker, nullptr);

    int sfd = socket(AF_INET, SOCK_STREAM, 0);
    g_listen_fd = sfd;
    int opt = 1; setsockopt(sfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof opt);

    sockaddr_in addr{}; addr.sin_family = AF_INET;
    addr.sin_port        = htons(PORT);
    addr.sin_addr.s_addr = INADDR_ANY;

    if (bind(sfd, (sockaddr *)&addr, sizeof addr) < 0) { perror("bind"); return 1; }
    listen(sfd, ACCEPT_BACKLOG);
    std::cout << "FlexQL server listening on port " << PORT << "\n";

    while (!g_terminate) {
        sockaddr_in ca{}; socklen_t cl = sizeof ca;
        int cfd = accept(sfd, (sockaddr *)&ca, &cl);
        if (cfd < 0) {
            if (g_terminate) break;
            continue;
        }
        q_push(cfd);
    }
    g_stop = true; pthread_cond_broadcast(&g_qcv);
    shutdown_all_clients();
    for (int i = 0; i < THREAD_POOL_SZ; ++i) pthread_join(ws[i], nullptr);
    checkpoint_and_truncate_wal();
    print_perf_summary();
    delete g_db;
    g_db = nullptr;
    return 0;
}
