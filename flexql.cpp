/*
 * flexql client API — flexql_open / close / exec / free
 * Single file, no headers beyond flexql.h and POSIX sockets.
 */
#include "flexql.h"
#include <arpa/inet.h>
#include <cstdlib>
#include <cstring>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
#include <string>
#include <vector>
struct FlexQL { int fd; };

static bool _wra(int fd, const void *b, size_t n) {
    const char *p = (const char *)b;
    while (n) { ssize_t w = write(fd, p, n); if (w <= 0) return false; p += w; n -= (size_t)w; }
    return true;
}
static bool _rda(int fd, void *b, size_t n) {
    char *p = (char *)b;
    while (n) { ssize_t r = read(fd, p, n); if (r <= 0) return false; p += r; n -= (size_t)r; }
    return true;
}

int flexql_open(const char *host, int port, FlexQL **db) {
    if (!db) return FLEXQL_ERROR;
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return FLEXQL_ERROR;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons((uint16_t)port);
    if (inet_pton(AF_INET, host, &addr.sin_addr) <= 0) { close(fd); return FLEXQL_ERROR; }
    if (connect(fd, (sockaddr *)&addr, sizeof addr) < 0) { close(fd); return FLEXQL_ERROR; }
    int flag = 1; setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &flag, sizeof flag);
    *db = (FlexQL *)malloc(sizeof(FlexQL));
    if (!*db) { close(fd); return FLEXQL_ERROR; }
    (*db)->fd = fd;
    return FLEXQL_OK;
}

int flexql_close(FlexQL *db) {
    if (!db) return FLEXQL_ERROR;
    close(db->fd); free(db); return FLEXQL_OK;
}

int flexql_exec(FlexQL *db, const char *sql,
                int (*cb)(void *, int, char **, char **),
                void *arg, char **errmsg) {
    if (!db || !sql) return FLEXQL_ERROR;
    if (errmsg) *errmsg = nullptr;

    uint32_t sql_len = (uint32_t)strlen(sql);
    if (!_wra(db->fd, &sql_len, 4) || !_wra(db->fd, sql, sql_len)) return FLEXQL_ERROR;

    uint8_t status = 0;
    if (!_rda(db->fd, &status, 1)) return FLEXQL_ERROR;

    if (status == 1) {                          /* server-side error */
        uint32_t elen = 0;
        if (!_rda(db->fd, &elen, 4)) return FLEXQL_ERROR;
        char *msg = (char *)malloc(elen + 1);
        if (!msg) return FLEXQL_ERROR;
        if (!_rda(db->fd, msg, elen)) { free(msg); return FLEXQL_ERROR; }
        msg[elen] = '\0';
        if (errmsg) *errmsg = msg; else free(msg);
        return FLEXQL_ERROR;
    }

    std::vector<std::string> names_store;
    std::vector<std::string> values_store;
    std::vector<char *> names;
    std::vector<char *> values;
    bool stop_after_row = false;
    while (true) {
        uint32_t col_count = 0;
        if (!_rda(db->fd, &col_count, 4)) return FLEXQL_ERROR;
        if (col_count == 0xFFFFFFFFu) break;

        names_store.resize(col_count);
        values_store.resize(col_count);
        names.resize(col_count);
        values.resize(col_count);

        bool ok = true;
        for (uint32_t i = 0; i < col_count && ok; ++i) {
            uint32_t nl = 0;
            if (!_rda(db->fd, &nl, 4)) { ok = false; break; }
            names_store[i].resize(nl);
            if (nl && !_rda(db->fd, names_store[i].data(), nl)) { ok = false; break; }
            names[i] = const_cast<char *>(names_store[i].c_str());
            uint32_t vl = 0;
            if (!_rda(db->fd, &vl, 4)) { ok = false; break; }
            values_store[i].resize(vl);
            if (vl && !_rda(db->fd, values_store[i].data(), vl)) { ok = false; break; }
            values[i] = const_cast<char *>(values_store[i].c_str());
        }
        if (!ok) return FLEXQL_ERROR;
        if (!stop_after_row && cb) {
            int ret = cb(arg, (int)col_count, values.data(), names.data());
            if (ret != 0) stop_after_row = true;
        }
    }
    return FLEXQL_OK;
}

void flexql_free(void *ptr) { free(ptr); }
