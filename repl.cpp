/*
 * flexql-client — interactive REPL
 * Usage: ./flexql-client [host] [port]
 */
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <chrono>
#include <iostream>
#include <string>
#include "flexql.h"

struct QueryStats {
    long long rows = 0;
};

static int print_row(void *data, int argc, char **argv, char **cols) {
    auto *stats = static_cast<QueryStats *>(data);
    if (stats) ++stats->rows;
    for (int i = 0; i < argc; ++i)
        printf("  %-30s = %s\n", cols[i], argv[i] ? argv[i] : "NULL");
    puts("");
    return 0;
}

int main(int argc, char **argv) {
    const char *host = "127.0.0.1";
    int port = 9000;
    if (argc >= 2) host = argv[1];
    if (argc >= 3) port = atoi(argv[2]);

    FlexQL *db = nullptr;
    if (flexql_open(host, port, &db) != FLEXQL_OK) {
        fprintf(stderr, "Cannot connect to %s:%d\n", host, port);
        return 1;
    }
    printf("Connected to FlexQL at %s:%d\n", host, port);

    std::string line, buf;
    while (true) {
        fputs(buf.empty() ? "flexql> " : "     -> ", stdout);
        fflush(stdout);
        if (!std::getline(std::cin, line)) break;
        if (line == ".exit" || line == ".quit") break;
        if (line.empty()) continue;
        buf += " " + line;
        if (buf.find(';') != std::string::npos) {
            char *err = nullptr;
            QueryStats stats;
            auto start = std::chrono::steady_clock::now();
            if (flexql_exec(db, buf.c_str(), print_row, &stats, &err) != FLEXQL_OK) {
                if (err) { fprintf(stderr, "Error: %s\n", err); flexql_free(err); }
            } else {
                auto end = std::chrono::steady_clock::now();
                auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(end - start).count();
                printf("%lld row%s returned in %.3f s\n",
                       stats.rows, stats.rows == 1 ? "" : "s", ms / 1000.0);
            }
            buf.clear();
        }
    }
    flexql_close(db);
    puts("Disconnected.");
    return 0;
}
