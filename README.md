# FlexQL

FlexQL is a simplified SQL-like client-server database system implemented in C++. The project was developed as part of a database systems design assignment. It supports a small but useful subset of relational database functionality, including table creation, insertion, selection with filtering, primary-key indexing, joins, persistence, and concurrent clients.

The system is split into two parts:
- a database server that stores data, executes queries, and manages persistence
- a client interface that sends SQL-like commands to the server through the required FlexQL C/C++ API

The implementation is designed to be compact enough to study easily while still covering the main ideas behind database internals such as storage layout, indexing, caching, concurrency, and recovery.

## Supported functionality

FlexQL currently supports:

- `CREATE TABLE`
- `INSERT INTO ... VALUES (...)`
- `SELECT *`
- `SELECT` with specific columns
- single-condition `WHERE` clauses using `=`, `<`, `>`, `<=`, `>=`
- `INNER JOIN`
- primary-key indexing
- multiple concurrent client connections
- persistent on-disk storage
- WAL-based recovery across restarts

## Project files

The core submission files are:

- `server.cpp`
  The database server. This file contains the parser, executor, storage engine, buffer pool, B+ tree index, WAL and recovery logic, and the multithreaded TCP server.

- `flexql.cpp`
  Implementation of the required client API.

- `flexql.h`
  Public header defining the FlexQL API.

- `repl.cpp`
  A simple interactive client (REPL) built on top of the API.

- `Makefile`
  Build rules for the server and client.

## Build instructions

To build the project:

```bash
make
```

This produces:

- `flexql-server`
- `flexql-client`

## Running the system

Start the server:

```bash
./flexql-server
```

In another terminal, start the client:

```bash
./flexql-client
```

The client will connect to `127.0.0.1:9000` by default.

You can also specify host and port explicitly:

```bash
./flexql-client 127.0.0.1 9000
```

## Example session

```sql
CREATE TABLE USERS(ID DECIMAL PRIMARY KEY, NAME VARCHAR(32), SCORE DECIMAL);
INSERT INTO USERS VALUES (1, 'Alice', 1000);
INSERT INTO USERS VALUES (2, 'Bob', 1200);
SELECT * FROM USERS;
SELECT NAME FROM USERS WHERE ID = 1;
```

## Persistence and recovery

FlexQL stores data on disk and reloads it across restarts.

- table files are stored in `data/tables/`
- index files are stored in `data/indexes/`
- the write-ahead log is stored in `data/wal/`

On startup, the server:
- loads existing table metadata and index files
- replays the WAL
- checkpoints data and resets the WAL

This means inserted rows persist across server restarts as long as the `data/` directory is preserved.

## Design summary

Some important implementation choices are:

- **Page-based storage:** each table is stored as a paged file with schema metadata on page 0 and row data on later pages.
- **Row-oriented layout:** rows are serialized and stored in variable-length form to support flexible `VARCHAR` fields.
- **Primary-key B+ tree:** each table maintains an on-disk B+ tree for the primary key, enabling faster exact lookup and range scans.
- **Buffer pool:** frequently accessed pages are cached in memory to reduce repeated disk I/O.
- **Write-ahead logging:** inserts are recorded in a WAL before recovery is considered complete, allowing the server to reconstruct committed rows after restart.
- **Threaded server:** the server uses a worker-thread model to serve multiple client connections safely.

## Notes

- The SQL supported here is intentionally limited to the subset required by the assignment.
- The project does not use any external database libraries.
- The client REPL is only a thin interface; all query parsing and execution happens on the server side.

## Clean build

To remove generated binaries:

```bash
make clean
```
