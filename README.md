# pgrollback

**A PostgreSQL proxy that gives every test its own sandbox and throws it away afterwards.**
Your app and tests run real SQL against a real database; nothing they write is ever committed.

[![CI](https://github.com/asfixia/pgrollback/actions/workflows/ci.yml/badge.svg)](https://github.com/asfixia/pgrollback/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/asfixia/pgrollback)](https://github.com/asfixia/pgrollback/releases)
[![Go version](https://img.shields.io/github/go-mod/go-version/asfixia/pgrollback)](go.mod)
[![License](https://img.shields.io/github/license/asfixia/pgrollback)](LICENSE)

![pgrollback demo: insert through the proxy, a second connection sees the rows, the real database sees nothing, the GUI lists the queries, closing the sandbox rolls everything back](doc/demo.gif)

Point your app at pgrollback instead of Postgres and set `application_name=pgrollback_<test id>`.
Every connection with the same id shares one open transaction; different ids are isolated.
When the test ends, pgrollback rolls that transaction back. No dumps, no `TRUNCATE`, no cleanup scripts.

- [Quick start](#quick-start)
- [What it is / what it is not](#what-it-is--what-it-is-not)
- [How it works](#how-it-works)
- [Use it from your tests](#use-it-from-your-tests)
- [Ending a sandbox](#ending-a-sandbox)
- [CI (GitHub Actions)](#ci-github-actions)
- [Configuration](#configuration)
- [GUI](#gui)
- [Running in the background](#running-in-the-background)
- [Troubleshooting](#troubleshooting)
- [Building from source](#building-from-source)

## Quick start

You need a PostgreSQL 14+ server for testing. If you don't have one, start a throwaway one:

```bash
docker run --rm -d --name pg -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:16
```

### Linux

```bash
V=$(curl -s https://api.github.com/repos/asfixia/pgrollback/releases/latest | grep -o '"tag_name": *"[^"]*"' | cut -d'"' -f4)
curl -Lo pgrollback      https://github.com/asfixia/pgrollback/releases/download/$V/pgrollback-$V-linux-amd64
curl -LO                 https://github.com/asfixia/pgrollback/releases/download/$V/pgrollback.yaml
chmod +x pgrollback
sudo apt-get install -y libayatana-appindicator3-1   # tray-icon library the binary links against

./pgrollback pgrollback.yaml               # desktop session
xvfb-run -a ./pgrollback pgrollback.yaml   # server / container without a display
```

### Windows (PowerShell)

```powershell
$V = (Invoke-RestMethod https://api.github.com/repos/asfixia/pgrollback/releases/latest).tag_name
Invoke-WebRequest "https://github.com/asfixia/pgrollback/releases/download/$V/pgrollback-$V-windows-amd64.exe" -OutFile pgrollback.exe
Invoke-WebRequest "https://github.com/asfixia/pgrollback/releases/download/$V/pgrollback.yaml" -OutFile pgrollback.yaml

.\pgrollback.exe        # reads pgrollback.yaml next to the exe; double-clicking works too
```

A single `.exe`, no runtime to install. A tray icon appears with *Open GUI*, *Rollback All* and *Quit*.

### Try it

The sample `pgrollback.yaml` listens on `localhost:5433` and forwards to Postgres on `localhost:5432` (user `postgres`, password `postgres`). In PowerShell, put each `psql` command on one line.

```bash
# Through the proxy, sandbox "test42"
psql "postgresql://postgres:postgres@localhost:5433/postgres?application_name=pgrollback_test42" \
  -c "create table todos (id serial primary key, title text); insert into todos (title) values ('buy milk')"

# Another connection, same id: same sandbox, the row is there
psql "postgresql://postgres:postgres@localhost:5433/postgres?application_name=pgrollback_test42" -c "select id, title from todos"

# Straight to Postgres: the table does not even exist
psql "postgresql://postgres:postgres@localhost:5432/postgres" -c "select id, title from todos"
```

Open **http://localhost:5433/** to watch the sandbox and its queries. Then throw it away:

```bash
curl -X POST "http://localhost:5433/api/sessions/close?test_id=test42"     # Windows: curl.exe

# Same query through the proxy again: relation "todos" does not exist (the sandbox, table included, is gone)
psql "postgresql://postgres:postgres@localhost:5433/postgres?application_name=pgrollback_test42" -c "select id, title from todos"
```

## What it is / what it is not

**It is**

- A PostgreSQL **wire-protocol proxy**. Any client works: psql, libpq, pgx, JDBC, node-postgres, psycopg, PDO, pgAdmin, DBeaver.
- **One real transaction per sandbox.** The sandbox is picked by `application_name`. Client `BEGIN` / `COMMIT` / `ROLLBACK` become savepoints inside it.
- **Pool-friendly.** Many connections, and reconnects, with the same id all see the same uncommitted data. A sandbox survives client disconnects until you end it.
- **Real Postgres.** Triggers, constraints, extensions and Postgres-specific SQL run on the real server.
- **Observable.** A built-in web GUI and JSON API show every sandbox and every query, with timing and the connection it came from.

**It is not**

- **Not a mock or an in-memory database.** You need a running PostgreSQL 14+ server.
- **Not for production traffic.** Writes are never committed, and a sandbox keeps one transaction open for as long as it lives.
- **Not a security boundary.** It accepts any password and connects with its own credentials. It has no TLS on either side, and its HTTP API has no authentication. Keep it on `localhost` or a private test network.
- **Not a backup, snapshot or migration tool.** Run migrations straight against Postgres so they persist; run tests through the proxy.
- **Not multi-database.** Every sandbox uses `postgres.database`, `postgres.user` and `postgres.password` from the config. The client's `dbname`, `user` and password are ignored. To test against two databases, run two proxies.

**Things that behave differently inside a sandbox** (all because everything runs in one transaction):

| Behaviour | Why |
|---|---|
| `VACUUM`, `CREATE INDEX CONCURRENTLY`, `CREATE DATABASE`, `ALTER SYSTEM` fail with *cannot run inside a transaction block* | Postgres refuses them inside a transaction |
| `now()` / `current_timestamp` return the same value for the whole sandbox | they return the transaction start time; use `clock_timestamp()` if you need a moving clock |
| Sequence values (`serial`, identity) are not rolled back | sequences are non-transactional in Postgres |
| Row and table locks are held until the sandbox ends | a lock lives until its transaction ends; two sandboxes touching the same rows wait for each other (the GUI shows *waiting on lock*) |
| Only one connection per sandbox can have an open `BEGIN` at a time | they share one backend transaction; a second `BEGIN` from another connection gets *only one transaction could start a transaction at a time* |
| Statements from all connections of a sandbox run one after another | they share one backend connection |

## How it works

```mermaid
flowchart LR
  a1["test A · connection 1"] -->|"application_name=pgrollback_A"| P
  a2["test A · connection 2"] -->|"application_name=pgrollback_A"| P
  b1["test B"] -->|"application_name=pgrollback_B"| P
  P["pgrollback :5433<br/>(GUI on the same port)"] -->|"connection A: BEGIN … never COMMIT"| PG[("PostgreSQL :5432")]
  P -->|"connection B: BEGIN … never COMMIT"| PG
```

1. A client connects. pgrollback reads `application_name`: `pgrollback_<id>` or `pgrollback-<id>` gives sandbox `<id>`, any other value is used as-is, and an empty one goes to the `default` sandbox.
2. The first connection for a sandbox opens one backend connection to Postgres and starts a transaction. Later connections with the same id reuse it.
3. Transaction-control statements are rewritten so the backend transaction never ends:

| Client sends | Postgres runs |
|---|---|
| `BEGIN` | `SAVEPOINT pgrollback_v_N` (N = nesting level) |
| `COMMIT` | `RELEASE SAVEPOINT pgrollback_v_N` |
| `ROLLBACK` | `ROLLBACK TO SAVEPOINT pgrollback_v_N; RELEASE SAVEPOINT pgrollback_v_N` |
| `COMMIT` / `ROLLBACK` with no open `BEGIN` | nothing |
| your own `SAVEPOINT` / `RELEASE` / `ROLLBACK TO` | passed through, guarded so an error does not abort the whole sandbox |

4. Ending the sandbox runs `ROLLBACK` on the backend transaction and closes the backend connection.

## Use it from your tests

Point the connection at the proxy and put the test id in `application_name`:

| Client | Connection |
|---|---|
| libpq / psql / psycopg / Ruby `pg` | `postgresql://postgres:x@localhost:5433/postgres?application_name=pgrollback_test42` |
| Go (pgx, lib/pq) | `"postgres://postgres:x@localhost:5433/postgres?application_name=pgrollback_" + id` |
| Java (JDBC) | `jdbc:postgresql://localhost:5433/postgres?ApplicationName=pgrollback_test42` |
| Node (`pg`) | `new Pool({ host: 'localhost', port: 5433, application_name: 'pgrollback_' + id })` |
| PHP (PDO) | `new PDO("pgsql:host=localhost;port=5433;dbname=postgres;application_name=pgrollback_test42", "postgres", "x")` |
| Environment (any libpq client) | `PGPORT=5433 PGAPPNAME=pgrollback_test42` |

`application_name` must be set **when connecting**. Running `SET application_name` later does not move a connection to another sandbox.

Two common patterns:

- **One sandbox per test.** Use the test name as the id and end the sandbox in teardown (see below). The safest choice for parallel tests.
- **One sandbox per worker.** Keep the connections open and run `pgrollback rollback` between tests. This is cheaper, because it resets the data without reconnecting.

## Ending a sandbox

From SQL, on any connection of the sandbox (send it as a plain statement, e.g. `db.Exec("pgrollback rollback")`):

| Command | Effect |
|---|---|
| `pgrollback rollback` | Roll back everything in this sandbox and start a fresh transaction. Connections stay open. |
| `pgrollback disconnect` | End the sandbox when this connection closes. |
| `pgrollback status` | One row: `test_id`, `active`, `level`, `created_at`. |
| `pgrollback list` | The same columns, one row per sandbox. |
| `pgrollback cleanup` | End sandboxes idle for longer than `proxy.timeout`; returns how many. |
| `pgrollback begin` | Create the sandbox now if it does not exist yet. |

Over HTTP, on the same port as the proxy:

| Request | Effect |
|---|---|
| `POST /api/sessions/close` with `{"test_id":"test42"}` or `?test_id=test42` | Roll back and end one sandbox. |
| `POST /api/sessions/rollback-all` | Roll back and end every sandbox; returns `{"destroyed": n}`. |
| `GET /api/sessions` | Sandboxes with their recent queries (JSON). |
| `GET /api/history?session=<id>&since_seq=<n>&limit=<n>` | Query history, oldest first, at most 5000 per page. `truncated: true` means older entries were already dropped. |
| `POST /api/sessions/clear-history` with `test_id` | Clear one sandbox's history. |
| `GET /api/sessions/stream` | Server-Sent Events feed used by the GUI. |
| `GET /api/config`, `POST /api/config/save` | Used by the GUI *Settings* dialog; saving writes the config file. |

Restarting pgrollback also rolls back every sandbox. Nothing is ever committed in any of these cases.

## CI (GitHub Actions)

```yaml
jobs:
  test:
    runs-on: ubuntu-latest
    services:
      postgres:
        image: postgres:16
        env: { POSTGRES_PASSWORD: postgres }
        ports: ["5432:5432"]
        options: --health-cmd pg_isready --health-interval 5s --health-retries 10
    steps:
      - uses: actions/checkout@v4
      - name: Start pgrollback on :5433
        env: { POSTGRES_PASSWORD: postgres, PGROLLBACK_LISTEN_PORT: "5433" }
        run: |
          sudo apt-get update -qq && sudo apt-get install -y -qq xvfb libayatana-appindicator3-1
          V=$(curl -s https://api.github.com/repos/asfixia/pgrollback/releases/latest | grep -o '"tag_name": *"[^"]*"' | cut -d'"' -f4)
          curl -sLo pgrollback https://github.com/asfixia/pgrollback/releases/download/$V/pgrollback-$V-linux-amd64
          chmod +x pgrollback
          xvfb-run -a ./pgrollback > pgrollback.log 2>&1 &
          timeout 30 bash -c 'until curl -s localhost:5433/api/sessions > /dev/null; do sleep 1; done'
      - run: ./migrate.sh   # straight to :5432, so the schema is committed
      - run: ./test.sh      # through :5433 with application_name=pgrollback_<test>
```

No config file is needed here: without one, pgrollback uses its defaults plus the environment variables below.

## Configuration

pgrollback reads the YAML file given as its **first argument**. With no argument, it reads `pgrollback.yaml` next to the executable. If that file is missing too, it runs on defaults. Environment variables override the file.

```yaml
postgres:            # the real server; only pgrollback connects here
  host: localhost
  port: 5432
  database: postgres
  user: postgres
  password: postgres
proxy:               # where your app connects (PostgreSQL protocol and GUI on the same port)
  listen_host: localhost
  listen_port: 5433
```

| YAML key | Environment variable | Default | Notes |
|---|---|---|---|
| `postgres.host` | `POSTGRES_HOST` | `localhost` | |
| `postgres.port` | `POSTGRES_PORT` | `5432` | |
| `postgres.database` | `POSTGRES_DB` | `postgres` | Used by every sandbox. |
| `postgres.user` | `POSTGRES_USER` | `postgres` | |
| `postgres.password` | `POSTGRES_PASSWORD` | *(empty)* | |
| `postgres.session_timeout` | `POSTGRES_SESSION_TIMEOUT` | `24h` | `idle_in_transaction_session_timeout` of each backend connection. |
| `proxy.listen_host` | `PGROLLBACK_LISTEN_HOST` | `localhost` | A host name binds every address it resolves to (`localhost` → `127.0.0.1` and `::1`). |
| `proxy.listen_port` | `PGROLLBACK_LISTEN_PORT` | `5432` | Change it if Postgres runs on the same machine. |
| `proxy.timeout` | `PGROLLBACK_TIMEOUT` | `1h` | Idle time after which `pgrollback cleanup` ends a sandbox. |
| `proxy.keepalive_interval` | `PGROLLBACK_KEEPALIVE_INTERVAL` | `60s` | Pings each backend connection; keep it below `session_timeout`. |
| `proxy.language` | `PGROLLBACK_LANGUAGE` | `en` | Language of the errors pgrollback itself sends to clients: `en` or `pt`. Errors from Postgres are passed through unchanged. |
| `logging.level` | `PGROLLBACK_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error`. |
| `logging.file` | `PGROLLBACK_LOG_FILE` | *(stderr)* | |
| `logging.max_size_mb` / `logging.max_files` | | `50` / `10` | Rotation for the log file and `history.file`. |
| `history.ring_size` | | `20000` | Queries kept in memory for the GUI and `/api/history`. |
| `history.file` | `PGROLLBACK_HISTORY_FILE` | *(none)* | One JSON line per finished query. |
| `history.shared_sessions` | `PGROLLBACK_SHARED_SESSIONS` | `[default]` | Sandboxes used by people rather than tests; the GUI lists them apart. |
| `sandbox_groups` | | pgAdmin, DBeaver on; DataGrip off | See [GUI](#gui). |

Durations use Go syntax (`900s`, `15m`, `24h`). Source of truth: [`internal/config/config.go`](internal/config/config.go).

## GUI

Open `http://<listen_host>:<listen_port>/` (or double-click the tray icon).

![pgrollback GUI: sandboxes on the left, the queries of the selected sandbox on the right, with BEGIN/COMMIT shown as SAVEPOINT/RELEASE](doc/gui.png)

- Sandboxes on the left. Each query shows its timing (database vs. proxy) and the connection, address and `application_name` it came from.
- The top bar counts queries without an `application_name`, sandboxes waiting on a lock, and slow queries.
- *Roll back sandbox…* and *Roll back all…* end sandboxes, the same as the HTTP API.
- *Settings* edits the config file, including **sandbox groups**. pgAdmin and DBeaver open one connection per window, each with a different `application_name`. As separate sandboxes they would not see each other's changes and would block each other on locks. A group rule (a Go regexp on `application_name`) puts them all in one sandbox. `pgrollback_<id>` and `default` are never grouped.

## Running in the background

**Windows.** The release `.exe` runs in a console window plus a tray icon. To start it at logon, put a shortcut in `shell:startup` or create a Task Scheduler task *At log on*. For a tray-only build with no console window, build with `-ldflags "-H windowsgui"` (see [CONTRIBUTING.md](CONTRIBUTING.md)).

**Linux.** The binary needs a display for its tray icon. On a server, wrap it in `xvfb-run -a`. As a systemd service:

```ini
# /etc/systemd/system/pgrollback.service
[Service]
ExecStart=/usr/bin/xvfb-run -a /usr/local/bin/pgrollback /etc/pgrollback.yaml
Restart=on-failure

[Install]
WantedBy=multi-user.target
```

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `config file not found: --config` | There is no `--config` flag; pass the path as the first argument: `pgrollback my.yaml`. |
| Linux: `Gtk-WARNING: cannot open display`, then exit | No display for the tray icon. Run it under `xvfb-run -a`. |
| `error while loading shared libraries: libayatana-appindicator3.so.1` | `sudo apt-get install libayatana-appindicator3-1`. |
| `unrecognized configuration parameter "idle_session_timeout"` | The server is PostgreSQL 13 or older; pgrollback needs 14+. |
| `failed to listen on localhost:5432` | Postgres already uses that port; set `proxy.listen_port` (e.g. 5433). |
| Client insists on SSL (`sslmode=require`) | pgrollback does not speak TLS; use `sslmode=disable` or `prefer`. |
| My queries show up in sandbox `default` or `psql` | The client did not set `application_name` at connect time (psql defaults to `psql`). |

## Building from source

Go 1.23+ and a C compiler (CGO, for the SQL parser). Short version:

```bash
make build                                   # Linux: needs libayatana-appindicator3-dev
go test ./...                                # unit tests
go test ./test/integration/... -tags=integration   # needs a PostgreSQL server
```

Windows (MinGW), tests, debugging and releases: [CONTRIBUTING.md](CONTRIBUTING.md).

## License

Apache 2.0. See [LICENSE](LICENSE).
