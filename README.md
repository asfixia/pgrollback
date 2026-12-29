# pgrollback

**Run your tests, including browser E2E tests, against your normal dev database. Afterwards the database is exactly as it was.**

[![CI](https://github.com/asfixia/pgrollback/actions/workflows/ci.yml/badge.svg)](https://github.com/asfixia/pgrollback/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/asfixia/pgrollback)](https://github.com/asfixia/pgrollback/releases)
[![Go version](https://img.shields.io/github/go-mod/go-version/asfixia/pgrollback)](go.mod)
[![License](https://img.shields.io/github/license/asfixia/pgrollback)](LICENSE)

![What pgrollback does: a todo site is connected to PostgreSQL through pgrollback; adding a todo (INSERT), ticking one (UPDATE) and an ALTER TABLE all change the site and the database inside one open transaction, because pgrollback turns the app's BEGIN and COMMIT into savepoints; when the test ends pgrollback sends ROLLBACK, undoes each change, and the site and database are exactly as before](doc/what-it-does.svg)

pgrollback is a PostgreSQL proxy. Point your tests and your app at it instead of at PostgreSQL: everything they write stays in an open transaction that is never committed, and is rolled back when the test ends.

## Why

- **No reset step.** No `TRUNCATE`, re-seeding, dumps or separate test database. Run the suite, and the data is ready for the next run.
- **Works across processes.** The test runner, the app server it drives, and a browser in between all see the same uncommitted data.
- **Parallel tests are isolated.** Each test id gets its own sandbox.

| Approach | Browser E2E | Cleanup between runs | Trade-off |
|---|---|---|---|
| Framework test transactions (Laravel `DatabaseTransactions`, Django `TestCase`, Rails transactional tests) | Only when the app runs in the test process and shares its connection | None | Does not cover an app server started separately |
| Truncate / reset / seed scripts | Yes | Script after every run | Slower as data grows; scripts to maintain; parallel tests collide |
| Testcontainers / fresh database per run | Yes | New database | Start-up, migrations and seed on every run; not your dev data |
| Database branching services | Yes | New branch | Needs that hosted service; a branch per run or per test |
| **pgrollback** | Yes | None | One long transaction per sandbox; see [Limitations](#limitations) |

## How it works

pgrollback wraps everything your app does in one transaction that is never committed. Every connection and every command of a sandbox runs inside it, so the app sees its own changes as if they were saved, and when the sandbox ends they all disappear.

Each sandbox (picked by `application_name`) holds one backend connection with that open transaction. pgrollback forwards your SQL into it and translates the transaction commands, so PostgreSQL never receives a `COMMIT`:

| Client sends | Postgres runs |
|---|---|
| first connection of a sandbox | `BEGIN` (the sandbox's transaction) |
| `BEGIN` | `SAVEPOINT pgrollback_v_N` (N = nesting level) |
| `COMMIT` | `RELEASE SAVEPOINT pgrollback_v_N` |
| `ROLLBACK` | `ROLLBACK TO SAVEPOINT pgrollback_v_N; RELEASE SAVEPOINT pgrollback_v_N` |
| `COMMIT` / `ROLLBACK` with no open `BEGIN` | nothing; the client gets a normal success reply, and the sandbox transaction stays open |
| your own `SAVEPOINT` / `RELEASE` / `ROLLBACK TO` | run inside the sandbox transaction, guarded so an error does not abort the whole sandbox |
| anything else (`INSERT`, `UPDATE`, `ALTER TABLE`, …) | run as-is inside the sandbox transaction |
| the sandbox ends | `ROLLBACK` |

The real thing, [examples/playwright-todo](examples/playwright-todo) (Postgres with seed data, pgrollback, a small Node todo app and parallel Playwright tests, all in Docker Compose):

![pgrollback demo: the todo app shows its 3 todos; a Playwright test opens it in its own pgrollback sandbox, adds "Water the plants" and marks "Buy milk" done while the pgrollback GUI lists the INSERT and UPDATE; the test ends and pgrollback rolls the sandbox back; reloading the app shows the same 3 todos as before](doc/demo.gif)

## Quick start

You need Docker, `psql` and a PostgreSQL 14+ server. None at hand? `docker run -d -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:16`.

```bash
docker run -d --name pgrollback -p 5433:5433 --add-host=host.docker.internal:host-gateway \
  -e POSTGRES_HOST=host.docker.internal -e POSTGRES_PASSWORD=postgres ghcr.io/asfixia/pgrollback

P="postgresql://postgres:x@localhost:5433/postgres?application_name=pgrollback_demo"
psql "$P" -c "create table todos (title text); insert into todos values ('buy milk')"
psql "$P" -c "select * from todos"          # another connection, same sandbox: 1 row
psql "postgresql://postgres:postgres@localhost:5432/postgres" -c "select * from todos"   # real Postgres: relation does not exist
curl -X POST "http://localhost:5433/api/sessions/close?test_id=demo"                       # roll back and end the sandbox
```

Watch it at **http://localhost:5433/**. PowerShell: `$P = "..."`, `curl.exe`, and one line per command.

> **Local and test networks only.** pgrollback accepts any password, has no TLS, and its HTTP API has no authentication.

To add it to your own Docker Compose stack, see the service definition in [doc/docker.md](doc/docker.md).

Without Docker: download the Linux or Windows binary from [Releases](https://github.com/asfixia/pgrollback/releases) and run `pgrollback [config.yaml]` (the Windows `.exe` adds a tray icon), or `go install github.com/asfixia/pgrollback/cmd/pgrollback@latest` (needs a C compiler). Settings: [doc/configuration.md](doc/configuration.md).

## Use it in your tests

Point the connection at port 5433 and set `application_name=pgrollback_<id>` **when connecting** (a later `SET application_name` does not move the connection). Connections with the same id share one sandbox. The user, password and database name sent by the client are ignored; pgrollback connects with its own `POSTGRES_*` settings.

| Client | Connection |
|---|---|
| URL (psql, psycopg, pgx, lib/pq, node-postgres, Ruby `pg`) | `postgresql://u:x@localhost:5433/db?application_name=pgrollback_<id>` |
| JDBC | `jdbc:postgresql://localhost:5433/db?ApplicationName=pgrollback_<id>` |
| PHP PDO | `pgsql:host=localhost;port=5433;dbname=db;application_name=pgrollback_<id>` |
| Environment (libpq, node-postgres) | `PGPORT=5433 PGAPPNAME=pgrollback_<id>` |

**Ending a sandbox.** In teardown, `POST /api/sessions/close?test_id=<id>` rolls back and ends one sandbox; `POST /api/sessions/rollback-all` ends all of them. On any connection of a sandbox, the SQL `pgrollback rollback` resets its data and keeps the connections open. All commands: [doc/api.md](doc/api.md).

**Browser E2E.** The browser talks to your app server, and only the app server talks to the database. Point the app at pgrollback:

- Without app changes, all app traffic shares one sandbox, which is still rolled back at the end (`POST /api/sessions/rollback-all`). Parallel tests then see each other's data, and their statements run one at a time.
- To isolate parallel tests, the test sends a header (e.g. `x-test-session: <id>`) and the app uses it as `application_name` for that request's connection: a few lines of dev/test-only middleware, like [`app/server.js`](examples/playwright-todo/app/server.js) in the example.

With Playwright, copy the example's fixture [`tests/pgrollback.ts`](examples/playwright-todo/tests/pgrollback.ts): it gives each test its own id, sends it as `x-test-session` on every browser request, and closes the sandbox when the test ends.

```ts
import { test, expect } from './pgrollback';   // instead of '@playwright/test'
test('adds a todo', async ({ page }) => { await page.goto('/'); /* ... */ });
```

pytest (one sandbox per test):

```python
import uuid, urllib.request, psycopg, pytest

@pytest.fixture
def db():
    sid = uuid.uuid4().hex
    with psycopg.connect(f"postgresql://u:x@localhost:5433/db?application_name=pgrollback_{sid}") as conn:
        yield conn
    urllib.request.urlopen(urllib.request.Request(f"http://localhost:5433/api/sessions/close?test_id={sid}", method="POST"))
```

Jest, Laravel / PHPUnit and GitHub Actions: [doc/recipes.md](doc/recipes.md). In CI, run migrations straight against Postgres (they must persist) and the tests through pgrollback.

## Limitations

Everything in a sandbox runs in one transaction, so:

- `now()` / `current_timestamp` stay fixed for the whole sandbox (use `clock_timestamp()` for a moving clock).
- Sequences (`serial`, identity) are not rolled back; ids keep growing.
- Row and table locks are held until the sandbox ends; two sandboxes writing the same rows wait for each other.
- Statements that cannot run in a transaction (`VACUUM`, `CREATE INDEX CONCURRENTLY`, `CREATE DATABASE`) fail.
- Not for production: nothing is ever committed.

More behaviour details and fixes: [doc/troubleshooting.md](doc/troubleshooting.md).

## GUI

![pgrollback GUI: the example's parallel test sandboxes grouped by test on the left, the queries of one Alice test sandbox on the right, including its INSERT](doc/gui.png)

Open `http://localhost:5433/` (same port as the proxy). It lists the sandboxes and every query with its timing, connection and `application_name`, and shows sandboxes waiting on a lock.
*Roll back sandbox* and *Roll back all* end sandboxes. *Settings* edits the config file, including the [sandbox groups](doc/configuration.md#sandbox-groups) that keep pgAdmin and DBeaver windows in one sandbox.

## More

- [doc/docker.md](doc/docker.md): the container image, Docker Compose service, config file and history volume
- [doc/configuration.md](doc/configuration.md): config file, environment variables, running as a service
- [doc/api.md](doc/api.md): sandbox naming, SQL commands, HTTP API
- [doc/recipes.md](doc/recipes.md): Jest, Laravel / PHPUnit, GitHub Actions
- [doc/troubleshooting.md](doc/troubleshooting.md): errors and behaviour inside a sandbox
- [CONTRIBUTING.md](CONTRIBUTING.md): building from source, running the tests

## License

Apache 2.0. See [LICENSE](LICENSE).
