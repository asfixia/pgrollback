# Troubleshooting

## Setup

| Symptom | Cause / fix |
|---|---|
| `config file not found: --config` | There is no `--config` flag. Pass the path as the first argument: `pgrollback my.yaml`. |
| `failed to listen on localhost:5433` | Something already uses that port. Set `PGROLLBACK_LISTEN_PORT`. |
| `unrecognized configuration parameter "idle_session_timeout"` | The server is PostgreSQL 13 or older; pgrollback needs 14+. |
| Client insists on SSL (`sslmode=require`) | pgrollback has no TLS. Use `sslmode=disable` or `prefer`. |
| The container cannot reach Postgres on the host | Use `--add-host=host.docker.internal:host-gateway -e POSTGRES_HOST=host.docker.internal`. On Linux, Postgres must also accept connections from the Docker bridge (`listen_addresses`, `pg_hba.conf`). Or run with `--network host` and `POSTGRES_HOST=localhost`. |
| Queries land in sandbox `default`, `psql` or a driver name | `application_name` was not set when connecting (empty means `default`; psql sends `psql`), or the framework sets it with `SET` after connecting. See [which sandbox a connection uses](api.md#which-sandbox-a-connection-uses). |

## E2E and parallel tests

| Symptom | Cause / fix |
|---|---|
| The app does not see rows the test inserted, or the other way round | They are in different sandboxes. The test's own connection must use the same id as the header it sends to the app. |
| Test data is still in the database after the run | Something wrote straight to Postgres, not through pgrollback: a queue worker, a cron job, a second database connection in the app, migrations in test setup. Point it at port 5433 too. |
| `POST /api/sessions/close` returns `404` | The sandbox never existed (nothing connected with that id) or is already closed. Safe to ignore in teardown. |
| Requests to other origins fail CORS after adding the test header | Playwright's `setExtraHTTPHeaders` adds the header to every request, which triggers CORS preflights on third-party origins. Add it only to requests for your app (e.g. with `page.route`). |

## Inside a sandbox

A sandbox is one transaction on one backend connection, which explains all of these:

| Symptom | Cause / fix |
|---|---|
| `cannot run inside a transaction block` (`VACUUM`, `CREATE INDEX CONCURRENTLY`, `CREATE DATABASE`, `ALTER SYSTEM`) | Postgres refuses these inside a transaction. Run them straight against Postgres. |
| `now()` / `current_timestamp` return the same value in every query | They return the transaction start time. Use `clock_timestamp()` for a moving clock. |
| Ids keep growing after a rollback | Sequences (`serial`, identity) are not transactional in Postgres. Do not assert on exact ids. |
| A test hangs; the GUI shows *waiting on lock* | Another sandbox holds a lock on the same rows or table until it ends. End it (`POST /api/sessions/close`) or avoid writing the same rows from parallel tests. |
| `only one transaction could start a transaction at a time on our pgrollback` | Another connection of the same sandbox kept its `BEGIN` open for longer than `proxy.begin_wait` (30 s; a second `BEGIN` waits that long for its turn). Give them separate sandboxes, or let only one open a transaction at a time. |
| Queries from several connections of one sandbox wait for each other | They share one backend connection, so they run one after another. Use one sandbox per parallel test. |
