# Sandboxes, SQL commands and HTTP API

## Which sandbox a connection uses

pgrollback reads `application_name` from the connection's startup message:

| `application_name` | Sandbox |
|---|---|
| `pgrollback_<id>` or `pgrollback-<id>` | `<id>` |
| empty or `default` | `default` |
| matches an enabled [sandbox group](configuration.md#sandbox-groups) | the group's name |
| anything else | the value as-is (e.g. `psql`) |

It must be set when connecting; `SET application_name` later does not move the connection. Use letters, digits, `_` and `-` in ids, since they also go into URLs.

The first connection with an id creates the sandbox: one backend connection to Postgres with one open transaction. Later connections with the same id, including reconnects, share it. A sandbox outlives its client connections until it is ended.

## What Postgres receives

See [How it works](../README.md#how-it-works) for what pgrollback runs on Postgres for each client command.

## SQL commands

Send them as plain statements on any connection of the sandbox (e.g. `db.query('pgrollback rollback')`).

| Command | Effect |
|---|---|
| `pgrollback rollback` | Roll back everything in this sandbox and start a fresh transaction. Connections stay open. |
| `pgrollback disconnect` | End the sandbox when this connection closes. |
| `pgrollback status` | One row: `test_id`, `active`, `level`, `created_at`. |
| `pgrollback list` | The same columns, one row per sandbox. |
| `pgrollback cleanup` | End sandboxes idle for longer than `proxy.timeout`; returns how many (`cleaned`). |
| `pgrollback begin` | Create the sandbox now if it does not exist yet. |

## HTTP API

Served on the proxy port (`http://localhost:5433` by default). No authentication.

| Request | Effect |
|---|---|
| `POST /api/sessions/close?test_id=<id>` (or JSON body `{"test_id":"<id>"}`) | Roll back and end one sandbox. `200 OK`, or `404` if no such sandbox exists. |
| `POST /api/sessions/rollback-all` | Roll back and end every sandbox. Returns `{"destroyed": n}`. |
| `GET /api/sessions` | Sandboxes with their recent queries (JSON). |
| `GET /api/history?session=<id>&since_seq=<n>&limit=<n>` | Query history, oldest first, at most 5000 per page. Returns `entries`, `last_seq`, `more` (ask again with `since_seq` = last entry's `seq`) and `truncated` (older entries were already dropped from memory). Without `session`, all sandboxes. |

Restarting pgrollback also rolls back every sandbox. Nothing is committed in any case.

### Internal endpoints

Used by the GUI and the tray icon; they may change without notice.

| Request | Used for |
|---|---|
| `GET /api/sessions/stream` | Server-Sent Events feed of sandboxes and queries. |
| `POST /api/sessions/clear-history?test_id=<id>` | Clear one sandbox's query history. |
| `POST /api/sessions/disconnect-all` | Same as `rollback-all`. |
| `GET /api/config`, `POST /api/config/save` | The *Settings* dialog; saving writes the config file. |
