# Configuration

Settings are applied in this order, last wins: built-in defaults, then the YAML file, then environment variables (only non-empty ones).

The YAML file is the **first argument**: `pgrollback my.yaml` (there is no `--config` flag). With no argument, pgrollback reads `pgrollback.yaml` next to the executable, and runs on defaults if that file does not exist. A path given as argument that does not exist is an error.

With Docker, environment variables are usually enough. To use a file, mount it and pass its path:

```bash
docker run -d -p 5433:5433 -v "$PWD/pgrollback.yaml:/pgrollback.yaml" ghcr.io/asfixia/pgrollback /pgrollback.yaml
```

Inside the Docker image pgrollback listens on all interfaces of the container, on port 5433.

## Example

```yaml
postgres:            # the real server; only pgrollback connects to it
  host: localhost
  port: 5432
  database: app
  user: postgres
  password: postgres
proxy:               # where tests and apps connect (PostgreSQL protocol and GUI on the same port)
  listen_host: localhost
  listen_port: 5433
```

## Keys

| YAML key | Environment variable | Default | Notes |
|---|---|---|---|
| `postgres.host` | `POSTGRES_HOST` | `localhost` | |
| `postgres.port` | `POSTGRES_PORT` | `5432` | |
| `postgres.database` | `POSTGRES_DB` | `postgres` | Every sandbox uses this database; the client's database name is ignored. For two databases, run two proxies. |
| `postgres.user` | `POSTGRES_USER` | `postgres` | The client's user and password are ignored. |
| `postgres.password` | `POSTGRES_PASSWORD` | *(empty)* | |
| `postgres.session_timeout` | `POSTGRES_SESSION_TIMEOUT` | `24h` | `idle_in_transaction_session_timeout` of each backend connection. |
| `proxy.listen_host` | `PGROLLBACK_LISTEN_HOST` | `localhost` | A host name binds every address it resolves to (`localhost`: `127.0.0.1` and `::1`). |
| `proxy.listen_port` | `PGROLLBACK_LISTEN_PORT` | `5433` | |
| `proxy.timeout` | `PGROLLBACK_TIMEOUT` | `1h` | Idle time after which `pgrollback cleanup` ends a sandbox. |
| `proxy.keepalive_interval` | `PGROLLBACK_KEEPALIVE_INTERVAL` | `60s` | Pings each backend connection; keep it below `session_timeout`. |
| `proxy.begin_wait` | `PGROLLBACK_BEGIN_WAIT` | `30s` | How long a `BEGIN` waits while another connection of the same sandbox has a transaction open; then it fails. `0s` fails at once. |
| `proxy.language` | `PGROLLBACK_LANGUAGE` | `en` | Language of the errors pgrollback itself sends: `en` or `pt`. Errors from Postgres pass through unchanged. |
| `logging.level` | `PGROLLBACK_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error`. |
| `logging.file` | `PGROLLBACK_LOG_FILE` | *(stderr)* | |
| `logging.max_size_mb` / `logging.max_files` | | `50` / `10` | Rotation of the log file and of `history.file`. |
| `history.ring_size` | | `20000` | Queries kept in memory for the GUI and `/api/history`. |
| `history.file` | `PGROLLBACK_HISTORY_FILE` | *(none)* | One JSON line per finished query. |
| `history.shared_sessions` | `PGROLLBACK_SHARED_SESSIONS` | `[default]` | Sandboxes used by people rather than tests; the GUI lists them apart. The variable is comma-separated. |
| `sandbox_groups` | | see below | |

Durations use Go syntax: `900s`, `15m`, `24h`. Source of truth: [`internal/config/config.go`](../internal/config/config.go).

## Sandbox groups

pgAdmin and DBeaver open one connection per window, each with a different `application_name`. As separate sandboxes they would not see each other's changes and would wait on each other's locks. A group sends every connection whose `application_name` matches a Go regular expression to one sandbox.

Built-in groups: `pgadmin` (on), `dbeaver` (on), `datagrip` (off). A file only switches a built-in on or off by name; your own rules are tried first, and the first enabled match wins. `pgrollback_<id>`, `default` and an empty `application_name` are never grouped.

```yaml
sandbox_groups:
  - { name: datagrip, builtin: true, enabled: true }
  - { name: scripts, pattern: '^etl-', enabled: true }
```

The GUI *Settings* dialog edits the same file.

## Running as a service

- **Docker:** add `--restart unless-stopped` to `docker run`.
- **Linux:** the binary needs no display. A systemd unit:

  ```ini
  # /etc/systemd/system/pgrollback.service
  [Service]
  ExecStart=/usr/local/bin/pgrollback /etc/pgrollback.yaml
  Restart=on-failure

  [Install]
  WantedBy=multi-user.target
  ```

- **Windows:** the `.exe` runs in a console window with a tray icon to open the GUI, roll back all sandboxes or quit. To start it at logon, put a shortcut in `shell:startup`.
