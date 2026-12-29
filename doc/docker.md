# Running pgrollback in a container

The image is `ghcr.io/asfixia/pgrollback`. Every release tag is published (e.g. `1.0.2`), plus `latest`. It is built from the [Dockerfile](../Dockerfile) at the repository root.

| | |
|---|---|
| Port | `5433`: PostgreSQL protocol, GUI and HTTP API on the same port |
| Listens on | every interface of the container (the image sets `PGROLLBACK_LISTEN_HOST=0.0.0.0`) |
| Settings | environment variables; see the [keys table](configuration.md#keys) |
| User | `nonroot` (uid 65532), distroless base: no shell, `curl` or package manager inside |

## Docker Compose

Add a `pgrollback` service next to your database. Your app and your tests connect to pgrollback instead of the database:

```yaml
services:
  db:
    image: postgres:16
    environment:
      POSTGRES_PASSWORD: postgres
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres"]
      interval: 2s
      retries: 30

  pgrollback:
    image: ghcr.io/asfixia/pgrollback:1.0.2   # or :latest
    environment:
      POSTGRES_HOST: db            # the service name of the real database
      POSTGRES_DB: postgres
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
    ports: ["5433:5433"]           # tests on the host and the GUI: localhost:5433
    depends_on:
      db: { condition: service_healthy }
    restart: unless-stopped
```

- Inside the Compose network, connect to `pgrollback:5433`, e.g. `postgresql://u:x@pgrollback:5433/postgres?application_name=pgrollback_<id>`. From the host, use `localhost:5433`.
- Run migrations and seeds against `db:5432` directly; through pgrollback they would be rolled back.
- The image has no shell for a `healthcheck`. To wait until pgrollback is up, poll `http://localhost:5433/api/sessions` from the host, or give your app a health check that runs a query through pgrollback, as in the example below.

A complete stack (Postgres with seed data, pgrollback, a Node app and Playwright tests): [examples/playwright-todo/docker-compose.yml](../examples/playwright-todo/docker-compose.yml).

## docker run

With Postgres on the host:

```bash
docker run -d --name pgrollback -p 5433:5433 --add-host=host.docker.internal:host-gateway \
  -e POSTGRES_HOST=host.docker.internal -e POSTGRES_PASSWORD=postgres \
  --restart unless-stopped ghcr.io/asfixia/pgrollback
```

If the container cannot reach Postgres, see [troubleshooting](troubleshooting.md).

## Config file

Environment variables are usually enough. To use a YAML file, mount it and pass its path as the command:

```yaml
  pgrollback:
    image: ghcr.io/asfixia/pgrollback
    command: ["/pgrollback.yaml"]
    volumes:
      - ./pgrollback.yaml:/pgrollback.yaml   # without :ro, so the GUI Settings dialog can save it
```

With `docker run`: `-v "$PWD/pgrollback.yaml:/pgrollback.yaml" ghcr.io/asfixia/pgrollback /pgrollback.yaml`.

Environment variables still override the file, including the image's `PGROLLBACK_LISTEN_HOST=0.0.0.0`.

## Keeping the query history

By default the query history is kept only in memory. To also write it to a file that outlives the container, put the file on a volume. The container user can write to `/home/nonroot`:

```yaml
    environment:
      PGROLLBACK_HISTORY_FILE: /home/nonroot/history.jsonl
    volumes:
      - pgrollback-data:/home/nonroot

volumes:
  pgrollback-data:
```

## Building the image yourself

```bash
docker build -t pgrollback .
```
