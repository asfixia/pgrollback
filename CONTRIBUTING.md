# Contributing

Issues and pull requests are welcome. Keep changes small and add a test that fails without the fix.

## Build

Go 1.23+ with CGO enabled: the SQL parser ([pg_query_go](https://github.com/pganalyze/pg_query_go)) and the tray icon are C code. The build tag `notray` compiles the tray icon out; the binary then needs no display and stops on SIGINT/SIGTERM. The proxy listens on port 5433 by default (5432 is PostgreSQL's).

**Linux**

```bash
sudo apt-get install -y gcc
make build                     # -> bin/pgrollback, with -tags notray
# tray icon on a Linux desktop:
sudo apt-get install -y libayatana-appindicator3-dev && make build TAGS=
```

No Go on the host? `.github/scripts/ci-build-local.sh` (or `.ps1` on Windows) builds the Linux binary in a `golang` Docker container.

**Docker**

```bash
docker build -t pgrollback .   # or: make docker
```

The image listens on `0.0.0.0:5433` (proxy, GUI and HTTP API), takes the backend from `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, and an optional config file path as its first argument.

**Windows** (64-bit MinGW, e.g. MSYS2 `pacman -S mingw-w64-x86_64-gcc`, with `mingw64\bin` on `PATH`)

```powershell
$env:CGO_ENABLED = "1"; $env:CC = "x86_64-w64-mingw32-gcc"
$env:CGO_LDFLAGS = "-static"   # one self-contained .exe, no libwinpthread-1.dll beside it
go build -o bin\pgrollback.exe .\cmd\pgrollback
# tray only, no console window:
go build -ldflags "-H windowsgui" -o bin\pgrollback.exe .\cmd\pgrollback
```

`make build` sets `CGO_LDFLAGS=-static` on Windows by itself; `make build DYNAMIC=1` links faster but then needs the MinGW DLLs at run time.
`sorry, unimplemented: 64-bit mode not compiled in` means a 32-bit gcc is first on `PATH`.

## Test

| Suite | Command |
|---|---|
| Unit | `go test ./...` (Linux without the appindicator library: `-tags notray`) |
| Integration | `go test ./test/integration/... -tags=integration` (Linux: `-tags=integration,notray`) |

Tests that need PostgreSQL never use a server you have: each test package starts its own throwaway `postgres:16` container in `TestMain` (`testutil.StartTestPostgres`, Docker CLI, free local port), points the proxy at it and removes it at the end. `config/pgrollback.yaml` and the `POSTGRES_*`, `PGROLLBACK_*` and `PG*` variables are ignored there. Without Docker those tests skip and say why. CI runs the same way.

Run one test: `go test ./test/integration/... -tags=integration -run TestIsolationBetweenTestIDs -v`.

## Where things are

| Path | What |
|---|---|
| `cmd/pgrollback` | `main`: load config, start the server, tray icon |
| `internal/config` | Config file, defaults, environment overrides |
| `internal/proxy` | Wire protocol, sessions (one backend transaction per sandbox), `BEGIN`/`COMMIT` → savepoint rewriting, `pgrollback …` commands |
| `internal/proxy/gui` | Web GUI and HTTP API (same port as the proxy) |
| `pkg/sql` | Statement classification on top of pg_query |
| `test/integration` | End-to-end tests against a real PostgreSQL |

## Releases

Pushing a tag runs [CI](.github/workflows/ci.yml). It tests, builds `pgrollback-<tag>-linux-amd64` and `pgrollback-<tag>-windows-amd64.exe`, and publishes them with a sample `pgrollback.yaml` as a GitHub release. The Linux binary is built with `-tags notray`. It also pushes the Docker image to `ghcr.io/asfixia/pgrollback` as `<tag>` and `latest`.
