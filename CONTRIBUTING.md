# Contributing

Issues and pull requests are welcome. Keep changes small and add a test that fails without the fix.

## Build

Go 1.23+ with CGO enabled: the SQL parser ([pg_query_go](https://github.com/pganalyze/pg_query_go)) and the tray icon are C code.

**Linux**

```bash
sudo apt-get install -y gcc libayatana-appindicator3-dev
make build                     # -> bin/pgrollback
```

No Go on the host? `.github/scripts/ci-build-local.sh` (or `.ps1` on Windows) builds the Linux binary in a `golang` Docker container.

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

| Suite | Command | Needs PostgreSQL |
|---|---|---|
| Unit | `go test ./...` | No (a few tests in `tests/unit/proxy` skip without one) |
| Integration | `go test ./test/integration/... -tags=integration` | Yes, 14+ |

The integration tests start their own proxy in `TestMain`. They read the config from `PGROLLBACK_CONFIG`, or from `config/pgrollback.yaml` if that is unset. The file is git-ignored; the *Create config file for CI* step in [`.github/workflows/ci.yml`](.github/workflows/ci.yml) shows a working one. The `test` block of that file (`schema`, timeouts) is read only by the tests. `PGROLLBACK_USE_EXTERNAL_SERVER=1` makes them use a proxy you already started (handy with a debugger attached).

Run one test: `go test ./test/integration/... -tags=integration -run TestIsolationBetweenTestIDs -v`.

A throwaway server for the integration tests:

```bash
docker run --rm -d --name pgrollback-it -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:16
```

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

Pushing a tag runs [CI](.github/workflows/ci.yml). It tests, builds `pgrollback-<tag>-linux-amd64` and `pgrollback-<tag>-windows-amd64.exe`, and publishes them with a sample `pgrollback.yaml` as a GitHub release.
