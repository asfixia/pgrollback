.PHONY: build test test-unit test-integration run clean docker

# When building for Windows (host GOOS), default to static MinGW CGO so the
# binary does not need libwinpthread-1.dll beside the exe. Faster dev links:
#   make build DYNAMIC=1
# Elsewhere the tray icon is compiled out (TAGS=notray): no display or
# libayatana-appindicator needed. Keep it on Linux desktops with: make build TAGS=
GOOS := $(shell go env GOOS)
ifeq ($(GOOS),windows)
ifeq ($(DYNAMIC),1)
WINDOWS_CGO_PREFIX :=
else
WINDOWS_CGO_PREFIX := CGO_LDFLAGS=-static
endif
else
WINDOWS_CGO_PREFIX :=
TAGS ?= notray
endif

build:
	$(WINDOWS_CGO_PREFIX) go build -tags "$(TAGS)" -o bin/pgrollback ./cmd/pgrollback

test: test-unit test-integration

test-unit:
	$(WINDOWS_CGO_PREFIX) go test -tags "$(TAGS)" -v ./pkg/... ./internal/...

test-integration:
	$(WINDOWS_CGO_PREFIX) go test -v ./test/integration/... -tags "integration $(TAGS)"

run: build
	./bin/pgrollback

docker:
	docker build -t pgrollback .

clean:
	rm -rf bin/
