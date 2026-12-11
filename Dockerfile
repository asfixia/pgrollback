# CGO (pg_query_go) links against glibc, so both stages are Debian bookworm.
FROM golang:1.23-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY third_party ./third_party
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
COPY pkg ./pkg
RUN CGO_ENABLED=1 go build -tags notray -trimpath -ldflags "-s -w" -o /out/pgrollback ./cmd/pgrollback

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /out/pgrollback /usr/local/bin/pgrollback
ENV PGROLLBACK_LISTEN_HOST=0.0.0.0
EXPOSE 5433
ENTRYPOINT ["/usr/local/bin/pgrollback"]
