FROM golang:1.26-alpine3.23 AS build
RUN apk add --no-cache build-base
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download && go mod verify
COPY *.go ./
RUN go test -trimpath ./... && go build -trimpath -ldflags="-s -w" -o /app .

FROM alpine:3.23
RUN apk add --no-cache ca-certificates tzdata postgresql18-client zstd && \
    adduser -D -u 10001 backupmgr && mkdir -p /data && chown backupmgr /data
COPY --from=build /app /usr/local/bin/db-backup-manager
USER backupmgr
WORKDIR /data
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=4s --retries=4 CMD wget -q -O- http://127.0.0.1:8080/healthz || exit 1
ENTRYPOINT ["/usr/local/bin/db-backup-manager"]
