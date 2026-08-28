# syntax=docker/dockerfile:1.7
FROM golang:1.23-bookworm AS build

WORKDIR /src
COPY go.mod go.sum ./
ARG GOPROXY=https://proxy.golang.org,direct
RUN GOPROXY="$GOPROXY" go mod download
COPY cmd ./cmd
COPY internal ./internal

ARG COMMAND=bookshelf-api
RUN case "$COMMAND" in \
      bookshelf-api|outbox-relay|bookshelf-migrate) ;; \
      *) echo "unsupported command: $COMMAND" >&2; exit 1 ;; \
    esac \
    && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w -buildid=" -o /out/bookshelf ./cmd/$COMMAND

FROM alpine:3.20
RUN apk add --no-cache ca-certificates wget
COPY --from=build /out/bookshelf /usr/local/bin/bookshelf
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/bookshelf"]
