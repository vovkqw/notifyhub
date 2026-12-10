# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS build

ARG VERSION=dev
WORKDIR /src

ENV CGO_ENABLED=0

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN go build -trimpath -ldflags "-s -w -X github.com/vovkqw/notifyhub/internal/version.Version=${VERSION}" -o /out/api ./cmd/api \
    && go build -trimpath -ldflags "-s -w -X github.com/vovkqw/notifyhub/internal/version.Version=${VERSION}" -o /out/outbox ./cmd/outbox \
    && go build -trimpath -ldflags "-s -w -X github.com/vovkqw/notifyhub/internal/version.Version=${VERSION}" -o /out/worker ./cmd/worker \
    && go build -trimpath -ldflags "-s -w -X github.com/vovkqw/notifyhub/internal/version.Version=${VERSION}" -o /out/migrate ./cmd/migrate \
    && go build -trimpath -ldflags "-s -w -X github.com/vovkqw/notifyhub/internal/version.Version=${VERSION}" -o /out/replay ./cmd/replay

FROM gcr.io/distroless/static-debian12:nonroot AS api
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/api /api
ENTRYPOINT ["/api"]

FROM gcr.io/distroless/static-debian12:nonroot AS outbox
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/outbox /outbox
ENTRYPOINT ["/outbox"]

FROM gcr.io/distroless/static-debian12:nonroot AS worker
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/worker /worker
ENTRYPOINT ["/worker"]

FROM gcr.io/distroless/static-debian12:nonroot AS migrate
COPY --from=build /out/migrate /migrate
ENTRYPOINT ["/migrate"]

FROM gcr.io/distroless/static-debian12:nonroot AS replay
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/replay /replay
ENTRYPOINT ["/replay"]
