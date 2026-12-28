# syntax=docker/dockerfile:1.7

FROM golang:1.24.2-alpine3.21 AS builder

ARG GOPROXY=https://proxy.golang.org,direct
ARG GOSUMDB=sum.golang.org
ARG APP_VERSION=v2.2.1
ARG GIT_COMMIT=dev
ARG BUILD_TIME=unknown

ENV GOPROXY=${GOPROXY} \
    GOSUMDB=${GOSUMDB} \
    CGO_ENABLED=0 \
    GOOS=linux

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download && go mod verify

COPY cmd ./cmd
COPY internal ./internal

RUN CGO_ENABLED=0 go build -mod=readonly -trimpath -ldflags "-s -w -X iot-hub/internal/version.Version=${APP_VERSION} -X iot-hub/internal/version.GitCommit=${GIT_COMMIT} -X iot-hub/internal/version.BuildTime=${BUILD_TIME}" -o /out/iot-hub ./cmd/iot-hub

FROM alpine:3.21.3

LABEL org.opencontainers.image.title="iot-hub" \
      org.opencontainers.image.version="v2.2.1" \
      org.opencontainers.image.description="IoT-Hub v2.2.1 Decoupled Multi-Protocol Acquisition & Forwarding Hub (Storage-as-a-Sink)"

ENV IOT_STORAGE_MODE=decoupled \
    IOT_OUTBOX_DELIVERED_RETENTION=24h \
    IOT_OUTBOX_CLEANUP_INTERVAL=5m

RUN apk add --no-cache ca-certificates tzdata \
    && cp /usr/share/zoneinfo/Asia/Shanghai /etc/localtime \
    && echo "Asia/Shanghai" > /etc/timezone \
    && addgroup -g 10001 -S iothub \
    && adduser -u 10001 -S -G iothub -h /app iothub \
    && mkdir -p /app/certs /app/data /app/spool \
    && chown -R iothub:iothub /app

WORKDIR /app
COPY --from=builder /out/iot-hub /app/iot-hub

USER iothub

EXPOSE 1883 8883 8083 8088 8090 8443 9001 9002/udp 6207 2101

HEALTHCHECK --interval=10s --timeout=5s --start-period=10s --retries=6 \
  CMD ["/app/iot-hub", "--healthcheck"]

ENTRYPOINT ["/app/iot-hub"]
