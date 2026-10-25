# Stage 1: Build the statically linked Linux binary
FROM golang:alpine AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /amg-bin ./cmd/amg

# Stage 2: Minimal unprivileged runtime image
FROM alpine:3.21

RUN apk add --no-cache ca-certificates tzdata

# Create unprivileged amg user and group
RUN addgroup -S -g 1000 amg && adduser -S -u 1000 -G amg -h /var/lib/amg amg

# Directory layout:
#   Data:   /var/lib/amg
#   Config: /etc/amg
#   Cache:  /var/cache/amg
#   Web:    /opt/amg/web
RUN mkdir -p /var/lib/amg /etc/amg /var/cache/amg /opt/amg/web \
    && chown -R amg:amg /var/lib/amg /var/cache/amg

COPY --from=builder /amg-bin /usr/local/bin/amg
COPY web/ /opt/amg/web/
COPY config/amg.json /etc/amg/amg.json

USER amg
WORKDIR /var/lib/amg

EXPOSE 17890

VOLUME ["/var/lib/amg", "/etc/amg"]

HEALTHCHECK --interval=15s --timeout=5s --start-period=5s --retries=3 \
  CMD wget -q -O - http://127.0.0.1:17890/health || exit 1

ENTRYPOINT ["/usr/local/bin/amg"]
CMD ["serve", "--data-dir", "/var/lib/amg", "--config", "/etc/amg/amg.json", "--web-dir", "/opt/amg/web", "--listen", "127.0.0.1:17890"]
