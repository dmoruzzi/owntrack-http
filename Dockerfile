FROM golang:1.26-alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o app

FROM scratch

COPY --from=builder /app/app /app/app
COPY --from=docker.io/busybox:stable /bin/wget /bin/wget

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD /bin/wget -q -O /dev/null http://localhost:8000/health || exit 1

ENTRYPOINT ["/app/app"]
