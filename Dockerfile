FROM golang:1.25-alpine AS builder

WORKDIR /src
RUN apk add --no-cache git ca-certificates

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /worker .

FROM alpine:3.20

RUN apk add --no-cache ca-certificates tzdata && \
    mkdir -p /app/sessions

WORKDIR /app
COPY --from=builder /worker /app/worker

ENV PORT=8080
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD wget -qO- "http://127.0.0.1:${PORT}/ping" || exit 1

CMD ["/app/worker"]
