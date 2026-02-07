# Build stage
FROM golang:1.22-alpine AS builder

WORKDIR /app

# Copy go mod files
COPY go.mod go.sum* ./
RUN go mod download

# Copy source code
COPY . .

# Build the binary
RUN CGO_ENABLED=0 GOOS=linux go build -o /raft-kv ./cmd/raft-kv

# Runtime stage
FROM alpine:3.19

RUN apk --no-cache add ca-certificates

WORKDIR /app

COPY --from=builder /raft-kv /app/raft-kv

# Create data directory
RUN mkdir -p /data

EXPOSE 7000 8000

ENTRYPOINT ["/app/raft-kv"]
