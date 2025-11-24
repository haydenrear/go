FROM localhost:5005/go-base:latest as builder

WORKDIR /build

# Copy go mod files
COPY go.mod ./

# Copy source code
COPY main.go .
COPY internal ./internal
COPY inject ./inject
COPY app ./app

# Download dependencies
RUN go install github.com/google/wire/cmd/wire@latest
RUN go mod download
RUN go mod tidy
RUN $GOPATH/bin/wire ./...

# Build the binary
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build \
    -trimpath \
    -ldflags="-s -w" \
    -o orchestrator .

# Final stage
FROM alpine:3.18

LABEL org.opencontainers.image.title="go-orchestrator"
LABEL org.opencontainers.image.description="Go service that persists Kafka index events to PostgreSQL"
LABEL org.opencontainers.image.source="go/orchestrator/src/main/docker/Dockerfile"

# Install runtime dependencies
RUN apk add --no-cache ca-certificates postgresql-client

# Create non-root user
RUN addgroup -S appuser && adduser -S appuser -G appuser

WORKDIR /home/appuser

# Copy binary from builder
COPY --from=builder --chown=appuser:appuser /build/orchestrator /home/appuser/orchestrator

USER appuser

# Default environment variables (can be overridden)
ENV DATABASE_URL="user=postgres password=postgres dbname=commit_diff_context host=localhost port=5432 sslmode=disable"
ENV KAFKA_BROKERS="localhost:9092"
ENV KAFKA_TOPIC="index-event"

ENTRYPOINT ["/home/appuser/orchestrator"]
