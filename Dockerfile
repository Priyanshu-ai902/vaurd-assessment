# Stage 1: Build the Go binaries
FROM golang:1.22-alpine AS builder

WORKDIR /app

# Copy dependency manifests and download Go modules
COPY go.mod go.sum ./
RUN go mod download

# Copy source code and build
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /app/backend ./cmd/backend
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /app/generator ./cmd/generator

# Stage 2: Runtime image for the Backend Service
FROM alpine:3.19 AS backend
WORKDIR /app
COPY --from=builder /app/backend .
EXPOSE 8080
ENTRYPOINT ["./backend"]

# Stage 3: Runtime image for the Event Generator
FROM alpine:3.19 AS generator
WORKDIR /app
COPY --from=builder /app/generator .
ENTRYPOINT ["./generator"]
