# STAGE 1: Build the Go application
FROM golang:1.26-alpine AS builder
WORKDIR /workspace

# 1. Copy the module files first for Docker layer caching
COPY shared/go.mod shared/go.sum* ./shared/
COPY media-service/go.mod media-service/go.sum* ./media-service/

# 2. Download dependencies
WORKDIR /workspace/media-service
RUN go mod download

# 3. Copy the actual source code
WORKDIR /workspace
COPY shared/ ./shared/
COPY media-service/ ./media-service/

# $. Compile the binary
WORKDIR /workspace/media-service
RUN go build -o media-server .

# STAGE 2: The Production Image
FROM alpine:latest
WORKDIR /root/

# Pull the compiled binary from Stage 1
COPY --from=builder /workspace/media-service/media-server .

# gRPC Port
EXPOSE 50051
CMD ["./media-server"]