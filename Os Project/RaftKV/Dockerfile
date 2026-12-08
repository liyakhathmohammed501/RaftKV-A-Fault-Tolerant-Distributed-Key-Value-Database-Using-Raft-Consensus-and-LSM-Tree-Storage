ARG GO_VERSION=1.27.4
FROM golang:${GO_VERSION}-alpine AS builder

WORKDIR /app

COPY go.mod ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /raftkv ./cmd/server

FROM alpine:3.22

WORKDIR /app

COPY --from=builder /raftkv /raftkv
COPY config/nodes.docker.json /app/config/nodes.docker.json

EXPOSE 8001 8002 8003 9001 9002 9003

ENTRYPOINT ["/raftkv"]
