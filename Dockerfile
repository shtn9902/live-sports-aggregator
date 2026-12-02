# syntax=docker/dockerfile:1

FROM golang:1.22-alpine AS builder

WORKDIR /src

COPY go.mod go.sum* ./
RUN go mod download || true

COPY . .
RUN go mod tidy && \
    CGO_ENABLED=0 GOOS=linux go build -o /out/aggregator ./cmd/aggregator && \
    CGO_ENABLED=0 GOOS=linux go build -o /out/provider-a ./cmd/provider-a && \
    CGO_ENABLED=0 GOOS=linux go build -o /out/provider-b ./cmd/provider-b

FROM alpine:3.20

RUN apk add --no-cache ca-certificates wget

COPY --from=builder /out/aggregator /usr/local/bin/aggregator
COPY --from=builder /out/provider-a /usr/local/bin/provider-a
COPY --from=builder /out/provider-b /usr/local/bin/provider-b

EXPOSE 8080 8082

ENTRYPOINT ["/usr/local/bin/aggregator"]
