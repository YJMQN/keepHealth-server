FROM golang:1.21-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/server ./cmd/server

FROM alpine:3.19
RUN adduser -D -u 10001 kangban
WORKDIR /app
COPY --from=builder /out/server ./server
USER kangban
EXPOSE 8081
ENV PORT=:8081 DATA_DIR=/app/data
VOLUME ["/app/data"]
ENTRYPOINT ["./server"]
