FROM golang:1.22-alpine AS builder

WORKDIR /src
COPY go.mod ./
COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -o /out/gokv-server ./cmd/server
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/gokv-client ./cmd/client

FROM alpine:3.20

RUN apk add --no-cache ca-certificates
WORKDIR /app

COPY --from=builder /out/gokv-server /usr/local/bin/gokv-server
COPY --from=builder /out/gokv-client /usr/local/bin/gokv-client
COPY config/config.json /app/config.json

VOLUME ["/data"]
EXPOSE 6379 7000

ENTRYPOINT ["gokv-server"]
CMD ["-addr", ":6379", "-raft-addr", ":7000", "-data-dir", "/data"]
