FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/waiting-room . && \
    CGO_ENABLED=0 go build -o /out/stubinventory ./cmd/stubinventory && \
    CGO_ENABLED=0 go build -o /out/loadgen ./cmd/loadgen

FROM alpine:3.21
RUN apk add --no-cache ca-certificates
COPY --from=build /out/ /usr/local/bin/
EXPOSE 8090
ENTRYPOINT ["/usr/local/bin/waiting-room"]
