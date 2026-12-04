FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY *.go ./
RUN CGO_ENABLED=0 go build -o /inventory .

FROM alpine:3.20
COPY --from=build /inventory /inventory
EXPOSE 8081
ENTRYPOINT ["/inventory"]
