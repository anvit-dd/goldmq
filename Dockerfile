FROM golang:1.25-alpine AS build

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN go build -o goldmq ./cmd/goldmq-broker

FROM alpine:3.20.1 AS prod
WORKDIR /app
COPY --from=build /app/goldmq /app/goldmq
EXPOSE 1883 8080 8883
CMD ["./goldmq"]
