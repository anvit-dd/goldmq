# GoldMQ

Light, durable MQTT 3.1.1 broker/client implementation in Go.

## Run Broker

```bash
go run ./cmd/goldmq-broker
```

- MQTT: `127.0.0.1:1883`
- Dashboard: `http://127.0.0.1:8080/dashboard`
- Optional BadgerDB persistence:

```bash
go run ./cmd/goldmq-broker -data ./data/goldmq
```

## Publish And Subscribe

```bash
go run ./cmd/goldmq-sub -filter 'sensors/#' -qos 1
go run ./cmd/goldmq-pub -topic sensors/kitchen/temp -message 24.5 -qos 1
```

## Features

- MQTT 3.1.1 control packets: connect, publish, subscribe, unsubscribe, ping, disconnect, QoS ack flows.
- QoS 0, QoS 1, QoS 2 state scaffolding and durable inflight storage.
- Trie topic registry with `+` and `#` wildcard matching.
- Retained messages with retained QoS.
- Last Will and Testament on unexpected disconnect.
- Persistent sessions, offline queue, BadgerDB store.
- TLS listener, bcrypt username/password auth, ACL hooks.
- Go client library and CLI tools.
- Go-served operator dashboard with live broker events.

## Benchmark

```bash
go run ./cmd/goldmq-bench -clients 100 -messages 100 -qos 0
```
