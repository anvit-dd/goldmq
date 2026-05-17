# GoldMQ Major Project Report

## Title

GoldMQ: A Lightweight MQTT 3.1.1 Broker and Client Implementation in Go

## Abstract

GoldMQ is a lightweight message broker and client toolkit implementing the MQTT 3.1.1 protocol in Go. The project focuses on publish-subscribe communication for IoT-style systems, supporting topic-based routing, wildcard subscriptions, retained messages, persistent sessions, QoS flows, offline queues, authentication hooks, ACL checks, TLS listener support, BadgerDB-backed persistence, command-line tools, benchmarking utilities, and an operator dashboard.

The system demonstrates how an MQTT broker accepts client connections, validates protocol packets, manages sessions, routes publications to matching subscribers, stores retained and offline messages, and exposes operational visibility through metrics and live events. The project also includes a focused MQTT 3.1.1 conformance test suite that documents covered behavior and remaining validation gaps.

## Problem Statement

Many IoT and distributed systems need low-overhead communication between publishers and subscribers. MQTT is widely used for this purpose because it supports lightweight clients, low-bandwidth networks, topic-based message routing, and multiple delivery guarantees. The goal of this project is to build a compact MQTT 3.1.1 broker from first principles to understand protocol internals, message delivery semantics, session management, and broker observability.

## Objectives

- Implement core MQTT 3.1.1 broker behavior in Go.
- Support MQTT clients using TCP and optional TLS listeners.
- Provide publish-subscribe routing with topic filters and MQTT wildcards.
- Implement QoS 0, QoS 1, and QoS 2 state handling.
- Support retained messages, persistent sessions, and offline queues.
- Add optional BadgerDB persistence for durable broker state.
- Provide CLI tools for broker, publisher, subscriber, and benchmark workflows.
- Add authentication and ACL extension points.
- Provide a web dashboard for live broker monitoring.
- Create automated tests for protocol parsing, topic matching, and conformance-critical behavior.

## Scope

GoldMQ targets MQTT 3.1.1 core broker behavior. It is suitable as an educational and experimental broker implementation, and as a base for further protocol-compliance work.

Included scope:

- MQTT TCP broker.
- MQTT packet parsing and encoding for core control packets.
- Client session lifecycle.
- Publish-subscribe topic routing.
- QoS 0, QoS 1, and QoS 2 broker flows.
- Retained message storage.
- Persistent sessions and offline queues.
- BadgerDB persistence.
- TLS listener configuration.
- Username/password authentication using bcrypt hashes.
- ACL-based publish/subscribe authorization.
- CLI publisher, subscriber, broker, and benchmark commands.
- Operator dashboard with stats, connected clients, retained messages, topics, and live events.

Out of scope or future scope:

- Full external MQTT certification.
- MQTT 5.0 support.
- Clustered broker deployment.
- Shared subscriptions.
- WebSocket transport.
- Full production-grade authorization management UI.

## Technology Stack

- Language: Go
- Protocol: MQTT 3.1.1
- Persistence: In-memory store and BadgerDB
- Security: TLS, bcrypt password verification, ACL hooks
- Dashboard: Go `net/http` with server-sent events
- Testing: Go test framework
- Deployment: Docker and Docker Compose

## System Architecture

GoldMQ is organized into broker, protocol, packet, client, command-line, and persistence layers.

```mermaid
flowchart TB
    subgraph Clients["MQTT Clients and Tools"]
        Pub["Publisher CLI\ncmd/goldmq-pub"]
        Sub["Subscriber CLI\ncmd/goldmq-sub"]
        GoClient["Go Client Library\npkg/client"]
        Bench["Benchmark Tool\ncmd/goldmq-bench"]
    end

    subgraph Broker["GoldMQ Broker"]
        Server["TCP/TLS Listener\nserver.go"]
        Conn["Connection Loop\nconnection.go"]
        Dispatcher["Packet Dispatcher"]
        Auth["Auth and ACL\nbcrypt + rules"]
        Sessions["Session Registry\npersistent + clean sessions"]
        TopicTrie["Topic Registry Trie\n+ and # wildcard matching"]
        Router["Publish Router"]
        QoS["QoS State Machine\nQoS 1 and QoS 2"]
        Retained["Retained Message Store"]
        Offline["Offline Queue"]
        Metrics["Metrics and Events"]
    end

    subgraph Protocol["Protocol and Packet Layer"]
        Reader["ReadPacket\nremaining length decode"]
        Parser["Packet Parsers\nCONNECT/PUBLISH/SUBSCRIBE"]
        Encoder["Packet Encoders\nCONNACK/SUBACK/PUBACK/etc"]
        Filter["Topic Filter Validator"]
    end

    subgraph Storage["Persistence Layer"]
        Memory["Memory Store"]
        Badger["BadgerDB Store"]
    end

    subgraph Dashboard["Operator Dashboard"]
        UI["/dashboard"]
        APIs["/api/stats\n/api/clients\n/api/topics\n/api/retained"]
        SSE["/api/events\nServer-Sent Events"]
    end

    Pub --> Server
    Sub --> Server
    GoClient --> Server
    Bench --> Server
    Server --> Conn
    Conn --> Reader
    Reader --> Dispatcher
    Dispatcher --> Parser
    Parser --> Auth
    Auth --> Sessions
    Dispatcher --> Router
    Dispatcher --> QoS
    Router --> TopicTrie
    Router --> Retained
    Router --> Offline
    QoS --> Sessions
    Sessions --> Memory
    Sessions --> Badger
    Retained --> Memory
    Retained --> Badger
    Offline --> Memory
    Offline --> Badger
    Dispatcher --> Encoder
    Encoder --> Conn
    Metrics --> APIs
    Metrics --> SSE
    UI --> APIs
    UI --> SSE
```

### Broker Layer

The broker layer owns connection handling, session state, subscription routing, retained messages, QoS state, event publishing, metrics, persistence integration, and dashboard APIs.

Important files:

- `internal/broker/server.go`: TCP and TLS listener startup.
- `internal/broker/connection.go`: connection loop and packet dispatch.
- `internal/broker/broker.go`: broker state, session registry, authentication, authorization, persistence restore.
- `internal/broker/handle_connect.go`: CONNECT handling and CONNACK response.
- `internal/broker/handle_publish.go`: PUBLISH routing, retained messages, QoS entry handling.
- `internal/broker/handle_qos.go`: PUBACK, PUBREC, PUBREL, and PUBCOMP handling.
- `internal/broker/handle_subscribe.go`: SUBSCRIBE handling and retained delivery.
- `internal/broker/topic_registry.go`: topic filter trie and wildcard matching.
- `internal/broker/store.go`: memory and BadgerDB persistence.
- `internal/broker/dashboard.go`: dashboard and HTTP APIs.

### Packet Layer

The packet layer parses and encodes MQTT control packet payloads.

Important files:

- `internal/packets/connect.go`
- `internal/packets/publish.go`
- `internal/packets/subscribe.go`
- `internal/packets/unsubscribe.go`
- `internal/packets/ack.go`
- `internal/packets/connectack.go`

### Protocol Layer

The protocol layer contains shared MQTT constants, remaining-length encoding and decoding, packet reading, and topic filter validation.

Important files:

- `internal/protocol/constants.go`
- `internal/protocol/readPacket.go`
- `internal/protocol/readString.go`
- `internal/protocol/readBinary.go`
- `internal/protocol/validateFilter.go`

### Client and CLI Layer

GoldMQ includes a Go client package and CLI commands for local testing.

Important files:

- `pkg/client/client.go`
- `cmd/goldmq-broker/main.go`
- `cmd/goldmq-pub/main.go`
- `cmd/goldmq-sub/main.go`
- `cmd/goldmq-bench/main.go`

## Data Flow

```mermaid
sequenceDiagram
    participant C as MQTT Client
    participant L as TCP/TLS Listener
    participant B as Broker Dispatcher
    participant P as Packet Parser
    participant S as Session Registry
    participant T as Topic Registry
    participant Q as QoS State
    participant R as Retained Store
    participant O as Offline Queue
    participant D as Dashboard Events
    participant Sub as Matching Subscriber

    C->>L: TCP/TLS connection
    C->>B: CONNECT
    B->>P: Parse CONNECT
    P-->>B: ClientId, CleanSession, KeepAlive, Will, Auth fields
    B->>S: Create or restore session
    S-->>B: Session Present flag
    B-->>C: CONNACK
    B->>D: connect event

    C->>B: SUBSCRIBE sensors/#
    B->>P: Parse and validate filters
    B->>T: Register filter and requested QoS
    B-->>C: SUBACK
    R-->>C: Matching retained messages
    B->>D: subscribe event

    C->>B: PUBLISH sensors/kitchen/temp
    B->>P: Parse PUBLISH and validate QoS/topic
    alt Retain flag set
        B->>R: Save or delete retained message
    end
    B->>T: Match topic filters
    alt Subscriber online
        B->>Q: Track outbound QoS if QoS > 0
        B-->>Sub: PUBLISH with negotiated QoS
    else Persistent subscriber offline
        B->>O: Queue message for later delivery
    end
    B->>D: publish event

    alt QoS 1
        Sub-->>B: PUBACK
        B->>Q: Clear inflight state
    else QoS 2
        Sub-->>B: PUBREC
        B-->>Sub: PUBREL
        Sub-->>B: PUBCOMP
        B->>Q: Clear inflight state
    end
```

1. MQTT client connects to the broker over TCP or TLS.
2. Broker reads the fixed header and remaining length.
3. Broker dispatches the packet based on MQTT control packet type.
4. CONNECT creates or restores a client session and returns CONNACK.
5. SUBSCRIBE validates topic filters, registers subscriptions, returns SUBACK, and delivers retained messages.
6. PUBLISH validates topic names and QoS rules, stores retained messages if needed, and routes messages to matching subscribers.
7. QoS 1 messages are tracked until PUBACK.
8. QoS 2 messages follow PUBREC, PUBREL, and PUBCOMP handshake state.
9. Offline persistent sessions store queued messages for later delivery.
10. Dashboard APIs expose runtime state and live events.

## MQTT 3.1.1 Features Implemented

- CONNECT and CONNACK.
- PUBLISH.
- PUBACK for QoS 1.
- PUBREC, PUBREL, PUBCOMP for QoS 2.
- SUBSCRIBE and SUBACK.
- UNSUBSCRIBE and UNSUBACK.
- PINGREQ and PINGRESP.
- DISCONNECT.
- Topic filters with `+` and `#` wildcards.
- Retained messages.
- Last Will and Testament.
- Persistent sessions.
- Offline queues.
- Session Present behavior.
- Zero-length ClientId handling for CleanSession.
- Reserved fixed-header flag validation.
- QoS 3 rejection because MQTT 3.1.1 reserves it.

## Dashboard

GoldMQ provides an operator dashboard served by the broker.

Default URL:

```sh
http://127.0.0.1:8080/dashboard
```

Dashboard features:

- Connected clients.
- Session and message counters.
- Retained message list.
- Active topic subscriptions.
- Live traffic events through server-sent events.
- TLS, auth, and admin-action indicators.

## Security

GoldMQ includes basic security capabilities:

- Optional TLS listener.
- Username/password authentication with bcrypt hashes.
- ACL rules for publish and subscribe authorization.

Current limitations:

- No built-in user management dashboard.
- No certificate rotation workflow.
- ACL configuration is static and code/config driven.

## Persistence

GoldMQ supports two storage modes:

- Memory store: default, fast, non-durable.
- BadgerDB store: optional durable persistence through `-data`.

Persisted data includes:

- Sessions.
- Subscriptions.
- Retained messages.
- Offline queues.
- QoS state.

Run with persistence:

```sh
go run ./cmd/goldmq-broker -data ./data/goldmq
```

## Testing And Validation

The project uses Go tests for parser, protocol, broker, topic matching, and MQTT 3.1.1 conformance guardrails.

Run all tests:

```sh
go test ./...
```

Run coverage:

```sh
go test -cover ./...
```

Current automated conformance coverage includes:

- CONNECT flag validation.
- Zero-length ClientId behavior.
- CleanSession and Session Present behavior.
- Fixed header flag validation.
- PUBLISH reserved QoS rejection.
- SUBSCRIBE QoS validation.
- UNSUBSCRIBE validation.
- QoS 2 inbound publish flow.
- Topic wildcard matching.
- Remaining length encoding boundaries.

Detailed conformance coverage is documented in:

```sh
docs/mqtt311-conformance.md
```

## Results

GoldMQ successfully demonstrates a working MQTT 3.1.1 broker with local CLI tooling and a web dashboard. It can run a broker, publish messages, subscribe to topic filters, route messages with wildcard matching, handle retained messages, preserve persistent session state, and execute QoS acknowledgement flows.

Example broker startup:

```sh
go run ./cmd/goldmq-broker
```

Example subscriber:

```sh
go run ./cmd/goldmq-sub -filter 'sensors/#' -qos 1
```

Example publisher:

```sh
go run ./cmd/goldmq-pub -topic sensors/kitchen/temp -message 24.5 -qos 1
```

Example benchmark:

```sh
go run ./cmd/goldmq-bench -clients 100 -messages 100 -qos 0
```

## Limitations

- Not yet validated against a full external MQTT 3.1.1 certification suite.
- MQTT UTF-8 edge cases need deeper validation.
- QoS retry and reconnect behavior needs broader end-to-end testing.
- BadgerDB persistence restart behavior needs more integration tests.
- Dashboard is useful for operations but not a full management console.
- No clustering or high-availability design.
- No MQTT over WebSocket transport.

## Future Enhancements

- Add external MQTT interoperability testing.
- Add MQTT UTF-8 conformance validation.
- Add integration tests with real TCP clients.
- Add retained-message persistence restart tests.
- Add Last Will network-failure tests.
- Add WebSocket support.
- Add broker configuration file support.
- Add dashboard controls for ACL and user management.
- Add Prometheus metrics endpoint.
- Add cluster mode or bridge mode.
- Add MQTT 5.0 support.

## Conclusion

GoldMQ provides a practical implementation of MQTT 3.1.1 broker concepts in Go. The project covers packet parsing, connection lifecycle, topic matching, publish-subscribe delivery, QoS state handling, retained messages, persistent sessions, optional durability, security hooks, CLI tools, benchmarks, and dashboard observability. While further work is needed for full certification-level compliance and production hardening, the project provides a strong foundation for understanding MQTT broker internals and extending the broker toward more advanced use cases.

## References

- OASIS MQTT Version 3.1.1 Specification: `https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/mqtt-v3.1.1.html`
- Go Documentation: `https://go.dev/doc/`
- BadgerDB Documentation: `https://github.com/dgraph-io/badger`
