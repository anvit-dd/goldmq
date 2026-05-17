# MQTT 3.1.1 Conformance Coverage

This suite is a focused protocol conformance guardrail, not a full certification harness.

## Covered By Automated Tests

- CONNECT packet validation: protocol name, reserved flag bit, password/username flag ordering, will flag constraints, will QoS reserved value, trailing payload rejection.
- Client identifier handling: zero-length ClientId is rejected when CleanSession is 0; zero-length ClientId with CleanSession 1 receives a server-assigned ClientId.
- Session lifecycle: persistent sessions report Session Present on reconnect; CleanSession starts fresh and clears old subscriptions.
- Fixed header flags: required flags for PUBREL, SUBSCRIBE, UNSUBSCRIBE; zero flags for simple control packets; reserved packet types; PUBLISH QoS 3 rejection.
- SUBSCRIBE validation: non-zero packet id, at least one filter, valid topic filter, requested QoS 0/1/2 only.
- UNSUBSCRIBE validation: required flags, non-zero packet id, at least one valid topic filter.
- PUBLISH validation: topic name syntax, non-zero packet id for QoS > 0, reserved QoS rejection.
- QoS 2 inbound broker flow: PUBLISH QoS 2 stores state and sends PUBREC; message is routed only after PUBREL; broker replies PUBCOMP.
- Topic matching: `+` and `#` wildcard matching, subscription removal.
- Remaining length encoding boundaries.

## Not Yet Covered

- Full wire-level end-to-end MQTT client interoperability against an external conformance suite.
- Exhaustive malformed UTF-8 validation rules from MQTT 3.1.1 string requirements.
- Packet ordering and duplicate delivery behavior across reconnect/retry for every QoS 1/2 state.
- Retained message edge cases across broker restart with BadgerDB persistence.
- Last Will delivery timing for every network failure mode.
- Authentication/ACL return-code matrix.
- Keep Alive timeout behavior under real connection timing.
- Large Remaining Length payload limits near `268435455` bytes.

## Current Scope

Tests live in:

- `internal/packets/packets_test.go`
- `internal/protocol/readPacket_test.go`
- `internal/broker/mqtt311_conformance_test.go`
- `internal/broker/topic_registry_test.go`

Run with:

```sh
go test ./...
```
