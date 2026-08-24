# ADR-002: Quix Streams for stream processing

Date: 2026-08-24 · Status: accepted

## Context

Need windowing + keyed state + consumer groups on one VPS, Python end-to-end (ADR-001).

## Options

1. Quix Streams — Kafka-native, pip install, RocksDB state, exactly-once via Kafka txns
2. Bytewax — Rust-core dataflow, snapshots/recovery, not Kafka-idiomatic
3. PyFlink now — the industry engine, but JVM cluster rent on a $10 VPS

## Decision

Quix Streams. Kafka semantics stay visible (the resume keyword that matters), zero JVM ops, right-sized for one box.

## Consequences

Tied to Kafka-protocol brokers (fine: Redpanda, ADR-003). Revisit if state size outgrows RocksDB-on-one-box or if a real multi-node need appears → that's the phase-4 PyFlink pass.
