# ADR-003: Redpanda as the broker

Date: 2026-08-24 · Status: accepted

## Context

Need a Kafka-API broker with consumer groups and replay, on a single cheap VPS.

## Options

1. Redpanda — Kafka-compatible single C++ binary, no ZooKeeper/JVM, tiny footprint
2. Apache Kafka (KRaft) — the real thing, but JVM memory rent and heavier ops on one box
3. NATS JetStream — lightest, but not the Kafka API: loses Quix compatibility and the honestly-earned Kafka line

## Decision

Redpanda. Full Kafka semantics (topics, consumer groups, transactions) at single-binary cost.

## Consequences

Single node, so no replication/partition-rebalance story — acknowledged scope limit. Kafka-protocol clients (confluent-kafka, Quix) work unchanged. Revisit if multi-node ever becomes real, or for licensing (BSL) if this stops being a personal project.
