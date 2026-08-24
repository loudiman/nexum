# ADR-001: Python end-to-end

Date: 2026-08-24 · Status: accepted

## Context

Greenfield real-time project targeting AI/ML-platform roles. Prior projects are Go; the model side (transformers/PEFT, llama.cpp bindings, MLflow, dbt) is Python-native.

## Options

1. Python end-to-end — the common language of this project's world; every target JD says Python
2. Go — reuse existing skill, strong concurrency, but bolts a second language onto the ML half
3. JVM (Kafka Streams / Flink) — canonical streaming stack, but heavy ops and off-target for the roles

## Decision

Python end-to-end. Python stream processing has matured past "Kafka means JVM"; one language keeps ingest, dataflow, training, and serving in a single story.

## Consequences

Concurrency limits are ours to measure and answer for: asyncio for I/O-bound ingest, multiple consumer processes in a group, librdkafka doing the heavy lifting in C. That measurement is an interview asset, not a liability. Revisit only if measured throughput ceilings actually bite.
