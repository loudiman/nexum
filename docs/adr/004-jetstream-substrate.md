# ADR-004: Bluesky Jetstream as the data substrate

Date: 2026-08-24 · Status: accepted

## Context

Need a free, no-auth, genuinely real-time stream with real volume and real messiness.

## Options

1. Bluesky Jetstream — simplified JSON firehose over WebSocket, free, no auth, hundreds–thousands events/sec, time-based cursor resume
2. Raw AT Protocol firehose — same data but CBOR/CAR decoding overhead that teaches serialization, not streaming
3. Wikipedia EventStreams (SSE) / GDELT — free but lower volume; GDELT is 15-min cadence, not real-time

## Decision

Jetstream. Friendliest JSON, real volume, zero cost, cursor resume gives the at-least-once story.

## Consequences

Coupled to Bluesky's public infra and Jetstream's replay retention window. If Jetstream degrades or dies, the ingester ports to Wikipedia EventStreams with the rest of the pipeline unchanged — the broker isolates the substrate.
