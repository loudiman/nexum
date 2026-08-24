# Metrics contract

Each number below IS a resume bullet. "Done" for a metric means measured over real traffic,
not projected. Thresholds get tuned once after the week-1 baseline; after that they're fixed.

| Metric | How measured | Target |
|---|---|---|
| Sustained throughput | events/sec over 24 h, from consumer offsets | no unbounded lag at p95 daily peak |
| Consumer lag under burst | broker offsets vs committed, during a detected burst | recovers without intervention |
| Classify latency (phase 2) | p50/p99 from serving logs, 24 h window | p99 < 500 ms (tune after baseline) |
| Teacher agreement (phase 2) | rolling 7-day, on the 1% shadow | ≥ 90% before the SLM is "the" classifier |
| Cost per 1M events (phase 2) | measured tokens × price vs API-only baseline | the headline ratio |
| Retrain→promote→swap (phase 3) | wall-clock from nightly job logs | < 1 h, rollback rehearsed & screenshotted |
| Burst precision | flagged bursts still elevated 1 h later, from the Parquet archive | ≥ 70% before alerting anyone |

Measurement sources: ingester rate logs (`ingest rate:` lines), Redpanda consumer-group
offsets (`rpk group describe`), detector burst records on the `bursts` topic, and the
Parquet archive for after-the-fact burst precision.
