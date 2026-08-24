# Nexum — Context

Glossary of domain terms. Terms here are canonical — use them exactly in issues, code, tests, and docs.

## Glossary

- **Event** — one message from the firehose (a post creation, delete, etc.). The unit that flows through the whole system.
- **Post** — the content payload of an event: text plus its native metadata (hashtags, self-declared languages).
- **Ingester** — the component that consumes the firehose and lands events on the broker.
- **Cursor** — the time-based position in the firehose used to resume after disconnect. Resuming from a cursor gives at-least-once delivery.
- **Hashtag** — a #tag on a post (facet tag, record tag, or #text), normalized to lowercase. The MVP burst key.
- **Burst key** — the keyed dimension monitored for bursts. Hashtag in the MVP.
- **Window** — a bounded time slice (tumbling or hopping) over which the stream is aggregated.
- **Baseline** — the rolling historical rate a window's count is compared against.
- **Burst** — a window whose count is anomalously above baseline (z-score threshold). The thing Nexum detects and alerts on.
- **Burst candidate** — a post belonging to a burst; classified at 100% (never sampled away).
- **Corpus** — the archived set of posts accumulated for training and analysis.
- **Topic** — the SLM-predicted content label (phase 2+). Never a synonym for hashtag.
- **Teacher** — the large cloud model that produces reference labels.
- **Student / SLM** — the small self-distilled model that classifies in-stream. The hot-path classifier.
- **Hot path** — the in-stream, latency-budgeted route an event takes through classification.
- **Sampling** — deliberately classifying only 1-in-N baseline posts under load. Expected behavior, not a bug.
- **Shadow** — the ~1% of student-scored posts also sent asynchronously to the teacher.
- **Agreement** — rolling % of shadowed posts where student and teacher match. The live quality metric.
- **Disagreement set** — shadowed posts where they differ; the next training set.
- **Adapter** — one trained (LoRA) fine-tune version of the student. The unit of promotion and rollback.
- **Eval gate** — the check a challenger adapter must pass (beat the incumbent on the held-out teacher-labeled set) before promotion.
- **Promotion** — registry stage transition making an adapter the serving champion.
- **Rollback** — reverting serving to the previous champion adapter on regression.
