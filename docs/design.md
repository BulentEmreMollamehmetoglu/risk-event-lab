# Risk Event Lab — design
An original synthetic reward-event triage service. Ingest immutable events and durable work items atomically; deduplicate by complete content. Process at most a bounded batch of work; each dirty event triggers recomputation of affected event-time windows for its account (event timestamp to timestamp+window), not processing-time counters. Use a deterministic rolling-window signal and record explainable counts/credits. Score revision advances only when evidence changes. A stale or reviewed case with new evidence requires another human review; review history persists. No irreversible automated action. SQL constraints, transaction rollback, bounded work and deterministic replay are central; only synthetic fixtures. Local H2 profile plus PostgreSQL container configuration, CI workflow and Dockerfile. No production-cloud claim.
## Implementation plan
1. Establish REST acceptance tests on an empty Boot app; record red.
2. Implement schema, ingestion/recalculation/review transaction service and API; run tests.
3. Deliver UI and scripted synthetic evaluation, live restart and outage test; publish reproducible test evidence.
4. Validate configuration/source manifest, package public-ready original code without private details or build outputs.
