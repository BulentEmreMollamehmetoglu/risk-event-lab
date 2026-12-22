# Risk Event Lab
**An event-time risk triage backend with retry-safe ingestion, reviewable signals and a recovery lab.**

A synthetic reward event arrives late. Its timestamp changes the evidence behind an already-reviewed case. A worker crashes before acknowledging processing. Which records survive, which windows must be recomputed, and how do analysts know whether they are looking at an outdated decision?

Risk Event Lab is a local Java 21 + Spring Boot project that answers those questions with reproducible tests and a small browser dashboard. It uses fictional accounts, synthetic integer credits and a deliberately simple deterministic toy signal. It is not a real anti-fraud product, blocklist or account enforcement tool.

## Run in two commands

Requires JDK 21, Maven 3.9+, and Python 3 for the scripted test. The first Maven build downloads public dependencies.

```sh
mvn clean package
java -jar target/risk-event-lab-0.1.0.jar
```

Open **http://127.0.0.1:8089/**.

1. **Load synthetic events:** four records enter a durable work queue.
2. **Simulate outage:** the worker returns HTTP 503 and rolls back, without losing accepted events.
3. **Drain worker:** inspect window counts and credits in flagged cases.
4. Review the case with a short synthetic note. The audit button reveals the decision revision.
5. **Add late event** and drain again. The score revision changes and the previous case reopens for review; the old decision is retained in the audit trail.

Run the independent full live test:
```sh
python demo.py
```
The script starts and stops the packaged server on temporary loopback ports and uses a temporary file database. It does not change the default dashboard database. It measures the synthetic confusion matrix and verifies the same queue and event evidence survive a process restart.

## Architecture

```text
HTTP event ──► validation ──► transaction ──► reward_event (immutable)
                                  └─────────► event_work (durable queue)
                                                   │
                                              bounded worker
                                                   │
                               affected event-time windows, account scope
                                                   │
                                                   ▼
                                          risk_score / revision
                                                   │
                                   analyst review, expected revision
                                                   │
                                                   ▼
                                               review_audit
```

**Key choices**

- An exact retry is idempotent; the same ID carrying different content returns HTTP 409. An event and its work item commit together, so a worker outage cannot silently drop the source event.
- The local worker takes a bounded batch of queued events. A late arrival triggers recomputation of its own window and the affected subsequent windows for the same account. Evidence uses event timestamps, not worker processing time; simultaneous timestamps share the same visible window. Integer credits keep the example free of floating-point rounding ambiguity.
- A configurable total pending-work ceiling (default 1,000) returns HTTP 503 for new work when full, while already-accepted identical retries still succeed. Retry the same event after backlog drains.
- Scores are versioned only when evidence changes. The case review requires the expected revision, prevents double or stale decisions, and logs immutable review history. Review decisions are informational; they never freeze, block or modify accounts.
- SQL indexes support account/time queries. Transactions, uniqueness and a per-process synchronization boundary handle the demonstrated local concurrency. A production multi-worker system would need database-backed leasing, conflict handling, independent acknowledgment and stricter observability.

## API

| Route | Description |
| --- | --- |
| POST /api/events | Accept or recognize immutable synthetic event |
| GET /api/events/{id}/score | Read computed window evidence and review revision |
| POST /api/worker/drain?limit=100 | Drain a bounded batch of 1–100 entries |
| POST /api/worker/drain?simulateFailure=true | Local-only fault-injection path |
| GET /api/cases | Current flagged cases; first 200 ordered by event time |
| POST /api/cases/{id}/review | Review case with expected revision, decision and note |
| GET /api/cases/{id}/audit | Read historical decisions |
| GET /api/metrics | Durable counts: events, pending, scored, flagged, needsReview, reviews |
| GET /api/health | Database-backed health check |

PowerShell example, when server is running:
```powershell
$base = 'http://127.0.0.1:8089/api'
$event = @{eventId='sample-1';accountId='fictional';occurredAt='2026-01-01T12:00:00Z';credits=4} | ConvertTo-Json
Invoke-RestMethod "$base/events" -Method Post -ContentType application/json -Body $event
Invoke-RestMethod "$base/worker/drain" -Method Post
Invoke-RestMethod "$base/events/sample-1/score"
Invoke-RestMethod "$base/metrics"
```
Event IDs must be unique across this lab's dataset. Repeat the same body to exercise the retry path.

## What the synthetic evaluation shows

The lab uses eight hand-labeled fixture events with deliberately ambiguous patterns. A toy signal identifies one labeled positive, incorrectly flags one labeled negative, misses another labeled positive, and correctly leaves five negative events clear.

| Result | Count |
| --- | ---: |
| True positive | 1 |
| False positive | 1 |
| False negative | 1 |
| True negative | 5 |

Precision = 1 / (1 + 1) = **0.50**. Recall = 1 / (1 + 1) = **0.50**. These are deliberately small synthetic evaluation results from the live demo, **not** estimates of actual fraud detection performance. They motivate human review and illustrate why false positives and false negatives deserve separate measurement. The fixtures are openly available for inspection. Additionally, the local Chromium dashboard scenario passed at 390px and 1440px: enqueue, outage, recovery, dismissal/audit and late-event reopening, with no page errors or horizontal overflow.

## Deployment configuration

Default local runtime uses file-backed H2 and binds only to loopback. The project also includes a PostgreSQL 17 Docker Compose configuration with a named data volume, internally routed database, non-root application container, local-only application port and demo-only credentials.

```sh
docker compose up --build -d
# open http://127.0.0.1:8089/
docker compose down
```

The ten integration tests passed against both local H2 and an actual disposable PostgreSQL 17.12 instance. The included GitHub Actions workflow is configured to run those suites, the packaged H2 demo, Compose validation and a PostgreSQL container HTTP smoke test. Docker was unavailable in the implementation environment, so the container runtime and remote CI execution are **not yet verified**. No cloud resources were provisioned. For a GCP deployment, a real design would replace demo credentials with managed secrets, use Cloud SQL with access-controlled connectivity, disable fault injection, add authenticated analyst roles, and provision infrastructure in a separately validated IaC plan. This repository does not claim GCP or Terraform deployment.

## Scope and tradeoffs

This is an AI-assisted, original local portfolio prototype with synthetic data only. It models a deterministic event-time signal rather than a trained model; no real fraud detection or commercial use is claimed. The UI has no authentication, the fault-injection path is intentionally exposed to the local demo, and event/cardinality work is not bounded per account. The worker caps queued batches rather than total affected-window query work. Production needs retention and backfill limits, account authorization, a separate worker lease protocol, privacy safeguards, fault-injection separation, realistic evaluation and load tests. All evidence is reproducible from included source and tests, not a claim about an individual's verified professional experience.

See [verification transcript](docs/verification.txt) and [design](docs/design.md).
