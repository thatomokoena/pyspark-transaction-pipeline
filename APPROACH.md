# Approach

Design decisions for the PySpark transaction pipeline. Specs under [`specs/`](specs/)
are the build contract. Deliberate brief divergences:
[`specs/01_BRIEF_ALIGNMENT.md`](specs/01_BRIEF_ALIGNMENT.md).

## Context and principles

- **Idempotent writes over run-once.** Correctness comes from Delta MERGE and
  deterministic identity, not from preventing a second execution
  ([docs/CRITERIA.md](docs/CRITERIA.md) §1.9).
- **Contracts as schema truth.** ODCS YAML defines columns, evolution, SLA and
  reject rate once; runtime and CI both read it.
- **Gated delivery with evidence.** Each phase ends in a stop gate; raw logs and
  [docs/evidence/PROGRESS.md](docs/evidence/PROGRESS.md) record pass and fail.
- **Local runnable, AWS design-only.** Docker Compose + Make run Parts 1 and 2;
  cloud services stay in the Part 2 mapping table below.

## Part 1 — PySpark transformation

A daily CSV lands under `data/raw/`. One pass over a row:

1. Schema enforcement (all-string read + contract header check).
2. Type / timestamp validation; failures go to quarantine with reasons.
3. Dedup on `transaction_id`; losers quarantined.
4. Late-arrival annotation (never a drop).
5. Idempotent Delta MERGE into clean / quarantine / gold.
6. Manifest SUCCESS only after writes succeed.

Clean, quarantine, and gold are **Delta** targets (brief 1.7), written to MinIO.
Full assumptions and the “executed twice” answer: [docs/CRITERIA.md](docs/CRITERIA.md).
Design notes: [docs/DESIGN.md](docs/DESIGN.md).

## Part 2 — Pipeline and integration

Author note B7: prefer **event-driven** processing so missing files do not fail
a time-triggered job; if nothing has landed by 06:00, alert the provider and the
internal data owner (SLA breach). Locally that is layered as:

- event trigger as files appear (`make run-file` / `transaction_file_ingest`);
- ~05:00 safety-net sweep (`transaction_sweep`);
- 05:00 / 06:00 SLA check (`transaction_sla_check`).

### Local data pipeline

![Local data pipeline (AWS design view)](docs/images/pipeline-architecture-aws.png)

Landing is where the partner places files; the local stand-in is `data/raw/`
(production would use an object-store landing bucket). Sweep and file-arrival
triggers discover new files there, then the pipeline writes bronze → silver/gold
on MinIO.

### Folder partition strategy

Hive-style keys on MinIO (full detail: [specs/03_INFRA.md](specs/03_INFRA.md)):

- Bronze: `s3a://bronze/dataset=transaction/year=YYYY/month=MM/day=DD/<stem>.ndjson`
- Silver clean: `s3a://silver/dataset=transaction`
- Silver quarantine: `s3a://silver/dataset=transaction_quarantine`
- Ops (manifest / execution / reconciliation): `s3a://silver/dataset=…`
- Gold: `s3a://gold/dataset=transaction`

```mermaid
flowchart LR
  Partner["Partner"] -->|"drops daily files"| Landing["Landing zone"]
  Landing --> Triggers["Sweep or file-arrival trigger"]
  Triggers --> Ingest["Ingest and check schema"]
  Ingest --> Bronze["Bronze raw store"]
  Bronze --> Curate["Clean, validate, dedupe"]
  Curate -->|"good rows"| Silver["Silver curated"]
  Curate -->|"bad rows"| Quarantine["Quarantine"]
  Silver --> Gold["Gold ready for use"]
  Curate --> Ops["Run log and checks"]
  Ops --> Sla["SLA check"]
  Ingest -->|"problems"| Alerts["Alerts"]
  Ops -->|"problems"| Alerts
  Sla -->|"late or missing"| Alerts
```

### Per-criterion answers (2.1–2.11)

| ID | Answer (local) | AWS design |
|---|---|---|
| 2.1 | Sweep + event share `run_pipeline` | Transfer/S3 + EventBridge |
| 2.2 | Airflow LocalExecutor + DockerOperator | EventBridge, SQS, Step Functions |
| 2.3 | Header check vs contract; fail / append / warn | Claim Lambda peeks header |
| 2.4 | Reuses 1.3 + 1.6 + 1.9 | DynamoDB conditional claim |
| 2.5 | ODCS YAML + PyYAML; CI lint/breaking | Contract also published to S3 |
| 2.6 | `--reprocess`, `--file`; MERGE absorbs | Delta `RESTORE` for bad-data |
| 2.7 | Per-file try/except; FAILED + attempts | SQS DLQ + Step Functions retry |
| 2.8 | `make sla-check` / DAG; ON_TIME / AT_RISK / BREACHED | EventBridge + Lambda + CloudWatch |
| 2.9 | `read = winners+invalid+dupes`; `winners = inserted+updated+unchanged` | Same checks inside the PySpark job |
| 2.10 | `ci.yml` + `deploy.yml`; local CI parity via Make / pre-commit | OIDC → Terraform → smoke |
| 2.11 | `LogAlerter`; Email/Chat stubs | SNS → provider / Slack / PagerDuty |

### Assumptions and design choices

- **Why MinIO instead of local warehouse files.** Local runtime uses MinIO as an
  S3-compatible stand-in so the warehouse matches the AWS / object-store design
  (buckets, S3A paths, medallion layout) instead of writing under
  `data/warehouse/`. CSV input stays on `data/raw/`.
- **AWS vs Databricks.** The real implementation design uses AWS services
  because I am more familiar with them than with Databricks. Most / all of the
  concepts can be translated into a Databricks-native implementation.
- **Terraform / IaC.** Infra would be managed with an IaC tool, Terraform in
  particular. That is what makes the CI pipeline in GitHub workflows much
  simpler, as Terraform handles create / update / delete of infra based on the
  TF config ([`.github/workflows/deploy.yml`](.github/workflows/deploy.yml)).
- **Local CI before remote.** We would run all possible checks that the remote
  CI does, locally, to minimise time-to-fix for issues that would otherwise
  only show up in GitHub Actions — `make test`, contract lint, `check_docs`,
  and `pre-commit` / `make lint`.
- **Agent-assistable setup.** The project is set up so an AI agent can assist
  with setting up the infra and running the workflows (Make, `AGENTS.md`,
  `specs/`; see also [`AI_USAGE.md`](AI_USAGE.md)).
- Spark / Delta / Python versions on a real AWS runtime may differ from local;
  re-run tests there before a deploy.
- SLA timezone: Africa/Johannesburg; early warning ~05:00; deadline 06:00.
- Partner files are immutable once delivered (same as Part 1 G4).

## Part 3 — Data quality, governance and security (design-only)

Customer and transaction data contains personally identifiable information and is
shared between internal platforms and an external partner. The controls below
cover the path from ingestion through consumption. The point is to connect
technical controls to trust and POPIA compliance, rather than treating
governance as a separate governance-team responsibility. This section is
**design-only** in this repository — there is no runnable Presidio gate or
elevate workflow here.

### Data access layers (3.1)

![Data access layers](docs/images/data-access-layers.png)

Sensitivity and control intensity decrease left to right: Restricted PII →
Controlled PII → Anonymised / curated data (the default safe layer for analytics
and reporting). Break-glass / exception access sits under Restricted and
Controlled as a time-bound, fully audited elevate path for support and incident
response.

### Elevate process (3.3)

People who may need PII access — for example customer support, incident
response, fraud ops, or data engineering when debugging — can ask for elevated
access, give reasons why they need it, and upon approval be given access to the
data they need for a limited amount of time.

### PII gate (3.4–3.6)

Implement a PII gate that scans data to find PII in a deterministic manner using
an open-source library like Presidio. I have contributed South African specific
recognisers to the project
([nine SA predefined recognizers](https://github.com/data-privacy-stack/presidio/pull/2069);
earlier [ZA ID number recognizer](https://github.com/data-privacy-stack/presidio/pull/2064)).
Since the library is open-source, one can contribute recognisers that are not
currently supported. Just before sharing, the gate could give the following
three options for handling PII:

1. Anonymised
2. Masked
3. Original

The selected export option is logged for audit purposes. Where the deterministic
checks fail — which happens a lot with free-text / unstructured data — a
specialised PII AI agent could be employed to perform the masking or
anonymisation. That agent would have to be secured: self-hosted so the data
does **not** leave the company's environment, or covered by DPAs with the
provider that clearly state how data consumed by the agent is used, so PII
handling aligns with the company's data security controls and POPIA.

### Partner sharing (3.7)

Sharing data with external partners is controlled by agreed-upon data contracts,
with the schemas specifying which fields (and their PII tagging) are shared with
the external party. This is purely deterministic, as the PII would be known in
advance.

### Internal IAM (3.2)

Internally, identity and access management (IAM) would need to be modelled on
the job roles in the business. These access roles would have tags for the
allowed PII data they may access. That would be centrally controlled and
referenced across all the systems in the business.

### Credentials (3.8)

Credentials for service accounts and/or system roles used to run automated
processes like data pipelines should not be exposed to developers or engineers.
They should be stored in a remote secret store and only used for automated
runs. For development, engineers SSO into the system so that all actions and
data queries can be attributed to specific people, not shared service accounts.

### Quality controls (3.9)

Data-quality controls on this path are already covered locally by the Part 1 / 2
checks: schema and quarantine (1.2), header / contract checks (2.3), ODCS
contracts (2.5), and reconciliation (2.9).

| ID | Control |
|---|---|
| 3.1 | Layered access: Restricted → Controlled → Anonymised (+ break-glass) |
| 3.2 | IAM modelled on job roles with allowed-PII tags, centrally referenced |
| 3.3 | Elevate process: request, reason, approval, time-bound grant |
| 3.4 | Deterministic PII scan (Presidio + SA recognisers) |
| 3.5 | Anonymised / Masked / Original export; option audited |
| 3.6 | AI-agent fallback for unstructured text; self-host or DPA; POPIA |
| 3.7 | Partner sharing governed by contracts with PII-tagged fields |
| 3.8 | Secrets store for automation; SSO for engineers |
| 3.9 | Quality controls: implemented locally via 1.2 / 2.3 / 2.5 / 2.9 |

## Divergences

See [specs/01_BRIEF_ALIGNMENT.md](specs/01_BRIEF_ALIGNMENT.md) (also summarised in the README).

## Evidence

Phase / gate verification logs live under `docs/evidence/`
([PROGRESS.md](docs/evidence/PROGRESS.md)).
