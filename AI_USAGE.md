# AI usage

> Reviewed and owned by the author. Historical prompts: [`prompts/`](prompts/).
> Specs: [`specs/`](specs/).

I designed the project directory structure, data flow, architecture and tech stack
choices, then used AI to accelerate the implementation of the project — initial
prompt refinement, specification drafting, and so on. I also guided and steered
the AI agent where it got things wrong.

The project is set up so an AI agent can assist with setting up the infra and
running the workflows (`AGENTS.md`, Make targets, `specs/` as the build contract).

## Tools/models and roles

- **Harness:** Cursor
- **Model:** Auto (and related agent modes used during planning / implementation)
- **Roles:** Part 1 sense-check and hardening; Part 2 gated implementer; Airflow
  orchestration; `src/` shared/pipelines split; DAG colocation; docs restructure
  after the github-compliance-monitoring reference; structured JSON logging

## Where AI did the heavy lifting vs. where it was deliberately not used

### Where AI was used

- Sense-checking and tightening Part 1 against the brief (criteria markers,
  dedicated ISO 8601 timestamp function, assumptions tables, Make/Docker).
- Drafting and executing the gated Part 2 plan (contracts, triggers, recon/SLA,
  CI workflows, docs, final e2e) with evidence under `docs/evidence/`.
- Airflow compose + DAGs; shared vs pipelines medallion split; DAG colocation.
- Reconstructing `BRIEF.md` / `prompts/` / `specs/` / `APPROACH.md` / this file
  from chat history and Cursor plan files.
- Implementing structured JSON logging (`src/shared/logging/`).

### Where AI was deliberately not used (author decisions)

- The Part 1 scaffold / original codebase was mine; AI was used to sense-check
  and accelerate after that.
- Event-driven ingestion plus 06:00 SLA breach alerting (author note B7).
- ISO 8601-with-offset as the only accepted timestamp shape.
- dbt-style schema evolution policy inside the ODCS contract.
- AWS services as design-only; local runtime stays Docker Compose + PySpark.
- MinIO as the S3-compatible warehouse (reject AIStor for licence reasons).
- `src/shared/` + `src/pipelines/` layout and colocating DAGs with the pipeline.
- Delta for clean / quarantine / gold (brief 1.7); warehouse on MinIO.
- Part 3 as design-only documentation.

## 2–3 verbatim prompts, including one reframed

See `prompts/INITIAL_PROMPT.md` for the cleaned historical list. Highlights:

1. **Part 1 sense-check:** brief bullets + “if executed twice…”.
2. **Reframe — AWS design-only:** keep the local setup and mention AWS services
   only in the design diagram and assumptions. Specs and `APPROACH.md` follow
   that decision.
3. **Reframe — DAGs with the pipeline:** “It would make more sense if the DAGs go
   together with the pipeline… Challenge me on this if you want.” Agent accepted
   with the guardrail that Airflow only mounts the `dags/` subfolder so Spark
   modules are never imported by the scheduler.

From `REFINED_PROMPT.md` + `BRIEF.md`, specs were written under `specs/` and then
used as the build contract for the docs-restructure / logging work.

## What was rejected or corrected

From `docs/evidence/PROGRESS.md` and the build chats:

- **Reject-rate breaker** tripped existing quarantine fixtures that had high
  reject shares — fixtures padded; dedicated breach test kept.
- **ODCS `description` shape** — must be an object; `max_reject_rate` moved into
  `customProperties`.
- **Byte-identical files in one run** both processed — fixed with in-run
  `seen_checksums` in `main.py`.
- **Airflow UID** on macOS broke `airflow-init` — pin `AIRFLOW_UID=50000`.
- **`tests/airflow` collected in the pipeline image** — `norecursedirs` in
  `pyproject.toml`.
- **SLA clocks hard-coded** to one calendar day while `recorded_at` rolled —
  e2e uses a dynamic SAST day.
- **AIStor MinIO** rejected (personal licence / redistribution); frozen
  Bitnami legacy image used for local MinIO.
- **Trigger-order / snapshot tests** compared lifecycle timestamps across
  warehouses incorrectly — compare business columns only.

## How it was verified

- Gated Part 2 build: Gates 0–7 with tee logs and `PROGRESS.md` entries
  (final sample state: clean 10 / quarantine 6 / manifest 3; 65+ tests).
- Airflow gates A0–A3 and colocate-dags: three DAG ids load; sweep processes data.
- `scripts/check_docs.py` for criteria maps, cited paths, tree, mermaid sanity.
- Scenario fixtures: schema drift, poison file, duplicate redelivery, late
  arrival, reject-rate breach.
- Logging / docs-restructure / airflow-regression gates after this restructuring
  (see `docs/evidence/PROGRESS.md`).

## Context fed to the agent

- `BRIEF.md` (from the assessment spreadsheet + author notes)
- `prompts/` and Cursor plan files (`part_2_pipeline_design`,
  `airflow_orchestration_setup`, `src_shared_pipelines_split`,
  `colocate_pipeline_dags`, `structured_json_logging`)
- `specs/` (after reconstruction)
- `docs/CRITERIA.md`, `docs/evidence/PROGRESS.md`
- Reference project layout/docs from `github-compliance-monitoring`
