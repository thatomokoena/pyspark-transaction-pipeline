# Initial prompt (reconstructed)

> Reconstructed from chat history (Cursor agent transcript
> `590fa6e8-63eb-4b73-ab3b-ef31015149a5`, 1–3 Dec 2026). Cleaned and grouped
> for readability; not a verbatim transcript. These prompts fed the refined
> prompt and the plans under `~/.cursor/plans/`. The single source of truth for
> building is now [`specs/`](../specs/).

---

## Part 1 — Core PySpark & Delta pipeline

Sense-check this project as a solution to:

"Build a PySpark transformation that produces a clean transaction dataset.
Your pseudocode or working PySpark must cover the following:
 - Schema enforcement
 - Invalid record handling
 - Duplicate removal using a defined business key
 - Data-type validation
 - Timestamp standardisation
 - Incremental processing
 - Writing to a Delta target
 - Handling late-arriving data"
If today's pipeline is accidentally executed twice, how do you guarantee that the target remains correct?

Make the changes, and mark which parts of the project answer each criterion.
Also note assumptions per criteria item and the general ones.

Use Docker Compose only — no local venv + Spark. Ensure the Make commands work.

Add a dedicated timestamp standardisation function that enforces ISO 8601
(`2026-12-01T20:45:00+02:00`). Document this.

---

## Part 2 — Pipeline & integration design

### Scope and criteria numbering

- Prefer not using `quay.io/minio/aistor/minio` for local work — note options in
  the docs (or RustFS). Weigh the options.
- Number current CRITERIA as `1.*` and Part 2 as `2.*` (Part 2 criteria and notes
  attached).

### Requirements

- **Ingestion:** Scheduled + event-based. At 06:00, check for data; run the
  pipeline if present, otherwise alert. When files land in S3, run end-to-end.
  Keep scheduled and event-based writes idempotent so they do not corrupt data.
- **File detection / orchestration:** Hard to demonstrate locally — cover in
  design/architecture.
- **Schema evolution:** Compare incoming schema to the data-contract expected
  schema. Fail early on required-field change/removal; on column add, log and
  alert but accept the data. Put evolution policy in config (or the contract);
  borrow dbt’s approach.
- **Duplicate detection:** Reuse Part 1.
- **Data contracts:** Which library will we use?
- **Reprocessing:** All flows must be idempotent.
- **Failure recovery, SLA monitoring, reconciliation.**
- **CI/CD:** Write the GitHub deployment workflow.
- **Alerting:** Use stubs.

Theme: reuse what was built in Part 1.
Output: architecture diagram with AWS service names (will redraw in draw.io).

### Architecture and scope

Architecture should include Parts 1 and 2 and mark both, as one cohesive
solution.

Keep the local setup; mention AWS services only in the design diagram and
assumptions. Keep scope simple — no overly complex engineering decisions.

Risks / constraints:
- Local runtime may differ from AWS: fine — AWS services are design-only. Local
  implementation should focus on executable PySpark that meets the criteria.
- Stick to MinIO for v1; add on from there.
- Prefer reducing scope over introducing scope creep.

Add to the plan:
- Diagram of the local setup
- New directory structure showing where data contracts and pipeline configs live

### Delivery gates

Because the plan is large: add stop gates, test after each gate, and keep a log
of tests and progress as evidence. Run an end-to-end local path before claiming
victory.

---

## Orchestration & repository structure

### Airflow orchestration

Add Airflow to the Docker setup and create DAGs. Show how the project directory
will change. Plan testing so the implementation works.

### Shared libs + medallion pipelines

Restructure `src/` so shared utilities live in one folder and pipelines live
under a pipelines folder (new pipelines can be added there and reuse shared
code). Plan the update, keep end-to-end tests green, and update tests for the
new layout.

Generic transforms (deduplication, validation, schema handling) and the Delta
writer belong in shared — they must not be bound to one pipeline. Pipeline
folders hold ingestion and medallion jobs (bronze → silver → gold) plus
pipeline-specific transforms.

### Colocate DAGs with pipelines

Keep DAGs with their pipeline so each pipeline folder is self-contained. The
Airflow folder should hold only shared Airflow config and helpers.
Challenge this if needed.

---

## Observability

Is structured logging implemented? If not, plan the work and include the logging
format we will use.
