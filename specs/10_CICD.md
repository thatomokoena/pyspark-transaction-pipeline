# 10 - CI/CD

## Purpose

GitHub Actions workflows for continuous integration and a documented (not
executed) deploy path.

## Brief requirements covered

2.10.

## Decisions

- `.github/workflows/ci.yml` runs locally reproducible checks (`make test`,
  contract lint when available).
- Run all possible remote-CI checks locally first (`make test`, contract lint,
  `python3 scripts/check_docs.py`, `make lint` / pre-commit) to minimise
  time-to-fix for issues that would otherwise only show up in GitHub Actions.
  See [APPROACH.md](../APPROACH.md) Part 2 assumptions.
- `.github/workflows/deploy.yml` documents OIDC → Terraform → smoke → rollback
  and is **not executed** in this repository (no AWS account). Infra would be
  managed with Terraform so create / update / delete follows the TF config.
- Recorded in [docs/STUBS.md](../docs/STUBS.md).

## Specification

Both workflow files must parse as YAML. `actionlint` is optional (NOT VERIFIED
if the tool cannot see a git root). Pre-commit: [02_CODING_STANDARDS.md](02_CODING_STANDARDS.md).

## Out of scope

Wiring a real OIDC role or Terraform apply.

## Verification

Gate 6. Evidence: `docs/evidence/gate-6-attempt-1.log`.

## Source

Plan `part_2_pipeline_design_be06885d` Phase 6.
