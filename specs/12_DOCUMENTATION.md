# 12 - Documentation and samples

## Purpose

Deliverable documentation, criteria map, prompts/specs chain, and the docs gate
script.

## Brief requirements covered

Documentation implied by Parts 1–3; author notes on diagrams (B8) and Miro (B12).
Checklist items in [01_BRIEF_ALIGNMENT.md](01_BRIEF_ALIGNMENT.md).

## Decisions

- Chain: `BRIEF.md` → `prompts/` → `specs/` → implementation → `docs/evidence/`.
- `APPROACH.md` holds design decisions, the local pipeline mermaid, Part 2 AWS
  image, and Part 3 access-layers image plus narrative.
- `docs/CRITERIA.md` is the single criterion → code → test map (keeps 1.x / 2.x
  numbering; adds 3.x design-only).
- `AI_USAGE.md` is authored/owned by the human; agent may draft when asked.
- `AGENTS.md` holds conventions for AI tools.
- `scripts/check_docs.py` enforces criteria rows, cited paths, required tree,
  mermaid sanity, and spec section headings.

## Specification

### Required root docs

`BRIEF.md`, `APPROACH.md`, `AI_USAGE.md`, `AGENTS.md`, `README.md`.

### Required prompts / specs

`prompts/INITIAL_PROMPT.md`, `prompts/REFINED_PROMPT.md`, `specs/00_OVERVIEW.md`
through `specs/12_DOCUMENTATION.md`.

### README must include

Setup, doc map, architecture pointer, logging format, alerting, criteria table
(including 3.x), divergences, project layout, AI usage pointer.

### check_docs.py

- Scan `docs/*.md`, root `*.md`, `specs/*.md`, `prompts/*.md`.
- Require map rows for 1.1–1.9, 2.1–2.11, 3.1–3.9.
- Mermaid blocks in `APPROACH.md` (≥3).
- Every spec has Purpose, Brief requirements covered, Decisions, Specification,
  Out of scope, Verification, Source.
- Every criterion ID appears in at least one spec's "Brief requirements covered".

## Out of scope

Writing the author's final voice into `AI_USAGE.md` without review; Miro redraw.

## Verification

Gate docs-restructure: `python3 scripts/check_docs.py` PASS; conformance
checklist walked. Evidence: `docs/evidence/gate-docs-restructure-attempt-*.log`.

## Source

Reference project github-compliance-monitoring documentation spec pattern; plan
restructure docs.
