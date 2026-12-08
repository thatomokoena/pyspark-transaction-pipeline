# 11 - Governance and security (Part 3, design-only)

## Purpose

Controls from ingestion through consumption that connect technical measures to
trust and compliance (POPIA). **Design-only in this repository.**

## Brief requirements covered

3.1, 3.2, 3.3, 3.4, 3.5, 3.6, 3.7, 3.8, 3.9.

## Decisions

- No runnable Presidio gate or elevate workflow in this repo; document the
  design in [APPROACH.md](../APPROACH.md) and map criteria in
  [docs/CRITERIA.md](../docs/CRITERIA.md).
- Local ODCS contract is the pattern for partner sharing with PII tags (3.7).
- Existing quality controls (1.2, 2.3, 2.5, 2.9) satisfy the implemented portion
  of 3.9.
- Data access layers image: [`docs/images/data-access-layers.png`](../docs/images/data-access-layers.png).
- Presidio SA recognisers: [PR #2069](https://github.com/data-privacy-stack/presidio/pull/2069),
  [PR #2064](https://github.com/data-privacy-stack/presidio/pull/2064).

## Specification

See APPROACH.md Part 3 for the Miro access-layers image and narrative covering:

1. Data access layers (3.1)
2. Role-based IAM with allowed-PII tags, centrally referenced (3.2)
3. Time-bound elevated access with justification and approval (3.3)
4. Deterministic PII gate via Presidio (+ SA recognisers) (3.4)
5. Export options Anonymised / Masked / Original with audit log (3.5)
6. AI-agent fallback for unstructured text — self-hosted or DPA; POPIA (3.6)
7. Partner sharing via data contracts with PII-tagged fields (3.7)
8. Remote secret store for service accounts; SSO for humans (3.8)
9. Data-quality controls pointing at existing pipeline checks (3.9)

## Out of scope

Implementing Presidio, elevate APIs, or SNS-backed audit in this assessment repo.

## Verification

Gate docs-restructure: criteria 3.1–3.9 present in CRITERIA.md with assumptions;
APPROACH.md Part 3 has narrative + Miro image; STUBS.md lists Part 3 as design-only.

## Source

BRIEF Part 3; author note B12; plan restructure docs (this work).
