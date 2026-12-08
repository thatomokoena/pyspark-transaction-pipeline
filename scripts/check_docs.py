"""Docs gate: criteria coverage, cited paths, required tree, mermaid, spec sections."""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CRITERIA = (ROOT / "docs" / "CRITERIA.md").read_text(encoding="utf-8")
DOCS = (
    list((ROOT / "docs").glob("*.md"))
    + list((ROOT / "specs").glob("*.md"))
    + list((ROOT / "prompts").glob("*.md"))
    + [
        ROOT / "README.md",
        ROOT / "BRIEF.md",
        ROOT / "APPROACH.md",
        ROOT / "AI_USAGE.md",
        ROOT / "AGENTS.md",
    ]
)

SPEC_REQUIRED_HEADINGS = (
    "## Purpose",
    "## Brief requirements covered",
    "## Decisions",
    "## Specification",
    "## Out of scope",
    "## Verification",
    "## Source",
)

CRITERION_IDS = (
    [f"1.{n}" for n in range(1, 10)]
    + [f"2.{n}" for n in range(1, 12)]
    + [f"3.{n}" for n in range(1, 10)]
)


def check_criteria_map() -> list[str]:
    errors = []
    for part, start, end in (("1", 1, 9), ("2", 1, 11), ("3", 1, 9)):
        for n in range(start, end + 1):
            cid = f"{part}.{n}"
            if not re.search(rf"\|\s*{re.escape(cid)}\s*\|", CRITERIA):
                errors.append(f"missing map row for {cid}")
            if not re.search(rf"\|\s*{re.escape(cid)}\b", CRITERIA):
                errors.append(f"missing assumption/pointer for {cid}")
    return errors


def _resolve_cited(rel: str) -> Path | None:
    """Return an existing path for a backticked citation, or None."""
    candidates = [
        ROOT / rel,
        ROOT / "src" / rel,
        ROOT / "src" / "shared" / rel,
        ROOT / "src" / "pipelines" / "transactions" / rel,
        ROOT / "src" / "pipelines" / "transactions" / "domain" / rel,
        ROOT / "specs" / rel,
        ROOT / "prompts" / rel,
        ROOT / "docs" / rel,
    ]
    for path in candidates:
        if path.exists():
            return path
        if rel.endswith("/") and path.with_name(path.name.rstrip("/")).exists():
            return path
    return None


def check_cited_paths() -> list[str]:
    errors = []
    pattern = re.compile(
        r"`((?:src|tests|docs|config|contracts|scripts|data|airflow|specs|prompts|\.github|"
        r"shared|pipelines|"
        r"transformations|ingestion|storage|monitoring|alerting|data_contract|"
        r"audit|utils|logging)[^`]*(?:/|\.py|\.yaml|\.yml|\.md|\.sh|\.toml|\.example)[^`]*)`"
    )
    skip_exact = {"datacontract-cli", "datacontract"}
    skip_suffixes = (".log",)
    for doc in DOCS:
        if not doc.exists():
            continue
        text = doc.read_text(encoding="utf-8")
        for match in pattern.findall(text):
            rel = match.split()[0].rstrip(").,;")
            if rel in skip_exact or any(rel.endswith(s) for s in skip_suffixes):
                continue
            if "*" in rel or "<" in rel or ">" in rel:
                continue
            rel = rel.split(":")[0]
            if "warehouse" in rel or "checkpoints" in rel or "evidence/" in rel:
                continue
            # Object-store keys / URIs (not repo paths). `data` is also a pattern
            # prefix, so `dataset=...` would otherwise false-positive.
            if rel.startswith("dataset=") or rel.startswith("s3a://") or "://" in rel:
                continue
            # Author TODOs / external artefacts not yet dropped into the repo.
            if rel.endswith(".plan.md"):
                continue
            if _resolve_cited(rel) is None:
                errors.append(f"{doc.relative_to(ROOT)}: missing path `{rel}`")
    return errors


REQUIRED_TREE = [
    "BRIEF.md",
    "APPROACH.md",
    "AI_USAGE.md",
    "AGENTS.md",
    "README.md",
    "prompts/INITIAL_PROMPT.md",
    "prompts/REFINED_PROMPT.md",
    "specs/00_OVERVIEW.md",
    "specs/01_BRIEF_ALIGNMENT.md",
    "specs/02_CODING_STANDARDS.md",
    "specs/03_INFRA.md",
    "specs/04_OBSERVABILITY.md",
    "specs/05_PART1_TRANSFORM.md",
    "specs/06_CONTRACTS_SCHEMA_EVOLUTION.md",
    "specs/07_TRIGGERS_RECOVERY.md",
    "specs/08_OPS_RECON_SLA_ALERTING.md",
    "specs/09_ORCHESTRATION_AIRFLOW.md",
    "specs/10_CICD.md",
    "specs/11_GOVERNANCE_SECURITY.md",
    "specs/12_DOCUMENTATION.md",
    "contracts/transactions.odcs.yaml",
    "config/pipeline.yaml",
    "docs/CRITERIA.md",
    "docs/DESIGN.md",
    "docs/STUBS.md",
    "scripts/e2e.sh",
    "scripts/check_state.py",
    "scripts/check_docs.py",
    "src/shared/config.py",
    "src/shared/logging/__init__.py",
    "src/shared/logging/setup.py",
    "src/shared/data_contract/loader.py",
    "src/shared/ingestion/schema_check.py",
    "src/shared/monitoring/reconciliation.py",
    "src/shared/monitoring/sla.py",
    "src/shared/alerting/alerter.py",
    "src/shared/storage/delta_writer.py",
    "src/shared/transformations/validation.py",
    "src/shared/transformations/deduplication.py",
    "src/pipelines/transactions/main.py",
    "src/pipelines/transactions/bronze/ingest.py",
    "src/pipelines/transactions/silver/curate.py",
    "src/pipelines/transactions/gold/publish.py",
    "src/pipelines/transactions/domain/schema.py",
    ".github/workflows/ci.yml",
    ".github/workflows/deploy.yml",
    "airflow/dags/pipeline_docker.py",
    "src/pipelines/transactions/dags/transaction_sweep.py",
    "src/pipelines/transactions/dags/transaction_file_ingest.py",
    "src/pipelines/transactions/dags/transaction_sla_check.py",
    "scripts/airflow_e2e.sh",
    ".env.example",
]


def check_tree() -> list[str]:
    return [f"missing required path {p}" for p in REQUIRED_TREE if not (ROOT / p).exists()]


def check_mermaid() -> list[str]:
    errors = []
    path = ROOT / "APPROACH.md"
    text = path.read_text(encoding="utf-8")
    blocks = re.findall(r"```mermaid\n(.*?)```", text, flags=re.S)
    if len(blocks) < 1:
        errors.append(f"expected >=1 mermaid block in APPROACH.md, found {len(blocks)}")
    for i, block in enumerate(blocks, 1):
        if "flowchart" not in block and "graph" not in block:
            errors.append(f"mermaid block {i}: missing flowchart/graph declaration")
        for line in block.splitlines():
            if re.search(r"\bsubgraph\s+\w+\s+\[", line):
                continue
            if (re.search(r"^\s*[A-Za-z][A-Za-z0-9_]*\s*\[", line) or "-->" in line) and re.search(
                r"\b[A-Za-z]+ [A-Za-z]+\[", line
            ):
                errors.append(f"mermaid block {i}: node id with space: {line.strip()}")
    return errors


def check_spec_sections() -> list[str]:
    errors = []
    specs_dir = ROOT / "specs"
    for path in sorted(specs_dir.glob("*.md")):
        text = path.read_text(encoding="utf-8")
        for heading in SPEC_REQUIRED_HEADINGS:
            # 00_OVERVIEW uses Purpose/Context style; require Purpose + Source at minimum
            # and the standard set for 01+.
            if path.name == "00_OVERVIEW.md" and heading in {
                "## Brief requirements covered",
                "## Decisions",
                "## Specification",
                "## Out of scope",
                "## Verification",
            }:
                continue
            if heading not in text:
                errors.append(f"{path.relative_to(ROOT)}: missing heading {heading}")
    return errors


def check_criterion_coverage_in_specs() -> list[str]:
    errors = []
    specs_text = "\n".join(
        p.read_text(encoding="utf-8") for p in sorted((ROOT / "specs").glob("*.md"))
    )
    for cid in CRITERION_IDS:
        # Match criterion IDs in brief-requirements sections (not only tables).
        if not re.search(rf"(?<!\d){re.escape(cid)}(?!\d)", specs_text):
            errors.append(f"criterion {cid} not referenced in any specs/*.md file")
    return errors


def main() -> int:
    errors = (
        check_criteria_map()
        + check_cited_paths()
        + check_tree()
        + check_mermaid()
        + check_spec_sections()
        + check_criterion_coverage_in_specs()
    )
    if errors:
        print("DOCS_CHECK FAILED:")
        for e in errors:
            print(f"  - {e}")
        return 1
    print("DOCS_CHECK PASSED")
    print("RESULT criteria_map: 1.1-1.9, 2.1-2.11, 3.1-3.9 present PASS")
    print(f"RESULT tree: {len(REQUIRED_TREE)} required paths present PASS")
    print("RESULT mermaid: APPROACH.md syntax sanity PASS (rendering NOT machine-verified)")
    print("RESULT specs: required headings + criterion coverage PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
