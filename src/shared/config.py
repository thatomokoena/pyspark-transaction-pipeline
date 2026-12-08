"""Shared YAML config loader for pipelines and ops CLIs."""

from __future__ import annotations

from pathlib import Path

import yaml


def load_config(path: str) -> dict:
    cfg_path = Path(path).resolve()
    with cfg_path.open(encoding="utf-8") as stream:
        config = yaml.safe_load(stream)
    # Resolve the contract path once, relative to the repo root (parent of config/).
    contract = Path(config["paths"]["contract"])
    if not contract.is_absolute():
        config["paths"]["contract"] = str((cfg_path.parent.parent / contract).resolve())
    return config
