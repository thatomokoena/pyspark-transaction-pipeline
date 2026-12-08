import shutil
from pathlib import Path

import pytest

from shared.config import load_config
from shared.logging import configure_logging
from shared.logging.setup import _reset_for_tests
from shared.utils.spark import create_spark

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def _json_logging():
    """Ensure JSON logs hit the current pytest-captured stdout every test."""
    _reset_for_tests()
    configure_logging()
    yield


@pytest.fixture(scope="session")
def spark():
    session = create_spark("transaction-pipeline-tests")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def config():
    return load_config(str(REPO_ROOT / "config" / "pipeline.yaml"))


@pytest.fixture()
def sample_input(tmp_path) -> Path:
    """A private copy of the three sample files so tests can add/alter files without touching data/raw."""
    target = tmp_path / "raw"
    shutil.copytree(REPO_ROOT / "data" / "raw", target)
    return target
