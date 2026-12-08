"""Shared DockerOperator factory for the transaction pipeline image.

CRITERIA: 2.1 / 2.2 — Airflow schedules; the existing app image runs Spark.
"""

from __future__ import annotations

import os

from docker.types import Mount

from airflow.providers.docker.operators.docker import DockerOperator

PIPELINE_IMAGE = os.environ.get("PIPELINE_IMAGE", "pyspark-transaction-pipeline-app:latest")
HOST_PROJECT_DIR = os.environ.get("HOST_PROJECT_DIR", "/opt/airflow/project")
# Must share the compose network so the worker can reach MinIO as `minio:9000`.
PIPELINE_DOCKER_NETWORK = os.environ.get(
    "PIPELINE_DOCKER_NETWORK",
    "pyspark-transaction-pipeline_default",
)


def _require_env(name: str) -> str:
    value = os.environ.get(name)
    if value is None or not str(value).strip():
        raise RuntimeError(f"{name} is required for pipeline DockerOperator / MinIO S3A")
    return str(value).strip()


def pipeline_mounts() -> list[Mount]:
    """Bind-mount the same paths the compose `app` service uses."""
    return [
        Mount(source=f"{HOST_PROJECT_DIR}/data", target="/app/data", type="bind"),
        Mount(
            source=f"{HOST_PROJECT_DIR}/config", target="/app/config", type="bind", read_only=True
        ),
        Mount(
            source=f"{HOST_PROJECT_DIR}/contracts",
            target="/app/contracts",
            type="bind",
            read_only=True,
        ),
    ]


def pipeline_docker_op(task_id: str, command: str, **kwargs) -> DockerOperator:
    """Run a command inside the pipeline image via the host Docker daemon."""
    return DockerOperator(
        task_id=task_id,
        image=PIPELINE_IMAGE,
        api_version="auto",
        auto_remove="success",
        command=command,
        docker_url="unix://var/run/docker.sock",
        network_mode=PIPELINE_DOCKER_NETWORK,
        mounts=pipeline_mounts(),
        working_dir="/app",
        environment={
            "PYTHONPATH": "/app/src",
            "MINIO_ENDPOINT": _require_env("MINIO_ENDPOINT"),
            "MINIO_ACCESS_KEY": _require_env("MINIO_ACCESS_KEY"),
            "MINIO_SECRET_KEY": _require_env("MINIO_SECRET_KEY"),
        },
        mount_tmp_dir=False,
        **kwargs,
    )
