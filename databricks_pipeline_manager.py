"""Databricks pipeline management — job scheduling, cluster config, Delta Lake table registry, medallion architecture layers."""

from __future__ import annotations
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class MedallionLayer(Enum):
    BRONZE = "bronze"
    SILVER = "silver"
    GOLD = "gold"


class JobStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


class ClusterMode(Enum):
    SINGLE_NODE = "single_node"
    STANDARD = "standard"
    HIGH_CONCURRENCY = "high_concurrency"


class TriggerType(Enum):
    MANUAL = "manual"
    SCHEDULED = "scheduled"
    FILE_ARRIVAL = "file_arrival"
    CONTINUOUS = "continuous"


class DeltaTableFormat(Enum):
    DELTA = "delta"
    PARQUET = "parquet"
    CSV = "csv"
    JSON = "json"


@dataclass
class ClusterConfig:
    cluster_id: str
    name: str
    mode: ClusterMode
    num_workers: int = 2
    driver_node_type: str = "Standard_DS3_v2"
    worker_node_type: str = "Standard_DS3_v2"
    autoscale_min: int = 1
    autoscale_max: int = 8
    auto_terminate_minutes: int = 30

    def is_autoscaling(self) -> bool:
        return self.autoscale_max > self.autoscale_min

    def is_single_node(self) -> bool:
        return self.mode == ClusterMode.SINGLE_NODE

    def effective_workers(self) -> int:
        return 0 if self.is_single_node() else self.num_workers


@dataclass
class DeltaTable:
    table_id: str
    name: str
    layer: MedallionLayer
    schema_name: str
    location: str
    format: DeltaTableFormat = DeltaTableFormat.DELTA
    partition_columns: list[str] = field(default_factory=list)
    row_count: int = 0

    def full_name(self) -> str:
        return f"{self.schema_name}.{self.name}"

    def is_partitioned(self) -> bool:
        return len(self.partition_columns) > 0

    def is_delta(self) -> bool:
        return self.format == DeltaTableFormat.DELTA

    def layer_path(self) -> str:
        return f"{self.location}/{self.layer.value}/{self.name}"


@dataclass
class PipelineJob:
    job_id: str
    name: str
    notebook_path: str
    cluster_id: str
    trigger_type: TriggerType
    target_layer: MedallionLayer
    status: JobStatus = JobStatus.PENDING
    last_run_duration_seconds: int = 0
    retry_on_failure: bool = True
    max_retries: int = 2
    error_message: Optional[str] = None

    def is_running(self) -> bool:
        return self.status == JobStatus.RUNNING

    def succeeded(self) -> bool:
        return self.status == JobStatus.SUCCEEDED

    def failed(self) -> bool:
        return self.status == JobStatus.FAILED

    def complete(self, duration_seconds: int) -> None:
        self.status = JobStatus.SUCCEEDED
        self.last_run_duration_seconds = duration_seconds
        self.error_message = None

    def fail(self, error: str) -> None:
        self.status = JobStatus.FAILED
        self.error_message = error

    def start(self) -> None:
        self.status = JobStatus.RUNNING


@dataclass
class PipelineRun:
    run_id: str
    job_id: str
    rows_read: int = 0
    rows_written: int = 0
    rows_rejected: int = 0
    duration_seconds: int = 0

    def rejection_rate_pct(self) -> float:
        if self.rows_read == 0:
            return 0.0
        return round(self.rows_rejected / self.rows_read * 100, 2)

    def write_success_rate_pct(self) -> float:
        if self.rows_read == 0:
            return 0.0
        return round(self.rows_written / self.rows_read * 100, 2)


class DatabricksPipelineManager:
    """Manages Databricks jobs, clusters, Delta Lake tables, and medallion architecture layers."""

    def __init__(self, workspace_name: str):
        self.workspace_name = workspace_name
        self._clusters: dict[str, ClusterConfig] = {}
        self._tables: dict[str, DeltaTable] = {}
        self._jobs: dict[str, PipelineJob] = {}
        self._runs: list[PipelineRun] = []

    def register_cluster(self, cluster: ClusterConfig) -> None:
        self._clusters[cluster.cluster_id] = cluster

    def get_cluster(self, cluster_id: str) -> Optional[ClusterConfig]:
        return self._clusters.get(cluster_id)

    def autoscaling_clusters(self) -> list[ClusterConfig]:
        return [c for c in self._clusters.values() if c.is_autoscaling()]

    def register_table(self, table: DeltaTable) -> None:
        self._tables[table.table_id] = table

    def get_table(self, table_id: str) -> Optional[DeltaTable]:
        return self._tables.get(table_id)

    def tables_in_layer(self, layer: MedallionLayer) -> list[DeltaTable]:
        return [t for t in self._tables.values() if t.layer == layer]

    def delta_tables(self) -> list[DeltaTable]:
        return [t for t in self._tables.values() if t.is_delta()]

    def partitioned_tables(self) -> list[DeltaTable]:
        return [t for t in self._tables.values() if t.is_partitioned()]

    def register_job(self, job: PipelineJob) -> None:
        self._jobs[job.job_id] = job

    def get_job(self, job_id: str) -> Optional[PipelineJob]:
        return self._jobs.get(job_id)

    def jobs_for_layer(self, layer: MedallionLayer) -> list[PipelineJob]:
        return [j for j in self._jobs.values() if j.target_layer == layer]

    def running_jobs(self) -> list[PipelineJob]:
        return [j for j in self._jobs.values() if j.is_running()]

    def failed_jobs(self) -> list[PipelineJob]:
        return [j for j in self._jobs.values() if j.failed()]

    def successful_jobs(self) -> list[PipelineJob]:
        return [j for j in self._jobs.values() if j.succeeded()]

    def job_success_rate(self) -> float:
        if not self._jobs:
            return 0.0
        return round(len(self.successful_jobs()) / len(self._jobs) * 100, 1)

    def log_run(self, run: PipelineRun) -> None:
        self._runs.append(run)

    def runs_for_job(self, job_id: str) -> list[PipelineRun]:
        return [r for r in self._runs if r.job_id == job_id]

    def total_rows_processed(self) -> int:
        return sum(r.rows_written for r in self._runs)

    def workspace_summary(self) -> dict:
        return {
            "workspace": self.workspace_name,
            "clusters": len(self._clusters),
            "autoscaling_clusters": len(self.autoscaling_clusters()),
            "delta_tables": len(self.delta_tables()),
            "bronze_tables": len(self.tables_in_layer(MedallionLayer.BRONZE)),
            "silver_tables": len(self.tables_in_layer(MedallionLayer.SILVER)),
            "gold_tables": len(self.tables_in_layer(MedallionLayer.GOLD)),
            "jobs": len(self._jobs),
            "failed_jobs": len(self.failed_jobs()),
            "job_success_rate": self.job_success_rate(),
            "total_pipeline_runs": len(self._runs),
            "total_rows_processed": self.total_rows_processed(),
        }
