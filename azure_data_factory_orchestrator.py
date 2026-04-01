"""Azure Data Factory orchestration — pipeline definitions, linked services, triggers, copy activities, run monitoring."""

from __future__ import annotations
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class PipelineRunState(Enum):
    QUEUED = "queued"
    IN_PROGRESS = "in_progress"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLING = "cancelling"
    CANCELLED = "cancelled"


class LinkedServiceType(Enum):
    AZURE_BLOB = "azure_blob"
    ADLS_GEN2 = "adls_gen2"
    AZURE_SQL = "azure_sql"
    SQL_SERVER = "sql_server"
    HTTP = "http"
    REST = "rest"
    DATABRICKS = "databricks"
    COSMOS_DB = "cosmos_db"


class TriggerState(Enum):
    STARTED = "started"
    STOPPED = "stopped"
    DISABLED = "disabled"


class CopyActivityStatus(Enum):
    NOT_STARTED = "not_started"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    SKIPPED = "skipped"


class DatasetType(Enum):
    DELIMITED_TEXT = "delimited_text"
    PARQUET = "parquet"
    JSON = "json"
    AZURE_SQL_TABLE = "azure_sql_table"
    DELTA = "delta"
    BINARY = "binary"


@dataclass
class LinkedService:
    service_id: str
    name: str
    service_type: LinkedServiceType
    connection_string: str
    description: str = ""

    def is_storage(self) -> bool:
        return self.service_type in (LinkedServiceType.AZURE_BLOB, LinkedServiceType.ADLS_GEN2)

    def is_database(self) -> bool:
        return self.service_type in (LinkedServiceType.AZURE_SQL, LinkedServiceType.SQL_SERVER)

    def is_databricks(self) -> bool:
        return self.service_type == LinkedServiceType.DATABRICKS


@dataclass
class Dataset:
    dataset_id: str
    name: str
    linked_service_id: str
    dataset_type: DatasetType
    location: str
    schema: Optional[dict] = None

    def has_schema(self) -> bool:
        return self.schema is not None and len(self.schema) > 0

    def is_tabular(self) -> bool:
        return self.dataset_type in (
            DatasetType.AZURE_SQL_TABLE,
            DatasetType.DELIMITED_TEXT,
            DatasetType.PARQUET,
        )


@dataclass
class CopyActivity:
    activity_id: str
    name: str
    source_dataset_id: str
    sink_dataset_id: str
    status: CopyActivityStatus = CopyActivityStatus.NOT_STARTED
    rows_read: int = 0
    rows_written: int = 0
    duration_seconds: int = 0
    error_message: Optional[str] = None

    def throughput_rows_per_sec(self) -> float:
        if self.duration_seconds == 0:
            return 0.0
        return round(self.rows_written / self.duration_seconds, 2)

    def rows_skipped(self) -> int:
        return max(0, self.rows_read - self.rows_written)

    def complete(self, rows_read: int, rows_written: int, duration: int) -> None:
        self.status = CopyActivityStatus.SUCCEEDED
        self.rows_read = rows_read
        self.rows_written = rows_written
        self.duration_seconds = duration

    def fail(self, error: str) -> None:
        self.status = CopyActivityStatus.FAILED
        self.error_message = error


@dataclass
class ScheduleTrigger:
    trigger_id: str
    name: str
    pipeline_name: str
    cron_expression: str
    state: TriggerState = TriggerState.STOPPED
    timezone: str = "UTC"

    def is_active(self) -> bool:
        return self.state == TriggerState.STARTED

    def start(self) -> None:
        self.state = TriggerState.STARTED

    def stop(self) -> None:
        self.state = TriggerState.STOPPED

    def disable(self) -> None:
        self.state = TriggerState.DISABLED


@dataclass
class AdfPipelineDefinition:
    pipeline_id: str
    name: str
    description: str
    activities: list[str] = field(default_factory=list)
    parameters: dict = field(default_factory=dict)

    def activity_count(self) -> int:
        return len(self.activities)

    def has_parameter(self, param_name: str) -> bool:
        return param_name in self.parameters

    def add_activity(self, activity_name: str) -> None:
        if activity_name not in self.activities:
            self.activities.append(activity_name)


@dataclass
class PipelineRun:
    run_id: str
    pipeline_id: str
    state: PipelineRunState = PipelineRunState.QUEUED
    duration_seconds: int = 0
    error_message: Optional[str] = None

    def is_complete(self) -> bool:
        return self.state in (PipelineRunState.SUCCEEDED, PipelineRunState.FAILED, PipelineRunState.CANCELLED)

    def succeeded(self) -> bool:
        return self.state == PipelineRunState.SUCCEEDED

    def failed(self) -> bool:
        return self.state == PipelineRunState.FAILED

    def complete(self, duration_seconds: int) -> None:
        self.state = PipelineRunState.SUCCEEDED
        self.duration_seconds = duration_seconds

    def fail(self, error: str) -> None:
        self.state = PipelineRunState.FAILED
        self.error_message = error


class AzureDataFactoryOrchestrator:
    """Manages ADF pipelines, linked services, datasets, triggers, copy activities, and run history."""

    def __init__(self, factory_name: str):
        self.factory_name = factory_name
        self._linked_services: dict[str, LinkedService] = {}
        self._datasets: dict[str, Dataset] = {}
        self._pipelines: dict[str, AdfPipelineDefinition] = {}
        self._triggers: dict[str, ScheduleTrigger] = {}
        self._copy_activities: dict[str, CopyActivity] = {}
        self._runs: list[PipelineRun] = []

    def add_linked_service(self, service: LinkedService) -> None:
        self._linked_services[service.service_id] = service

    def get_linked_service(self, service_id: str) -> Optional[LinkedService]:
        return self._linked_services.get(service_id)

    def storage_services(self) -> list[LinkedService]:
        return [s for s in self._linked_services.values() if s.is_storage()]

    def database_services(self) -> list[LinkedService]:
        return [s for s in self._linked_services.values() if s.is_database()]

    def databricks_services(self) -> list[LinkedService]:
        return [s for s in self._linked_services.values() if s.is_databricks()]

    def register_dataset(self, dataset: Dataset) -> None:
        self._datasets[dataset.dataset_id] = dataset

    def get_dataset(self, dataset_id: str) -> Optional[Dataset]:
        return self._datasets.get(dataset_id)

    def datasets_for_service(self, linked_service_id: str) -> list[Dataset]:
        return [d for d in self._datasets.values() if d.linked_service_id == linked_service_id]

    def tabular_datasets(self) -> list[Dataset]:
        return [d for d in self._datasets.values() if d.is_tabular()]

    def add_pipeline(self, pipeline: AdfPipelineDefinition) -> None:
        self._pipelines[pipeline.pipeline_id] = pipeline

    def get_pipeline(self, pipeline_id: str) -> Optional[AdfPipelineDefinition]:
        return self._pipelines.get(pipeline_id)

    def add_trigger(self, trigger: ScheduleTrigger) -> None:
        self._triggers[trigger.trigger_id] = trigger

    def get_trigger(self, trigger_id: str) -> Optional[ScheduleTrigger]:
        return self._triggers.get(trigger_id)

    def active_triggers(self) -> list[ScheduleTrigger]:
        return [t for t in self._triggers.values() if t.is_active()]

    def add_copy_activity(self, activity: CopyActivity) -> None:
        self._copy_activities[activity.activity_id] = activity

    def get_copy_activity(self, activity_id: str) -> Optional[CopyActivity]:
        return self._copy_activities.get(activity_id)

    def successful_copy_activities(self) -> list[CopyActivity]:
        return [a for a in self._copy_activities.values() if a.status == CopyActivityStatus.SUCCEEDED]

    def failed_copy_activities(self) -> list[CopyActivity]:
        return [a for a in self._copy_activities.values() if a.status == CopyActivityStatus.FAILED]

    def log_run(self, run: PipelineRun) -> None:
        self._runs.append(run)

    def runs_for_pipeline(self, pipeline_id: str) -> list[PipelineRun]:
        return [r for r in self._runs if r.pipeline_id == pipeline_id]

    def successful_runs(self) -> list[PipelineRun]:
        return [r for r in self._runs if r.succeeded()]

    def failed_runs(self) -> list[PipelineRun]:
        return [r for r in self._runs if r.failed()]

    def run_success_rate(self) -> float:
        if not self._runs:
            return 0.0
        return round(len(self.successful_runs()) / len(self._runs) * 100, 1)

    def total_rows_copied(self) -> int:
        return sum(a.rows_written for a in self._copy_activities.values())

    def factory_summary(self) -> dict:
        return {
            "factory": self.factory_name,
            "linked_services": len(self._linked_services),
            "storage_services": len(self.storage_services()),
            "database_services": len(self.database_services()),
            "datasets": len(self._datasets),
            "pipelines": len(self._pipelines),
            "active_triggers": len(self.active_triggers()),
            "copy_activities": len(self._copy_activities),
            "failed_copy_activities": len(self.failed_copy_activities()),
            "pipeline_runs": len(self._runs),
            "run_success_rate": self.run_success_rate(),
            "total_rows_copied": self.total_rows_copied(),
        }
