"""Tests for Azure Databricks Transformation POC — DatabricksPipelineManager, AzureDataFactoryOrchestrator, DataWarehouseModeller."""

import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))

import pytest
from databricks_pipeline_manager import (
    DatabricksPipelineManager,
    ClusterConfig, ClusterMode,
    DeltaTable, MedallionLayer, DeltaTableFormat,
    PipelineJob, JobStatus, TriggerType,
    PipelineRun,
)
from azure_data_factory_orchestrator import (
    AzureDataFactoryOrchestrator,
    LinkedService, LinkedServiceType,
    Dataset, DatasetType,
    CopyActivity, CopyActivityStatus,
    ScheduleTrigger, TriggerState,
    AdfPipelineDefinition,
    PipelineRun as AdfPipelineRun, PipelineRunState,
)
from data_warehouse_modeller import (
    DataWarehouseModeller,
    DimensionTable, ScdType, DimensionStatus,
    DimensionColumn,
    FactTable, FactGrain, ReportingDomain,
    SurrogateKeyBatch,
    DataQualityGate, DataQualityResult, DataQualityCheckType,
)


# ──────────────────────────────────────────────────────────────
# Fixtures
# ──────────────────────────────────────────────────────────────

@pytest.fixture
def manager():
    return DatabricksPipelineManager("test-workspace")


@pytest.fixture
def standard_cluster():
    return ClusterConfig(
        cluster_id="cls-001",
        name="standard-cluster",
        mode=ClusterMode.STANDARD,
        num_workers=4,
        autoscale_min=2,
        autoscale_max=8,
    )


@pytest.fixture
def single_node_cluster():
    return ClusterConfig(
        cluster_id="cls-002",
        name="single-node",
        mode=ClusterMode.SINGLE_NODE,
        num_workers=0,
        autoscale_min=1,
        autoscale_max=1,
    )


@pytest.fixture
def bronze_table():
    return DeltaTable(
        table_id="tbl-001",
        name="raw_orders",
        layer=MedallionLayer.BRONZE,
        schema_name="bronze",
        location="abfss://data@account.dfs.core.windows.net",
        partition_columns=["ingest_date"],
    )


@pytest.fixture
def gold_table():
    return DeltaTable(
        table_id="tbl-002",
        name="orders_summary",
        layer=MedallionLayer.GOLD,
        schema_name="gold",
        location="abfss://data@account.dfs.core.windows.net",
        format=DeltaTableFormat.PARQUET,
    )


@pytest.fixture
def pipeline_job():
    return PipelineJob(
        job_id="job-001",
        name="bronze-ingest",
        notebook_path="/pipelines/bronze/ingest_orders",
        cluster_id="cls-001",
        trigger_type=TriggerType.SCHEDULED,
        target_layer=MedallionLayer.BRONZE,
    )


@pytest.fixture
def adf():
    return AzureDataFactoryOrchestrator("test-adf")


@pytest.fixture
def adls_service():
    return LinkedService(
        service_id="ls-001",
        name="adls-gen2",
        service_type=LinkedServiceType.ADLS_GEN2,
        connection_string="DefaultEndpointsProtocol=https;AccountName=myaccount",
    )


@pytest.fixture
def sql_service():
    return LinkedService(
        service_id="ls-002",
        name="azure-sql",
        service_type=LinkedServiceType.AZURE_SQL,
        connection_string="Server=myserver.database.windows.net",
    )


@pytest.fixture
def source_dataset(adls_service):
    return Dataset(
        dataset_id="ds-001",
        name="raw_orders_csv",
        linked_service_id=adls_service.service_id,
        dataset_type=DatasetType.DELIMITED_TEXT,
        location="/raw/orders/",
        schema={"order_id": "string", "amount": "decimal"},
    )


@pytest.fixture
def sink_dataset(adls_service):
    return Dataset(
        dataset_id="ds-002",
        name="bronze_orders_delta",
        linked_service_id=adls_service.service_id,
        dataset_type=DatasetType.DELTA,
        location="/bronze/orders/",
    )


@pytest.fixture
def copy_activity():
    return CopyActivity(
        activity_id="ca-001",
        name="copy-orders",
        source_dataset_id="ds-001",
        sink_dataset_id="ds-002",
    )


@pytest.fixture
def schedule_trigger():
    return ScheduleTrigger(
        trigger_id="trg-001",
        name="daily-ingest",
        pipeline_name="orders-pipeline",
        cron_expression="0 2 * * *",
    )


@pytest.fixture
def adf_pipeline():
    return AdfPipelineDefinition(
        pipeline_id="pl-001",
        name="orders-pipeline",
        description="Daily orders ingestion",
        activities=["copy-orders"],
        parameters={"env": "prod", "batch_size": 10000},
    )


@pytest.fixture
def modeller():
    return DataWarehouseModeller("test-dwh")


@pytest.fixture
def dim_customer():
    return DimensionTable(
        dim_id="dim-001",
        name="dim_customer",
        scd_type=ScdType.TYPE2,
        natural_key_columns=["customer_id"],
        tracked_columns=["name", "email", "segment"],
    )


@pytest.fixture
def dim_product():
    return DimensionTable(
        dim_id="dim-002",
        name="dim_product",
        scd_type=ScdType.TYPE1,
        natural_key_columns=["product_id", "sku"],
        tracked_columns=["name"],
    )


@pytest.fixture
def fact_sales():
    fact = FactTable(
        fact_id="fact-001",
        name="fact_sales",
        grain=FactGrain.TRANSACTION,
        domain=ReportingDomain.SALES,
    )
    fact.add_dimension_key("customer_sk")
    fact.add_dimension_key("product_sk")
    fact.add_measure("amount")
    fact.add_measure("quantity")
    return fact


@pytest.fixture
def surrogate_batch():
    return SurrogateKeyBatch(
        batch_id="skb-001",
        table_name="dim_customer",
        keys_generated=1000,
        start_key=1,
        end_key=1000,
    )


@pytest.fixture
def quality_gate():
    return DataQualityGate(
        gate_id="dq-001",
        table_name="fact_sales",
        check_type=DataQualityCheckType.NULL_CHECK,
        column_name="customer_sk",
        rows_checked=10000,
        rows_failed=0,
        threshold_pct=0.5,
        result=DataQualityResult.PASSED,
    )


# ──────────────────────────────────────────────────────────────
# ClusterConfig tests
# ──────────────────────────────────────────────────────────────

class TestClusterConfig:
    def test_standard_cluster_is_autoscaling(self, standard_cluster):
        assert standard_cluster.is_autoscaling() is True

    def test_single_node_not_autoscaling(self, single_node_cluster):
        assert single_node_cluster.is_autoscaling() is False

    def test_single_node_mode(self, single_node_cluster):
        assert single_node_cluster.is_single_node() is True

    def test_standard_not_single_node(self, standard_cluster):
        assert standard_cluster.is_single_node() is False

    def test_effective_workers_standard(self, standard_cluster):
        assert standard_cluster.effective_workers() == 4

    def test_effective_workers_single_node(self, single_node_cluster):
        assert single_node_cluster.effective_workers() == 0

    def test_cluster_id(self, standard_cluster):
        assert standard_cluster.cluster_id == "cls-001"


# ──────────────────────────────────────────────────────────────
# DeltaTable tests
# ──────────────────────────────────────────────────────────────

class TestDeltaTable:
    def test_full_name(self, bronze_table):
        assert bronze_table.full_name() == "bronze.raw_orders"

    def test_is_partitioned(self, bronze_table):
        assert bronze_table.is_partitioned() is True

    def test_not_partitioned(self, gold_table):
        assert gold_table.is_partitioned() is False

    def test_is_delta(self, bronze_table):
        assert bronze_table.is_delta() is True

    def test_parquet_not_delta(self, gold_table):
        assert gold_table.is_delta() is False

    def test_layer_path(self, bronze_table):
        assert "bronze" in bronze_table.layer_path()
        assert "raw_orders" in bronze_table.layer_path()

    def test_bronze_layer(self, bronze_table):
        assert bronze_table.layer == MedallionLayer.BRONZE

    def test_gold_layer(self, gold_table):
        assert gold_table.layer == MedallionLayer.GOLD


# ──────────────────────────────────────────────────────────────
# PipelineJob tests
# ──────────────────────────────────────────────────────────────

class TestPipelineJob:
    def test_initial_status_pending(self, pipeline_job):
        assert pipeline_job.status == JobStatus.PENDING

    def test_start(self, pipeline_job):
        pipeline_job.start()
        assert pipeline_job.is_running() is True

    def test_complete(self, pipeline_job):
        pipeline_job.complete(300)
        assert pipeline_job.succeeded() is True
        assert pipeline_job.last_run_duration_seconds == 300

    def test_fail(self, pipeline_job):
        pipeline_job.fail("OOM error")
        assert pipeline_job.failed() is True
        assert pipeline_job.error_message == "OOM error"

    def test_complete_clears_error(self, pipeline_job):
        pipeline_job.fail("error")
        pipeline_job.complete(120)
        assert pipeline_job.error_message is None

    def test_target_layer(self, pipeline_job):
        assert pipeline_job.target_layer == MedallionLayer.BRONZE


# ──────────────────────────────────────────────────────────────
# PipelineRun (Databricks) tests
# ──────────────────────────────────────────────────────────────

class TestDatabricksPipelineRun:
    def test_rejection_rate_zero(self):
        run = PipelineRun("run-001", "job-001", rows_read=1000, rows_written=990, rows_rejected=0)
        assert run.rejection_rate_pct() == 0.0

    def test_rejection_rate_nonzero(self):
        run = PipelineRun("run-002", "job-001", rows_read=1000, rows_written=950, rows_rejected=50)
        assert run.rejection_rate_pct() == 5.0

    def test_write_success_rate(self):
        run = PipelineRun("run-003", "job-001", rows_read=1000, rows_written=980)
        assert run.write_success_rate_pct() == 98.0

    def test_zero_rows_read(self):
        run = PipelineRun("run-004", "job-001", rows_read=0)
        assert run.rejection_rate_pct() == 0.0
        assert run.write_success_rate_pct() == 0.0


# ──────────────────────────────────────────────────────────────
# DatabricksPipelineManager tests
# ──────────────────────────────────────────────────────────────

class TestDatabricksPipelineManager:
    def test_register_and_get_cluster(self, manager, standard_cluster):
        manager.register_cluster(standard_cluster)
        assert manager.get_cluster("cls-001") == standard_cluster

    def test_autoscaling_clusters(self, manager, standard_cluster, single_node_cluster):
        manager.register_cluster(standard_cluster)
        manager.register_cluster(single_node_cluster)
        assert len(manager.autoscaling_clusters()) == 1

    def test_register_and_get_table(self, manager, bronze_table):
        manager.register_table(bronze_table)
        assert manager.get_table("tbl-001") == bronze_table

    def test_tables_in_layer(self, manager, bronze_table, gold_table):
        manager.register_table(bronze_table)
        manager.register_table(gold_table)
        bronze = manager.tables_in_layer(MedallionLayer.BRONZE)
        assert len(bronze) == 1
        assert bronze[0].name == "raw_orders"

    def test_delta_tables(self, manager, bronze_table, gold_table):
        manager.register_table(bronze_table)
        manager.register_table(gold_table)
        deltas = manager.delta_tables()
        assert len(deltas) == 1
        assert deltas[0].table_id == "tbl-001"

    def test_partitioned_tables(self, manager, bronze_table, gold_table):
        manager.register_table(bronze_table)
        manager.register_table(gold_table)
        assert len(manager.partitioned_tables()) == 1

    def test_register_and_get_job(self, manager, pipeline_job):
        manager.register_job(pipeline_job)
        assert manager.get_job("job-001") == pipeline_job

    def test_jobs_for_layer(self, manager, pipeline_job):
        manager.register_job(pipeline_job)
        jobs = manager.jobs_for_layer(MedallionLayer.BRONZE)
        assert len(jobs) == 1

    def test_running_jobs(self, manager, pipeline_job):
        pipeline_job.start()
        manager.register_job(pipeline_job)
        assert len(manager.running_jobs()) == 1

    def test_failed_jobs(self, manager, pipeline_job):
        pipeline_job.fail("error")
        manager.register_job(pipeline_job)
        assert len(manager.failed_jobs()) == 1

    def test_job_success_rate(self, manager, pipeline_job):
        pipeline_job.complete(100)
        manager.register_job(pipeline_job)
        assert manager.job_success_rate() == 100.0

    def test_job_success_rate_zero_jobs(self, manager):
        assert manager.job_success_rate() == 0.0

    def test_log_run_and_total_rows(self, manager, pipeline_job):
        manager.register_job(pipeline_job)
        run = PipelineRun("run-001", "job-001", rows_written=5000)
        manager.log_run(run)
        assert manager.total_rows_processed() == 5000

    def test_runs_for_job(self, manager):
        run1 = PipelineRun("r1", "job-001", rows_written=100)
        run2 = PipelineRun("r2", "job-002", rows_written=200)
        manager.log_run(run1)
        manager.log_run(run2)
        assert len(manager.runs_for_job("job-001")) == 1

    def test_workspace_summary(self, manager, standard_cluster, bronze_table, pipeline_job):
        manager.register_cluster(standard_cluster)
        manager.register_table(bronze_table)
        pipeline_job.complete(60)
        manager.register_job(pipeline_job)
        s = manager.workspace_summary()
        assert s["workspace"] == "test-workspace"
        assert s["clusters"] == 1
        assert s["bronze_tables"] == 1
        assert s["job_success_rate"] == 100.0


# ──────────────────────────────────────────────────────────────
# LinkedService tests
# ──────────────────────────────────────────────────────────────

class TestLinkedService:
    def test_is_storage(self, adls_service):
        assert adls_service.is_storage() is True

    def test_sql_is_database(self, sql_service):
        assert sql_service.is_database() is True

    def test_adls_not_database(self, adls_service):
        assert adls_service.is_database() is False

    def test_databricks_service(self):
        svc = LinkedService("ls-003", "databricks-ws", LinkedServiceType.DATABRICKS, "https://adb-xxx.azuredatabricks.net")
        assert svc.is_databricks() is True

    def test_blob_is_storage(self):
        svc = LinkedService("ls-004", "blob", LinkedServiceType.AZURE_BLOB, "conn-str")
        assert svc.is_storage() is True


# ──────────────────────────────────────────────────────────────
# Dataset tests
# ──────────────────────────────────────────────────────────────

class TestDataset:
    def test_has_schema(self, source_dataset):
        assert source_dataset.has_schema() is True

    def test_no_schema(self, sink_dataset):
        assert sink_dataset.has_schema() is False

    def test_is_tabular(self, source_dataset):
        assert source_dataset.is_tabular() is True

    def test_delta_not_tabular(self, sink_dataset):
        assert sink_dataset.is_tabular() is False


# ──────────────────────────────────────────────────────────────
# CopyActivity tests
# ──────────────────────────────────────────────────────────────

class TestCopyActivity:
    def test_initial_status(self, copy_activity):
        assert copy_activity.status == CopyActivityStatus.NOT_STARTED

    def test_complete(self, copy_activity):
        copy_activity.complete(10000, 9800, 120)
        assert copy_activity.status == CopyActivityStatus.SUCCEEDED
        assert copy_activity.rows_written == 9800

    def test_throughput(self, copy_activity):
        copy_activity.complete(10000, 9800, 100)
        assert copy_activity.throughput_rows_per_sec() == 98.0

    def test_rows_skipped(self, copy_activity):
        copy_activity.complete(10000, 9800, 120)
        assert copy_activity.rows_skipped() == 200

    def test_fail(self, copy_activity):
        copy_activity.fail("Sink write error")
        assert copy_activity.status == CopyActivityStatus.FAILED
        assert copy_activity.error_message == "Sink write error"

    def test_zero_duration_throughput(self, copy_activity):
        assert copy_activity.throughput_rows_per_sec() == 0.0


# ──────────────────────────────────────────────────────────────
# ScheduleTrigger tests
# ──────────────────────────────────────────────────────────────

class TestScheduleTrigger:
    def test_initial_stopped(self, schedule_trigger):
        assert schedule_trigger.is_active() is False

    def test_start(self, schedule_trigger):
        schedule_trigger.start()
        assert schedule_trigger.is_active() is True

    def test_stop(self, schedule_trigger):
        schedule_trigger.start()
        schedule_trigger.stop()
        assert schedule_trigger.state == TriggerState.STOPPED

    def test_disable(self, schedule_trigger):
        schedule_trigger.disable()
        assert schedule_trigger.state == TriggerState.DISABLED


# ──────────────────────────────────────────────────────────────
# AdfPipelineDefinition tests
# ──────────────────────────────────────────────────────────────

class TestAdfPipelineDefinition:
    def test_activity_count(self, adf_pipeline):
        assert adf_pipeline.activity_count() == 1

    def test_add_activity(self, adf_pipeline):
        adf_pipeline.add_activity("transform-orders")
        assert adf_pipeline.activity_count() == 2

    def test_add_duplicate_activity(self, adf_pipeline):
        adf_pipeline.add_activity("copy-orders")
        assert adf_pipeline.activity_count() == 1

    def test_has_parameter(self, adf_pipeline):
        assert adf_pipeline.has_parameter("env") is True
        assert adf_pipeline.has_parameter("missing") is False


# ──────────────────────────────────────────────────────────────
# AdfPipelineRun tests
# ──────────────────────────────────────────────────────────────

class TestAdfPipelineRun:
    def test_initial_queued(self):
        run = AdfPipelineRun("run-001", "pl-001")
        assert run.state == PipelineRunState.QUEUED

    def test_complete(self):
        run = AdfPipelineRun("run-001", "pl-001")
        run.complete(600)
        assert run.succeeded() is True
        assert run.duration_seconds == 600

    def test_fail(self):
        run = AdfPipelineRun("run-001", "pl-001")
        run.fail("timeout")
        assert run.failed() is True

    def test_is_complete_on_success(self):
        run = AdfPipelineRun("run-001", "pl-001")
        run.complete(300)
        assert run.is_complete() is True

    def test_not_complete_when_queued(self):
        run = AdfPipelineRun("run-001", "pl-001")
        assert run.is_complete() is False


# ──────────────────────────────────────────────────────────────
# AzureDataFactoryOrchestrator tests
# ──────────────────────────────────────────────────────────────

class TestAzureDataFactoryOrchestrator:
    def test_add_and_get_linked_service(self, adf, adls_service):
        adf.add_linked_service(adls_service)
        assert adf.get_linked_service("ls-001") == adls_service

    def test_storage_services(self, adf, adls_service, sql_service):
        adf.add_linked_service(adls_service)
        adf.add_linked_service(sql_service)
        assert len(adf.storage_services()) == 1

    def test_database_services(self, adf, adls_service, sql_service):
        adf.add_linked_service(adls_service)
        adf.add_linked_service(sql_service)
        assert len(adf.database_services()) == 1

    def test_register_dataset(self, adf, source_dataset):
        adf.register_dataset(source_dataset)
        assert adf.get_dataset("ds-001") == source_dataset

    def test_datasets_for_service(self, adf, source_dataset, sink_dataset):
        adf.register_dataset(source_dataset)
        adf.register_dataset(sink_dataset)
        ds = adf.datasets_for_service("ls-001")
        assert len(ds) == 2

    def test_tabular_datasets(self, adf, source_dataset, sink_dataset):
        adf.register_dataset(source_dataset)
        adf.register_dataset(sink_dataset)
        assert len(adf.tabular_datasets()) == 1

    def test_add_pipeline(self, adf, adf_pipeline):
        adf.add_pipeline(adf_pipeline)
        assert adf.get_pipeline("pl-001") == adf_pipeline

    def test_add_and_get_trigger(self, adf, schedule_trigger):
        adf.add_trigger(schedule_trigger)
        assert adf.get_trigger("trg-001") == schedule_trigger

    def test_active_triggers(self, adf, schedule_trigger):
        schedule_trigger.start()
        adf.add_trigger(schedule_trigger)
        assert len(adf.active_triggers()) == 1

    def test_no_active_triggers_when_stopped(self, adf, schedule_trigger):
        adf.add_trigger(schedule_trigger)
        assert len(adf.active_triggers()) == 0

    def test_add_copy_activity(self, adf, copy_activity):
        adf.add_copy_activity(copy_activity)
        assert adf.get_copy_activity("ca-001") == copy_activity

    def test_successful_copy_activities(self, adf, copy_activity):
        copy_activity.complete(1000, 1000, 30)
        adf.add_copy_activity(copy_activity)
        assert len(adf.successful_copy_activities()) == 1

    def test_failed_copy_activities(self, adf, copy_activity):
        copy_activity.fail("network error")
        adf.add_copy_activity(copy_activity)
        assert len(adf.failed_copy_activities()) == 1

    def test_total_rows_copied(self, adf, copy_activity):
        copy_activity.complete(5000, 4900, 60)
        adf.add_copy_activity(copy_activity)
        assert adf.total_rows_copied() == 4900

    def test_run_success_rate(self, adf):
        r1 = AdfPipelineRun("r1", "pl-001")
        r1.complete(60)
        r2 = AdfPipelineRun("r2", "pl-001")
        r2.fail("error")
        adf.log_run(r1)
        adf.log_run(r2)
        assert adf.run_success_rate() == 50.0

    def test_run_success_rate_no_runs(self, adf):
        assert adf.run_success_rate() == 0.0

    def test_runs_for_pipeline(self, adf):
        r1 = AdfPipelineRun("r1", "pl-001")
        r2 = AdfPipelineRun("r2", "pl-002")
        adf.log_run(r1)
        adf.log_run(r2)
        assert len(adf.runs_for_pipeline("pl-001")) == 1

    def test_factory_summary(self, adf, adls_service, adf_pipeline, copy_activity, schedule_trigger):
        copy_activity.complete(10000, 9800, 120)
        schedule_trigger.start()
        adf.add_linked_service(adls_service)
        adf.add_pipeline(adf_pipeline)
        adf.add_copy_activity(copy_activity)
        adf.add_trigger(schedule_trigger)
        s = adf.factory_summary()
        assert s["factory"] == "test-adf"
        assert s["active_triggers"] == 1
        assert s["total_rows_copied"] == 9800


# ──────────────────────────────────────────────────────────────
# DimensionTable tests
# ──────────────────────────────────────────────────────────────

class TestDimensionTable:
    def test_is_scd2(self, dim_customer):
        assert dim_customer.is_scd2() is True

    def test_scd1_not_scd2(self, dim_product):
        assert dim_product.is_scd2() is False

    def test_is_active(self, dim_customer):
        assert dim_customer.is_active() is True

    def test_expired_not_active(self):
        dim = DimensionTable("d", "dim_x", ScdType.TYPE2, ["id"], ["col"], status=DimensionStatus.EXPIRED)
        assert dim.is_active() is False

    def test_tracked_column_count(self, dim_customer):
        assert dim_customer.tracked_column_count() == 3

    def test_composite_key(self, dim_product):
        assert dim_product.has_composite_key() is True

    def test_single_key_not_composite(self, dim_customer):
        assert dim_customer.has_composite_key() is False


# ──────────────────────────────────────────────────────────────
# DimensionColumn tests
# ──────────────────────────────────────────────────────────────

class TestDimensionColumn:
    def test_is_required(self):
        col = DimensionColumn("order_id", "string", is_nullable=False)
        assert col.is_required() is True

    def test_nullable_not_required(self):
        col = DimensionColumn("notes", "string", is_nullable=True)
        assert col.is_required() is False

    def test_scd_tracked_triggers_scd2(self):
        col = DimensionColumn("email", "string", is_scd_tracked=True)
        assert col.changes_trigger_scd2() is True

    def test_not_tracked(self):
        col = DimensionColumn("id", "string", is_scd_tracked=False)
        assert col.changes_trigger_scd2() is False


# ──────────────────────────────────────────────────────────────
# FactTable tests
# ──────────────────────────────────────────────────────────────

class TestFactTable:
    def test_is_valid(self, fact_sales):
        assert fact_sales.is_valid() is True

    def test_empty_fact_not_valid(self):
        fact = FactTable("f", "fact_empty", FactGrain.TRANSACTION, ReportingDomain.FINANCE)
        assert fact.is_valid() is False

    def test_measure_count(self, fact_sales):
        assert fact_sales.measure_count() == 2

    def test_dimension_key_count(self, fact_sales):
        assert fact_sales.dimension_key_count() == 2

    def test_add_duplicate_key(self, fact_sales):
        fact_sales.add_dimension_key("customer_sk")
        assert fact_sales.dimension_key_count() == 2

    def test_add_duplicate_measure(self, fact_sales):
        fact_sales.add_measure("amount")
        assert fact_sales.measure_count() == 2

    def test_grain(self, fact_sales):
        assert fact_sales.grain == FactGrain.TRANSACTION

    def test_domain(self, fact_sales):
        assert fact_sales.domain == ReportingDomain.SALES


# ──────────────────────────────────────────────────────────────
# SurrogateKeyBatch tests
# ──────────────────────────────────────────────────────────────

class TestSurrogateKeyBatch:
    def test_key_range_size(self, surrogate_batch):
        assert surrogate_batch.key_range_size() == 1000

    def test_is_consistent(self, surrogate_batch):
        assert surrogate_batch.is_consistent() is True

    def test_inconsistent_batch(self):
        batch = SurrogateKeyBatch("b2", "dim_product", keys_generated=500, start_key=1, end_key=1000)
        assert batch.is_consistent() is False


# ──────────────────────────────────────────────────────────────
# DataQualityGate tests
# ──────────────────────────────────────────────────────────────

class TestDataQualityGate:
    def test_passed(self, quality_gate):
        assert quality_gate.passed() is True

    def test_not_failed(self, quality_gate):
        assert quality_gate.failed() is False

    def test_failure_rate_zero(self, quality_gate):
        assert quality_gate.failure_rate_pct() == 0.0

    def test_failure_rate_nonzero(self):
        gate = DataQualityGate(
            "g2", "fact_sales", DataQualityCheckType.NULL_CHECK, "product_sk",
            result=DataQualityResult.FAILED, rows_checked=10000, rows_failed=300, threshold_pct=2.0
        )
        assert gate.failure_rate_pct() == 3.0

    def test_within_threshold(self, quality_gate):
        assert quality_gate.within_threshold() is True

    def test_exceeds_threshold(self):
        gate = DataQualityGate(
            "g3", "dim_customer", DataQualityCheckType.UNIQUENESS, "customer_sk",
            rows_checked=5000, rows_failed=100, threshold_pct=1.0
        )
        assert gate.within_threshold() is False

    def test_zero_rows_checked(self):
        gate = DataQualityGate("g4", "t", DataQualityCheckType.ROW_COUNT, None, rows_checked=0)
        assert gate.failure_rate_pct() == 0.0


# ──────────────────────────────────────────────────────────────
# DataWarehouseModeller tests
# ──────────────────────────────────────────────────────────────

class TestDataWarehouseModeller:
    def test_register_and_get_dimension(self, modeller, dim_customer):
        modeller.register_dimension(dim_customer)
        assert modeller.get_dimension("dim-001") == dim_customer

    def test_scd2_dimensions(self, modeller, dim_customer, dim_product):
        modeller.register_dimension(dim_customer)
        modeller.register_dimension(dim_product)
        assert len(modeller.scd2_dimensions()) == 1

    def test_active_dimensions(self, modeller, dim_customer, dim_product):
        modeller.register_dimension(dim_customer)
        modeller.register_dimension(dim_product)
        assert len(modeller.active_dimensions()) == 2

    def test_dimensions_with_composite_key(self, modeller, dim_customer, dim_product):
        modeller.register_dimension(dim_customer)
        modeller.register_dimension(dim_product)
        assert len(modeller.dimensions_with_composite_key()) == 1

    def test_register_and_get_fact(self, modeller, fact_sales):
        modeller.register_fact(fact_sales)
        assert modeller.get_fact("fact-001") == fact_sales

    def test_valid_fact_tables(self, modeller, fact_sales):
        modeller.register_fact(fact_sales)
        assert len(modeller.valid_fact_tables()) == 1

    def test_invalid_fact_excluded(self, modeller):
        empty_fact = FactTable("f2", "fact_empty", FactGrain.DAILY_SNAPSHOT, ReportingDomain.FINANCE)
        modeller.register_fact(empty_fact)
        assert len(modeller.valid_fact_tables()) == 0

    def test_facts_for_domain(self, modeller, fact_sales):
        modeller.register_fact(fact_sales)
        assert len(modeller.facts_for_domain(ReportingDomain.SALES)) == 1
        assert len(modeller.facts_for_domain(ReportingDomain.FINANCE)) == 0

    def test_facts_by_grain(self, modeller, fact_sales):
        modeller.register_fact(fact_sales)
        assert len(modeller.facts_by_grain(FactGrain.TRANSACTION)) == 1

    def test_log_surrogate_batch(self, modeller, surrogate_batch):
        modeller.log_surrogate_batch(surrogate_batch)
        assert modeller.total_keys_generated() == 1000

    def test_consistent_surrogate_batches(self, modeller, surrogate_batch):
        modeller.log_surrogate_batch(surrogate_batch)
        bad = SurrogateKeyBatch("b2", "dim_product", keys_generated=500, start_key=1, end_key=1000)
        modeller.log_surrogate_batch(bad)
        assert len(modeller.consistent_surrogate_batches()) == 1

    def test_add_quality_gate(self, modeller, quality_gate):
        modeller.add_quality_gate(quality_gate)
        assert modeller.get_quality_gate("dq-001") == quality_gate

    def test_passed_gates(self, modeller, quality_gate):
        modeller.add_quality_gate(quality_gate)
        assert len(modeller.passed_gates()) == 1

    def test_failed_gates(self, modeller):
        gate = DataQualityGate(
            "dq-002", "fact_sales", DataQualityCheckType.REFERENTIAL_INTEGRITY, "product_sk",
            result=DataQualityResult.FAILED, rows_checked=1000, rows_failed=50
        )
        modeller.add_quality_gate(gate)
        assert len(modeller.failed_gates()) == 1

    def test_gates_for_table(self, modeller, quality_gate):
        modeller.add_quality_gate(quality_gate)
        other = DataQualityGate("dq-003", "dim_customer", DataQualityCheckType.UNIQUENESS, "customer_sk")
        modeller.add_quality_gate(other)
        assert len(modeller.gates_for_table("fact_sales")) == 1

    def test_overall_gate_pass_rate(self, modeller, quality_gate):
        modeller.add_quality_gate(quality_gate)
        failed = DataQualityGate(
            "dq-004", "fact_sales", DataQualityCheckType.NULL_CHECK, "amount",
            result=DataQualityResult.FAILED
        )
        modeller.add_quality_gate(failed)
        assert modeller.overall_gate_pass_rate() == 50.0

    def test_gate_pass_rate_no_gates(self, modeller):
        assert modeller.overall_gate_pass_rate() == 0.0

    def test_warehouse_summary(self, modeller, dim_customer, fact_sales, surrogate_batch, quality_gate):
        modeller.register_dimension(dim_customer)
        modeller.register_fact(fact_sales)
        modeller.log_surrogate_batch(surrogate_batch)
        modeller.add_quality_gate(quality_gate)
        s = modeller.warehouse_summary()
        assert s["warehouse"] == "test-dwh"
        assert s["scd2_dimensions"] == 1
        assert s["valid_fact_tables"] == 1
        assert s["total_keys_generated"] == 1000
        assert s["gate_pass_rate"] == 100.0
