# Azure Databricks Transformation POC

A Python proof-of-concept demonstrating large-scale data engineering on Azure and Databricks — covering the full pipeline lifecycle from ADF orchestration to Kimball-modelled dimensional warehousing, with Databricks medallion architecture at its core.

## What This POC Demonstrates

- **End-to-end Azure + Databricks transformation pipeline engineering** relevant to large-scale enterprise data platform projects
- **ADF pipeline orchestration** with linked services, datasets, copy activities, triggers, and run monitoring
- **Databricks workspace management** covering cluster configuration, Delta Lake tables across medallion layers (bronze/silver/gold), job scheduling, and pipeline run tracking
- **Kimball Star Schema data warehouse modelling** with SCD Type 2 dimension management, fact table design, surrogate key generation, and data quality gates

## Modules

### `databricks_pipeline_manager.py`
Manages the Databricks workspace layer of a data transformation platform:
- `DatabricksPipelineManager` — workspace registry for clusters, Delta tables, pipeline jobs, and run history
- `ClusterConfig` — cluster definitions with autoscaling configuration and node types (`ClusterMode`: SINGLE_NODE, STANDARD, HIGH_CONCURRENCY)
- `DeltaTable` — Delta Lake table registry with medallion layer classification (`MedallionLayer`: BRONZE, SILVER, GOLD), partition columns, and full name resolution
- `PipelineJob` — Databricks job definitions with notebook path, cluster binding, trigger type (`TriggerType`), and lifecycle management (`JobStatus`: PENDING → RUNNING → SUCCEEDED/FAILED)
- `PipelineRun` — execution tracking with rows read/written/rejected and throughput metrics

### `azure_data_factory_orchestrator.py`
Manages the Azure Data Factory orchestration layer:
- `AzureDataFactoryOrchestrator` — ADF factory registry for linked services, datasets, pipelines, triggers, copy activities, and run history
- `LinkedService` — connections to Azure storage (`ADLS_GEN2`, `AZURE_BLOB`), databases (`AZURE_SQL`, `SQL_SERVER`), Databricks, and REST APIs
- `Dataset` — source and sink dataset definitions with schema metadata (`DatasetType`: DELIMITED_TEXT, PARQUET, JSON, DELTA, AZURE_SQL_TABLE)
- `CopyActivity` — data movement activities with row-level throughput tracking and failure handling (`CopyActivityStatus`)
- `ScheduleTrigger` — cron-based pipeline triggers with start/stop/disable lifecycle (`TriggerState`)
- `AdfPipelineDefinition` — pipeline definitions with activity lists and parameterisation
- `PipelineRun` — ADF run history with state tracking (`PipelineRunState`: QUEUED → IN_PROGRESS → SUCCEEDED/FAILED/CANCELLED)

### `data_warehouse_modeller.py`
Manages Kimball Star Schema dimensional warehouse design and data quality:
- `DataWarehouseModeller` — warehouse registry for dimensions, facts, surrogate key batches, and quality gates
- `DimensionTable` — dimension definitions with SCD type (`ScdType`: TYPE1, TYPE2, TYPE3), natural key columns, and tracked-column lists for SCD2 change detection
- `DimensionColumn` — column-level metadata with nullability and SCD tracking flags
- `FactTable` — fact table design with grain (`FactGrain`: TRANSACTION, DAILY_SNAPSHOT, MONTHLY_SNAPSHOT, ACCUMULATING), dimension key registration, measure definitions, and validation
- `SurrogateKeyBatch` — surrogate key generation batches with consistency validation
- `DataQualityGate` — data quality checks (`DataQualityCheckType`: NULL_CHECK, UNIQUENESS, RANGE_CHECK, REFERENTIAL_INTEGRITY, SCHEMA_VALIDATION, ROW_COUNT) with failure rate thresholds

## Quick Start

```python
from databricks_pipeline_manager import (
    DatabricksPipelineManager, ClusterConfig, ClusterMode,
    DeltaTable, MedallionLayer, PipelineJob, TriggerType
)

manager = DatabricksPipelineManager("prod-workspace")

cluster = ClusterConfig("cls-001", "ingest-cluster", ClusterMode.STANDARD, num_workers=4, autoscale_min=2, autoscale_max=8)
manager.register_cluster(cluster)

bronze_table = DeltaTable("tbl-001", "raw_orders", MedallionLayer.BRONZE, "bronze", "abfss://...", partition_columns=["ingest_date"])
manager.register_table(bronze_table)

job = PipelineJob("job-001", "bronze-ingest", "/pipelines/bronze/ingest_orders", "cls-001", TriggerType.SCHEDULED, MedallionLayer.BRONZE)
job.complete(300)
manager.register_job(job)

print(manager.workspace_summary())
# {'workspace': 'prod-workspace', 'job_success_rate': 100.0, 'bronze_tables': 1, ...}
```

```python
from azure_data_factory_orchestrator import (
    AzureDataFactoryOrchestrator, LinkedService, LinkedServiceType,
    Dataset, DatasetType, CopyActivity, ScheduleTrigger
)

adf = AzureDataFactoryOrchestrator("prod-adf")

adls = LinkedService("ls-001", "adls-gen2", LinkedServiceType.ADLS_GEN2, "connection-string")
adf.add_linked_service(adls)

src = Dataset("ds-001", "raw_orders_csv", "ls-001", DatasetType.DELIMITED_TEXT, "/raw/orders/")
snk = Dataset("ds-002", "bronze_orders_delta", "ls-001", DatasetType.DELTA, "/bronze/orders/")
adf.register_dataset(src)
adf.register_dataset(snk)

copy = CopyActivity("ca-001", "copy-orders", "ds-001", "ds-002")
copy.complete(50000, 49800, 120)
adf.add_copy_activity(copy)

print(adf.factory_summary())
# {'factory': 'prod-adf', 'total_rows_copied': 49800, 'run_success_rate': 0.0, ...}
```

```python
from data_warehouse_modeller import (
    DataWarehouseModeller, DimensionTable, ScdType,
    FactTable, FactGrain, ReportingDomain,
    DataQualityGate, DataQualityCheckType, DataQualityResult
)

modeller = DataWarehouseModeller("prod-dwh")

dim = DimensionTable("dim-001", "dim_customer", ScdType.TYPE2, natural_key_columns=["customer_id"], tracked_columns=["name", "email", "segment"])
modeller.register_dimension(dim)

fact = FactTable("fact-001", "fact_sales", FactGrain.TRANSACTION, ReportingDomain.SALES)
fact.add_dimension_key("customer_sk")
fact.add_measure("amount")
modeller.register_fact(fact)

gate = DataQualityGate("dq-001", "fact_sales", DataQualityCheckType.NULL_CHECK, "customer_sk",
                       result=DataQualityResult.PASSED, rows_checked=100000, rows_failed=0, threshold_pct=0.5)
modeller.add_quality_gate(gate)

print(modeller.warehouse_summary())
# {'warehouse': 'prod-dwh', 'scd2_dimensions': 1, 'valid_fact_tables': 1, 'gate_pass_rate': 100.0, ...}
```

## Tests

```bash
pip install pytest
pytest tests/ -v
```

**133 tests — all passing.**

Covers: ClusterConfig autoscaling, DeltaTable layer paths, PipelineJob lifecycle, pipeline run throughput metrics, LinkedService type classification, Dataset schema validation, CopyActivity row tracking, ScheduleTrigger state transitions, AdfPipelineDefinition activity management, ADF run success rates, DimensionTable SCD2 detection, FactTable validity/grain/domain, SurrogateKeyBatch consistency, DataQualityGate threshold enforcement, and all manager/orchestrator/modeller registry and summary operations.
