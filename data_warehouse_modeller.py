"""Data warehouse modelling — Kimball Star Schema, SCD Type 2 dimensions, fact tables, data quality gates, surrogate keys."""

from __future__ import annotations
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class ScdType(Enum):
    TYPE1 = "type1"
    TYPE2 = "type2"
    TYPE3 = "type3"


class DimensionStatus(Enum):
    ACTIVE = "active"
    EXPIRED = "expired"
    DELETED = "deleted"


class FactGrain(Enum):
    TRANSACTION = "transaction"
    DAILY_SNAPSHOT = "daily_snapshot"
    MONTHLY_SNAPSHOT = "monthly_snapshot"
    ACCUMULATING = "accumulating"


class ReportingDomain(Enum):
    FINANCE = "finance"
    SALES = "sales"
    OPERATIONS = "operations"
    CUSTOMER = "customer"
    SUPPLY_CHAIN = "supply_chain"
    HR = "hr"


class DataQualityResult(Enum):
    PASSED = "passed"
    FAILED = "failed"
    WARNING = "warning"
    SKIPPED = "skipped"


class DataQualityCheckType(Enum):
    NULL_CHECK = "null_check"
    UNIQUENESS = "uniqueness"
    RANGE_CHECK = "range_check"
    REFERENTIAL_INTEGRITY = "referential_integrity"
    SCHEMA_VALIDATION = "schema_validation"
    ROW_COUNT = "row_count"


@dataclass
class DimensionColumn:
    column_name: str
    data_type: str
    is_nullable: bool = False
    is_scd_tracked: bool = False
    is_natural_key: bool = False

    def is_required(self) -> bool:
        return not self.is_nullable

    def changes_trigger_scd2(self) -> bool:
        return self.is_scd_tracked


@dataclass
class DimensionTable:
    dim_id: str
    name: str
    scd_type: ScdType
    natural_key_columns: list[str]
    tracked_columns: list[str]
    status: DimensionStatus = DimensionStatus.ACTIVE
    row_count: int = 0

    def is_scd2(self) -> bool:
        return self.scd_type == ScdType.TYPE2

    def is_active(self) -> bool:
        return self.status == DimensionStatus.ACTIVE

    def tracked_column_count(self) -> int:
        return len(self.tracked_columns)

    def has_composite_key(self) -> bool:
        return len(self.natural_key_columns) > 1


@dataclass
class FactTable:
    fact_id: str
    name: str
    grain: FactGrain
    domain: ReportingDomain
    dimension_keys: list[str] = field(default_factory=list)
    measures: list[str] = field(default_factory=list)
    row_count: int = 0

    def add_dimension_key(self, key_column: str) -> None:
        if key_column not in self.dimension_keys:
            self.dimension_keys.append(key_column)

    def add_measure(self, measure_column: str) -> None:
        if measure_column not in self.measures:
            self.measures.append(measure_column)

    def is_valid(self) -> bool:
        return len(self.dimension_keys) > 0 and len(self.measures) > 0

    def measure_count(self) -> int:
        return len(self.measures)

    def dimension_key_count(self) -> int:
        return len(self.dimension_keys)


@dataclass
class SurrogateKeyBatch:
    batch_id: str
    table_name: str
    keys_generated: int
    start_key: int
    end_key: int

    def key_range_size(self) -> int:
        return self.end_key - self.start_key + 1

    def is_consistent(self) -> bool:
        return self.key_range_size() == self.keys_generated


@dataclass
class DataQualityGate:
    gate_id: str
    table_name: str
    check_type: DataQualityCheckType
    column_name: Optional[str]
    result: DataQualityResult = DataQualityResult.SKIPPED
    rows_checked: int = 0
    rows_failed: int = 0
    threshold_pct: float = 0.0
    detail: Optional[str] = None

    def passed(self) -> bool:
        return self.result == DataQualityResult.PASSED

    def failed(self) -> bool:
        return self.result == DataQualityResult.FAILED

    def failure_rate_pct(self) -> float:
        if self.rows_checked == 0:
            return 0.0
        return round(self.rows_failed / self.rows_checked * 100, 2)

    def within_threshold(self) -> bool:
        return self.failure_rate_pct() <= self.threshold_pct


class DataWarehouseModeller:
    """Manages Kimball Star Schema: dimensions (SCD), fact tables, surrogate keys, data quality gates."""

    def __init__(self, warehouse_name: str):
        self.warehouse_name = warehouse_name
        self._dimensions: dict[str, DimensionTable] = {}
        self._facts: dict[str, FactTable] = {}
        self._surrogate_batches: list[SurrogateKeyBatch] = []
        self._quality_gates: dict[str, DataQualityGate] = {}

    def register_dimension(self, dim: DimensionTable) -> None:
        self._dimensions[dim.dim_id] = dim

    def get_dimension(self, dim_id: str) -> Optional[DimensionTable]:
        return self._dimensions.get(dim_id)

    def scd2_dimensions(self) -> list[DimensionTable]:
        return [d for d in self._dimensions.values() if d.is_scd2()]

    def active_dimensions(self) -> list[DimensionTable]:
        return [d for d in self._dimensions.values() if d.is_active()]

    def dimensions_with_composite_key(self) -> list[DimensionTable]:
        return [d for d in self._dimensions.values() if d.has_composite_key()]

    def register_fact(self, fact: FactTable) -> None:
        self._facts[fact.fact_id] = fact

    def get_fact(self, fact_id: str) -> Optional[FactTable]:
        return self._facts.get(fact_id)

    def valid_fact_tables(self) -> list[FactTable]:
        return [f for f in self._facts.values() if f.is_valid()]

    def facts_for_domain(self, domain: ReportingDomain) -> list[FactTable]:
        return [f for f in self._facts.values() if f.domain == domain]

    def facts_by_grain(self, grain: FactGrain) -> list[FactTable]:
        return [f for f in self._facts.values() if f.grain == grain]

    def log_surrogate_batch(self, batch: SurrogateKeyBatch) -> None:
        self._surrogate_batches.append(batch)

    def consistent_surrogate_batches(self) -> list[SurrogateKeyBatch]:
        return [b for b in self._surrogate_batches if b.is_consistent()]

    def total_keys_generated(self) -> int:
        return sum(b.keys_generated for b in self._surrogate_batches)

    def add_quality_gate(self, gate: DataQualityGate) -> None:
        self._quality_gates[gate.gate_id] = gate

    def get_quality_gate(self, gate_id: str) -> Optional[DataQualityGate]:
        return self._quality_gates.get(gate_id)

    def failed_gates(self) -> list[DataQualityGate]:
        return [g for g in self._quality_gates.values() if g.failed()]

    def passed_gates(self) -> list[DataQualityGate]:
        return [g for g in self._quality_gates.values() if g.passed()]

    def gates_for_table(self, table_name: str) -> list[DataQualityGate]:
        return [g for g in self._quality_gates.values() if g.table_name == table_name]

    def overall_gate_pass_rate(self) -> float:
        if not self._quality_gates:
            return 0.0
        return round(len(self.passed_gates()) / len(self._quality_gates) * 100, 1)

    def warehouse_summary(self) -> dict:
        return {
            "warehouse": self.warehouse_name,
            "dimensions": len(self._dimensions),
            "scd2_dimensions": len(self.scd2_dimensions()),
            "active_dimensions": len(self.active_dimensions()),
            "fact_tables": len(self._facts),
            "valid_fact_tables": len(self.valid_fact_tables()),
            "surrogate_key_batches": len(self._surrogate_batches),
            "total_keys_generated": self.total_keys_generated(),
            "quality_gates": len(self._quality_gates),
            "failed_gates": len(self.failed_gates()),
            "gate_pass_rate": self.overall_gate_pass_rate(),
        }
