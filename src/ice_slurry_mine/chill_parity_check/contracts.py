"""Contracts for topology parity probes, tracemalloc linearity, and fault replay."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Tuple


@dataclass(frozen=True)
class TopologyOutcome:
    """Numerical output captured from one execution topology."""

    mode: str
    active_count: int
    total_heat_loss_dec: str
    total_heat_loss_kw: float
    weights_after: Tuple[float, float, float, float]
    mean_squared_error: float
    measured_capacity_dec: str = "0"
    available_capacity_dec: str = "0"
    quarantined_capacity_dec: str = "0"
    predicted_heat_loss_dec: str = "0"
    available_count: int = 0
    quarantined_count: int = 0


@dataclass(frozen=True)
class ShiftReportOutcome:
    """Published shift-report metrics captured from one recompute topology."""

    mode: str
    input_digest: str
    measured_heat_loss_dec: str
    effective_heat_loss_dec: str
    measured_capacity_dec: str
    available_capacity_dec: str
    quarantined_capacity_dec: str
    predicted_heat_loss_dec: str
    active_segment_count: int
    available_count: int
    quarantined_count: int
    weights_after: Tuple[float, float, float, float]


@dataclass(frozen=True)
class ReportParityReport:
    """Parity summary comparing whole-batch, split-batch, and shuffled recomputes."""

    shift_id: str
    reference_mode: str
    all_matched: bool
    max_capacity_diff: float
    max_prediction_diff: float
    max_weight_diff: float
    outcomes: Dict[str, ShiftReportOutcome]


@dataclass(frozen=True)
class ScaleProbeReport:
    """Time and peak-memory scaling probe for doubled telemetry volume."""

    small_items: int
    large_items: int
    small_seconds: float
    large_seconds: float
    small_peak_kb: float
    large_peak_kb: float
    time_ratio: float
    memory_ratio: float
    max_ratio: float
    is_within_budget: bool


@dataclass(frozen=True)
class ParitySuiteReport:
    """Parity verification summary comparing all execution topologies against full pass."""

    shift_id: str
    reference_mode: str
    all_matched: bool
    max_heat_loss_diff: float
    max_weight_diff: float
    outcomes: Dict[str, TopologyOutcome]


@dataclass(frozen=True)
class MemoryProbeReport:
    """Linear memory scaling probe results via stdlib tracemalloc."""

    small_items: int
    large_items: int
    small_peak_kb: float
    large_peak_kb: float
    scale_factor: float
    memory_ratio: float
    is_linear_bounded: bool


@dataclass(frozen=True)
class FaultReplayReport:
    """Structured audit report from replaying concurrency, blockage, and rollback faults."""

    stale_epoch_rejected: bool
    idempotent_replay_verified: bool
    ice_plug_quarantined: bool
    retraction_exact_match: bool
    rollback_isolated_downstream: bool
    all_faults_passed: bool
    details: Dict[str, object]
