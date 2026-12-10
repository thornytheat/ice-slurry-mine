"""Contracts for SQLite WAL cooling checkpoint ledger and rollback isolation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Tuple

from ice_slurry_mine.blockage_guard.contracts import QuarantinedPipeHold
from ice_slurry_mine.shaft_pipe_frames.contracts import PipeSegmentReading


class CoolingCkptError(RuntimeError):
    """Base error for cooling checkpoint ledger operations."""


class EpochConflictError(CoolingCkptError):
    """Raised when optimistic epoch check fails inside BEGIN IMMEDIATE."""


@dataclass(frozen=True)
class CanonicalSegment:
    """Raw per-segment telemetry persisted for split-invariant shift recomputation."""

    reading_id: str
    mine_level_m: int
    tunnel_id: str
    pipe_segment_id: str
    sample_ts: float
    ice_fraction: float
    wall_delta_t_c: float
    mass_flow_kg_s: float
    pressure_drop_kpa: float
    observed_loss_kw: float
    sensor_mask: int = 1
    is_flush_cycle: bool = False
    is_padding: bool = False
    batch_key: str = ""

    @classmethod
    def from_reading(cls, reading: PipeSegmentReading, batch_key: str) -> "CanonicalSegment":
        return cls(
            reading_id=reading.reading_id,
            mine_level_m=reading.mine_level_m,
            tunnel_id=reading.tunnel_id,
            pipe_segment_id=reading.pipe_segment_id,
            sample_ts=reading.sample_ts,
            ice_fraction=reading.ice_fraction,
            wall_delta_t_c=reading.wall_delta_t_c,
            mass_flow_kg_s=reading.mass_flow_kg_s,
            pressure_drop_kpa=reading.pressure_drop_kpa,
            observed_loss_kw=reading.observed_loss_kw,
            sensor_mask=reading.sensor_mask,
            is_flush_cycle=reading.is_flush_cycle,
            is_padding=reading.is_padding,
            batch_key=batch_key,
        )

    def to_reading(self) -> PipeSegmentReading:
        return PipeSegmentReading(
            reading_id=self.reading_id,
            mine_level_m=self.mine_level_m,
            tunnel_id=self.tunnel_id,
            pipe_segment_id=self.pipe_segment_id,
            sample_ts=self.sample_ts,
            ice_fraction=self.ice_fraction,
            wall_delta_t_c=self.wall_delta_t_c,
            mass_flow_kg_s=self.mass_flow_kg_s,
            pressure_drop_kpa=self.pressure_drop_kpa,
            observed_loss_kw=self.observed_loss_kw,
            sensor_mask=self.sensor_mask,
            is_flush_cycle=self.is_flush_cycle,
            is_padding=self.is_padding,
        )

    def to_row(self) -> Tuple[Any, ...]:
        return (
            self.reading_id,
            self.mine_level_m,
            self.tunnel_id,
            self.pipe_segment_id,
            self.sample_ts,
            self.ice_fraction,
            self.wall_delta_t_c,
            self.mass_flow_kg_s,
            self.pressure_drop_kpa,
            self.observed_loss_kw,
            self.sensor_mask,
            1 if self.is_flush_cycle else 0,
            1 if self.is_padding else 0,
            self.batch_key,
        )

    @classmethod
    def from_row(cls, row: Any) -> "CanonicalSegment":
        return cls(
            reading_id=str(row["reading_id"]),
            mine_level_m=int(row["mine_level_m"]),
            tunnel_id=str(row["tunnel_id"]),
            pipe_segment_id=str(row["pipe_segment_id"]),
            sample_ts=float(row["sample_ts"]),
            ice_fraction=float(row["ice_fraction"]),
            wall_delta_t_c=float(row["wall_delta_t_c"]),
            mass_flow_kg_s=float(row["mass_flow_kg_s"]),
            pressure_drop_kpa=float(row["pressure_drop_kpa"]),
            observed_loss_kw=float(row["observed_loss_kw"]),
            sensor_mask=int(row["sensor_mask"]),
            is_flush_cycle=bool(row["is_flush_cycle"]),
            is_padding=bool(row["is_padding"]),
            batch_key=str(row["batch_key"]),
        )


@dataclass(frozen=True)
class EpochMetrics:
    """Canonical, split-invariant metrics published for one shift calibration epoch."""

    total_heat_loss_dec: str
    measured_capacity_dec: str
    available_capacity_dec: str
    quarantined_capacity_dec: str
    predicted_heat_loss_dec: str
    active_segment_count: int
    available_count: int
    quarantined_count: int
    input_digest: str

    def validate(self) -> None:
        if self.active_segment_count < 0:
            raise CoolingCkptError("active_segment_count must be non-negative")
        if self.available_count < 0 or self.quarantined_count < 0:
            raise CoolingCkptError("segment counts must be non-negative")
        if self.available_count + self.quarantined_count > self.active_segment_count:
            raise CoolingCkptError("available + quarantined counts exceed active count")


@dataclass(frozen=True)
class BatchCommitCommand:
    """Idempotent commit payload for one shift microbatch or full batch."""

    batch_key: str
    shift_id: str
    expected_epoch: int
    tunnel_id: str
    reading_ids: Tuple[str, ...]
    heat_loss_dec: str
    model_weights: Tuple[float, float, float, float]
    active_count: int
    holds: Tuple[QuarantinedPipeHold, ...] = ()
    # Optional canonical state persisted atomically with the batch so a later
    # whole-shift recompute is independent of batch boundaries or arrival order.
    metrics: Optional[EpochMetrics] = None
    segments: Tuple[CanonicalSegment, ...] = ()
    window_start_ts: Optional[float] = None
    window_cutoff_ts: Optional[float] = None
    report_payload_json: Optional[str] = None
    overrides: Tuple[Tuple[str, str, str, float], ...] = ()
    replace_holds: bool = False


@dataclass(frozen=True)
class CommitReceipt:
    """Receipt returned after an atomic or idempotently replayed batch commit."""

    batch_key: str
    shift_id: str
    calibration_epoch: int
    total_heat_loss_dec: str
    active_segment_count: int
    model_weights: Tuple[float, float, float, float]
    idempotent_replay: bool
    holds_recorded: int
    measured_capacity_dec: str = "0"
    available_capacity_dec: str = "0"
    quarantined_capacity_dec: str = "0"
    predicted_heat_loss_dec: str = "0"
    available_count: int = 0
    quarantined_count: int = 0
    input_digest: str = ""


@dataclass(frozen=True)
class EpochSnapshot:
    """Read model for a committed shift calibration epoch."""

    shift_id: str
    calibration_epoch: int
    model_weights: Tuple[float, float, float, float]
    total_heat_loss_dec: str
    active_segment_count: int
    status: str
    updated_at: float
    measured_capacity_dec: str = "0"
    available_capacity_dec: str = "0"
    quarantined_capacity_dec: str = "0"
    predicted_heat_loss_dec: str = "0"
    available_count: int = 0
    quarantined_count: int = 0
    input_digest: str = ""


@dataclass(frozen=True)
class ShiftReportRecord:
    """Published shift report with validity status derived from its input digest."""

    shift_id: str
    report_epoch: int
    input_digest: str
    payload: Dict[str, Any]
    status: str
    created_at: float

    @property
    def is_reusable(self) -> bool:
        return self.status in ("CURRENT", "REUSABLE")


@dataclass(frozen=True)
class RetractionReceipt:
    """Result of retracting a previously committed pipe batch."""

    batch_key: str
    shift_id: str
    new_calibration_epoch: int
    recomputed_heat_loss_dec: str
    active_segment_count: int
    already_retracted: bool
    measured_capacity_dec: str = "0"
    available_capacity_dec: str = "0"
    quarantined_capacity_dec: str = "0"
    predicted_heat_loss_dec: str = "0"
    available_count: int = 0
    quarantined_count: int = 0
    input_digest: str = ""
    report_status: str = ""


@dataclass(frozen=True)
class LateQuarantineReceipt:
    """Result of applying or releasing a late-arriving quarantine record."""

    shift_id: str
    reading_id: str
    action: str
    new_calibration_epoch: int
    total_heat_loss_dec: str
    measured_capacity_dec: str
    available_capacity_dec: str
    quarantined_capacity_dec: str
    predicted_heat_loss_dec: str
    active_segment_count: int
    available_count: int
    quarantined_count: int
    input_digest: str
    report_status: str
    already_applied: bool


@dataclass(frozen=True)
class RollbackReceipt:
    """Result of rolling back a shift checkpoint to an earlier calibration epoch."""

    shift_id: str
    rolled_back_from_epoch: int
    target_epoch: int
    restored_weights: Tuple[float, float, float, float]
    restored_heat_loss_dec: str
    invalidated_batches: int
    invalidated_holds: int
    report_status: str = ""
