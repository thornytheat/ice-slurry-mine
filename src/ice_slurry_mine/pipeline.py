"""End-to-end orchestrator tying framing, enthalpy, folding, guard, accumulator, and SQLite WAL."""

from __future__ import annotations

from dataclasses import asdict, dataclass
import hashlib
import json
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from ice_slurry_mine.blockage_guard.contracts import QuarantinedPipeHold
from ice_slurry_mine.blockage_guard.service import BlockageGuardArbiter, _make_hold_id
from ice_slurry_mine.cooling_ckpt_repo.contracts import (
    BatchCommitCommand,
    CanonicalSegment,
    EpochMetrics,
)
from ice_slurry_mine.cooling_ckpt_repo.service import CoolingCheckpointRepo
from ice_slurry_mine.drift_tunnel_sum.contracts import ShiftHeatRollup
from ice_slurry_mine.drift_tunnel_sum.service import (
    DriftTunnelLedger,
    build_contributions,
    fold_tunnel_rollups,
)
from ice_slurry_mine.pump_loss_accum.service import (
    DEFAULT_WEIGHTS,
    PumpLossAccumulator,
    predict_total_loss_dec,
)
from ice_slurry_mine.shaft_pipe_frames.contracts import (
    FramedPipeSlice,
    PipeSegmentReading,
    ShiftWindowPolicy,
)
from ice_slurry_mine.shaft_pipe_frames.service import (
    filter_and_frame_readings,
    parse_reading_dict,
)
from ice_slurry_mine.slurry_enthalpy.service import (
    compute_shifted_moments,
    normalize_pipe_slice,
)

QUARANTINE_ACTION = "quarantine"
RELEASE_ACTION = "release"
_VALID_ACTIONS = (QUARANTINE_ACTION, RELEASE_ACTION)


@dataclass(frozen=True)
class ShiftRecompute:
    """Deterministic whole-shift result independent of batch split or arrival order."""

    shift_id: str
    calibration_epoch: int
    framed: FramedPipeSlice
    rollup: ShiftHeatRollup
    weights: Tuple[float, float, float, float]
    holds: Tuple[QuarantinedPipeHold, ...]
    metrics: EpochMetrics
    report: Dict[str, Any]


def _canonical_segment_sort_key(segment: CanonicalSegment) -> Tuple[int, str, str, float, str]:
    return (
        segment.mine_level_m,
        segment.tunnel_id,
        segment.pipe_segment_id,
        segment.sample_ts,
        segment.reading_id,
    )


def _canonical_digest(
    window: Tuple[float, float],
    segments: Sequence[CanonicalSegment],
    effective_attenuation: Mapping[str, float],
) -> str:
    """Stable digest of canonical inputs and effective attenuation.

    Drives report-reuse decisions: two runs yield the same digest exactly when
    they produce the same effective shift report. Because the digest keys on the
    post-guard attenuation (not on the *action* that produced it), releasing a
    segment back to its original state restores reusability of the older report.
    """
    ordered = sorted(segments, key=_canonical_segment_sort_key)
    payload = {
        "window": [float(window[0]), float(window[1])],
        "segments": [
            [
                s.reading_id,
                s.mine_level_m,
                s.tunnel_id,
                s.pipe_segment_id,
                s.sample_ts,
                s.ice_fraction,
                s.wall_delta_t_c,
                s.mass_flow_kg_s,
                s.pressure_drop_kpa,
                s.observed_loss_kw,
                s.sensor_mask,
                bool(s.is_flush_cycle),
                bool(s.is_padding),
            ]
            for s in ordered
        ],
        "attenuation": [
            [rid, float(effective_attenuation[rid])]
            for rid in sorted(effective_attenuation)
        ],
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _apply_overrides(
    shift_id: str,
    epoch: int,
    framed: FramedPipeSlice,
    auto_assessment,
    overrides: Mapping[str, Mapping[str, object]],
    attenuation: Dict[str, float],
) -> Tuple[QuarantinedPipeHold, ...]:
    """Merge automatic guard output with late-arriving manual quarantine/release records."""
    by_reading = {r.reading_id: r for r in framed.readings}
    holds: Dict[str, QuarantinedPipeHold] = {
        h.reading_id: h for h in auto_assessment.holds
    }
    for reading_id, override in overrides.items():
        reading = by_reading.get(reading_id)
        if reading is None:
            continue
        action = str(override["action"])
        if action == QUARANTINE_ACTION:
            factor = float(override["attenuation_factor"])
            attenuation[reading_id] = factor
            reason = str(override.get("reason") or "late_quarantine_record")
            hold_id = _make_hold_id(shift_id, epoch, reading_id)
            holds[reading_id] = QuarantinedPipeHold(
                hold_id=hold_id,
                shift_id=shift_id,
                calibration_epoch=epoch,
                reading_id=reading_id,
                tunnel_id=reading.tunnel_id,
                pipe_segment_id=reading.pipe_segment_id,
                reason=reason,
                pressure_drop_kpa=reading.pressure_drop_kpa,
                attenuation_factor=factor,
            )
        elif action == RELEASE_ACTION:
            attenuation[reading_id] = 1.0
            holds.pop(reading_id, None)
    ordered_holds = tuple(
        sorted(holds.values(), key=lambda h: (h.tunnel_id, h.pipe_segment_id, h.reading_id))
    )
    return ordered_holds


def recompute_shift(
    shift_id: str,
    calibration_epoch: int,
    window: Tuple[float, float],
    segments: Sequence[CanonicalSegment],
    overrides: Optional[Mapping[str, Mapping[str, object]]] = None,
) -> ShiftRecompute:
    """Recompute the entire shift from canonical telemetry.

    The result is a pure function of the canonical segment set, framing window,
    and quarantine overrides. Splitting the same readings across any number of
    batches, or delivering them in any order, yields identical metrics, model
    weights, and predictions.
    """
    override_map: Dict[str, Dict[str, object]] = {
        rid: dict(ov) for rid, ov in (overrides or {}).items()
    }
    readings: List[PipeSegmentReading] = [seg.to_reading() for seg in segments]
    policy = ShiftWindowPolicy(
        shift_id=shift_id,
        window_start_ts=float(window[0]),
        window_cutoff_ts=float(window[1]),
    )
    framed = filter_and_frame_readings(readings, policy)

    guard = BlockageGuardArbiter(calibration_epoch=1)
    assessment = guard.evaluate_readings(
        shift_id, framed.readings, calibration_epoch=calibration_epoch
    )
    attenuation = dict(assessment.attenuation_by_reading)
    holds = _apply_overrides(
        shift_id, calibration_epoch, framed, assessment, override_map, attenuation
    )

    if framed.readings:
        reference = {
            "ice_fraction": compute_shifted_moments([r.ice_fraction for r in framed.readings]),
            "wall_delta_t_c": compute_shifted_moments([r.wall_delta_t_c for r in framed.readings]),
            "mass_flow_kg_s": compute_shifted_moments([r.mass_flow_kg_s for r in framed.readings]),
        }
        summary = normalize_pipe_slice(framed, reference_moments=reference)
        contributions = build_contributions(summary.records, attenuation)
        active_records = [
            rec
            for rec in summary.records
            if attenuation.get(rec.reading_id, 1.0) > 0.0
        ]
    else:
        summary = normalize_pipe_slice(framed)
        contributions = ()
        active_records = []

    rollup = fold_tunnel_rollups(
        shift_id, contributions, calibration_epoch=calibration_epoch
    )
    measured_rollup = fold_tunnel_rollups(
        shift_id, build_contributions(summary.records), calibration_epoch=calibration_epoch
    )

    # One shift-boundary step over the canonical record set keeps weights a pure
    # function of the active readings rather than of how they were batched.
    accum = PumpLossAccumulator(
        initial_weights=DEFAULT_WEIGHTS, calibration_epoch=calibration_epoch
    )
    if summary.records:
        accum.accumulate_microbatch(
            summary.records,
            calibration_epoch=calibration_epoch,
            attenuation_by_reading=attenuation,
        )
    step = accum.apply_shift_step(shift_id=shift_id, calibration_epoch=calibration_epoch)
    predicted_dec = predict_total_loss_dec(
        active_records,
        step.weights_after,
        attenuation_by_reading=attenuation,
    )

    digest = _canonical_digest(window, segments, attenuation)
    report: Dict[str, Any] = {
        "shift_id": shift_id,
        "calibration_epoch": calibration_epoch,
        # Measured inventory values are retained even for quarantined segments.
        "measured_capacity_dec": rollup.measured_capacity_dec,
        "measured_heat_loss_dec": measured_rollup.total_heat_loss_dec,
        "active_segment_count": rollup.active_count,
        # Available values exclude quarantined pipe segments.
        "available_capacity_dec": rollup.available_capacity_dec,
        "quarantined_capacity_dec": rollup.quarantined_capacity_dec,
        "effective_heat_loss_dec": rollup.total_heat_loss_dec,
        "predicted_heat_loss_dec": predicted_dec,
        "available_count": rollup.available_count,
        "quarantined_count": rollup.quarantined_count,
        "hold_count": len(holds),
        "weights_after": list(step.weights_after),
        "input_digest": digest,
    }
    metrics = EpochMetrics(
        total_heat_loss_dec=rollup.total_heat_loss_dec,
        measured_capacity_dec=rollup.measured_capacity_dec,
        available_capacity_dec=rollup.available_capacity_dec,
        quarantined_capacity_dec=rollup.quarantined_capacity_dec,
        predicted_heat_loss_dec=predicted_dec,
        active_segment_count=rollup.active_count,
        available_count=rollup.available_count,
        quarantined_count=rollup.quarantined_count,
        input_digest=digest,
    )
    return ShiftRecompute(
        shift_id=shift_id,
        calibration_epoch=calibration_epoch,
        framed=framed,
        rollup=rollup,
        weights=step.weights_after,
        holds=holds,
        metrics=metrics,
        report=report,
    )


class CoolingAlignmentPipeline:
    """Stateful shift-aligned ice-slurry heat-loss estimation and checkpointing service."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._repo = CoolingCheckpointRepo(db_path=db_path)
        self._accumulators: Dict[str, PumpLossAccumulator] = {}
        self._ledgers: Dict[str, DriftTunnelLedger] = {}
        self._guards: Dict[str, BlockageGuardArbiter] = {}

    def close(self) -> None:
        self._repo.close()

    def _ensure_shift_state(
        self, shift_id: str, initial_epoch: int = 1
    ) -> tuple[PumpLossAccumulator, DriftTunnelLedger, BlockageGuardArbiter]:
        if shift_id not in self._accumulators:
            self._accumulators[shift_id] = PumpLossAccumulator(
                initial_weights=DEFAULT_WEIGHTS,
                calibration_epoch=initial_epoch,
            )
            self._ledgers[shift_id] = DriftTunnelLedger(
                shift_id=shift_id,
                calibration_epoch=initial_epoch,
            )
            self._guards[shift_id] = BlockageGuardArbiter(calibration_epoch=initial_epoch)
        return (
            self._accumulators[shift_id],
            self._ledgers[shift_id],
            self._guards[shift_id],
        )

    def _window_union(
        self, shift_id: str, start: float, cutoff: float
    ) -> Tuple[float, float]:
        stored = self._repo.load_window(shift_id)
        if stored is None:
            return float(start), float(cutoff)
        return min(stored[0], float(start)), max(stored[1], float(cutoff))

    def commit_shift_payload(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Persist one shift payload incrementally and acknowledge it.

        Ingestion is intentionally O(batch): raw segments are stored atomically
        with the batch row so the canonical shift report can later be rebuilt in
        one O(N) pass from the persisted telemetry. Publishing the report is
        deferred to the read APIs (``latest_report`` / ``list_reports`` /
        ``list_epochs``), which keeps split or out-of-order ingestion linear
        while still yielding a split-invariant report.
        """
        shift_id = str(payload["shift_id"])
        batch_key = str(payload["batch_key"])
        expected_epoch = int(payload.get("expected_epoch", 0))
        window_start = float(payload["window_start_ts"])
        window_cutoff = float(payload["window_cutoff_ts"])

        raw_readings: Sequence[Dict[str, Any]] = payload.get("readings", [])
        parsed: List[PipeSegmentReading] = [parse_reading_dict(item) for item in raw_readings]
        # Keep the downstream runtime mirrors alive for rollback fencing even
        # though canonical recompute is the source of truth.
        self._ensure_shift_state(shift_id, initial_epoch=1)

        if self._repo.has_batch(batch_key):
            receipt = self._repo.commit_batch(
                BatchCommitCommand(
                    batch_key=batch_key,
                    shift_id=shift_id,
                    expected_epoch=expected_epoch,
                    tunnel_id="",
                    reading_ids=(),
                    heat_loss_dec="0",
                    model_weights=DEFAULT_WEIGHTS,
                    active_count=0,
                )
            )
            return {
                "receipt": asdict(receipt),
                "slice_audit": {},
                "step": {},
                "quarantined_holds": [],
            }

        new_segments = [CanonicalSegment.from_reading(r, batch_key) for r in parsed]
        window = self._window_union(shift_id, window_start, window_cutoff)
        current_epoch = self._repo.active_epoch(shift_id)
        if expected_epoch != current_epoch:
            from ice_slurry_mine.cooling_ckpt_repo.contracts import EpochConflictError

            raise EpochConflictError(
                f"Optimistic lock mismatch for {shift_id}: expected epoch "
                f"{expected_epoch}, active is {current_epoch}"
            )
        next_epoch = current_epoch + 1

        # Provisional per-batch view for the acknowledgement only. The published
        # report is materialized canonically from persisted segments on read.
        provisional = recompute_shift(
            shift_id=shift_id,
            calibration_epoch=next_epoch,
            window=window,
            segments=new_segments,
            overrides=self._repo.load_overrides(shift_id),
        )
        receipt = self._repo.commit_batch(
            BatchCommitCommand(
                batch_key=batch_key,
                shift_id=shift_id,
                expected_epoch=expected_epoch,
                tunnel_id=(
                    provisional.framed.tunnel_ids[0]
                    if len(provisional.framed.tunnel_ids) == 1
                    else ("multi" if provisional.framed.tunnel_ids else "empty")
                ),
                reading_ids=tuple(r.reading_id for r in provisional.framed.readings),
                heat_loss_dec=provisional.rollup.total_heat_loss_dec,
                model_weights=provisional.weights,
                active_count=len(provisional.framed.readings),
                metrics=provisional.metrics,
                segments=tuple(new_segments),
                window_start_ts=window[0],
                window_cutoff_ts=window[1],
            )
        )
        return {
            "receipt": asdict(receipt),
            "slice_audit": asdict(provisional.framed.audit),
            "step": {
                "sample_count": len(provisional.framed.readings),
                "weights_after": list(provisional.weights),
            },
            # Provisional batch-local guards; the canonical shift holds and
            # report are available from GET /api/v1/cooling/reports.
            "quarantined_holds": [asdict(h) for h in provisional.holds],
            "report_materialized": False,
        }

    def list_epochs(self, shift_id: Optional[str] = None) -> List[Dict[str, Any]]:
        """List committed and rolled-back calibration epochs.

        For a single shift the active epoch is materialized first so the listed
        metrics are the canonical, split-invariant values rather than the
        provisional per-batch acknowledgement.
        """
        if shift_id:
            self.materialize_shift_report(shift_id)
        return [asdict(ep) for ep in self._repo.list_epochs(shift_id=shift_id)]

    def materialize_shift_report(self, shift_id: str) -> Optional[Dict[str, Any]]:
        """Materialize the canonical shift report for the active epoch if stale.

        A canonical recompute is a single O(N) pass over the persisted segments
        and is skipped when a report whose input digest matches the current
        epoch already exists. This keeps split/out-of-order ingestion linear
        while guaranteeing every published report is split-invariant.
        """
        active = self._repo.active_epoch(shift_id)
        if active <= 0:
            return None
        latest = self._repo.latest_report(shift_id)
        current_snapshot = self._repo.latest_epoch_snapshot(shift_id)
        current_digest = str(current_snapshot["input_digest"]) if current_snapshot else ""
        if (
            latest is not None
            and current_digest
            and latest.report_epoch == active
            and latest.input_digest == current_digest
            and latest.status in ("CURRENT", "REUSABLE")
        ):
            return asdict(latest)

        window = self._repo.load_window(shift_id)
        segments = self._repo.load_segments_upto_epoch(shift_id, active)
        overrides = self._repo.load_overrides_upto_epoch(shift_id, active)
        if window is None:
            starts = [s.sample_ts for s in segments]
            window = (min(starts), max(starts)) if starts else (0.0, 0.0)
        result = recompute_shift(
            shift_id=shift_id,
            calibration_epoch=active,
            window=window,
            segments=segments,
            overrides=overrides,
        )
        self._repo.refresh_canonical_epoch(
            shift_id=shift_id,
            epoch=active,
            weights=result.weights,
            metrics=result.metrics,
            holds=result.holds,
            report_payload_json=json.dumps(result.report, sort_keys=True),
        )
        report = self._repo.latest_report(shift_id)
        return asdict(report) if report is not None else None

    def list_reports(self, shift_id: str) -> List[Dict[str, Any]]:
        """List published shift reports with system-determined reuse status."""
        self.materialize_shift_report(shift_id)
        return [asdict(report) for report in self._repo.list_reports(shift_id)]

    def latest_report(self, shift_id: str) -> Optional[Dict[str, Any]]:
        return self.materialize_shift_report(shift_id)

    def _recompute_for_epoch(
        self, shift_id: str, epoch: int, overrides, window
    ) -> "ShiftRecompute":
        """Canonical recompute for a late action using only telemetry live at ``epoch``."""
        merged = self._repo.load_segments_upto_epoch(shift_id, epoch)
        live_overrides = {
            rid: ov
            for rid, ov in overrides.items()
            if int(ov.get("calibration_epoch", epoch)) <= epoch
        }
        return recompute_shift(
            shift_id=shift_id,
            calibration_epoch=epoch,
            window=window,
            segments=merged,
            overrides=live_overrides,
        )

    def apply_quarantine_action(
        self,
        shift_id: str,
        reading_id: str,
        action: str,
        reason: str = "",
        attenuation_factor: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Apply a late quarantine record or release a previously sealed pipe segment."""
        if action not in _VALID_ACTIONS:
            raise ValueError(f"action must be one of {_VALID_ACTIONS}")
        window = self._repo.load_window(shift_id)
        if window is None:
            raise ValueError(f"No committed telemetry found for shift {shift_id}")
        if not any(s.reading_id == reading_id for s in self._repo.load_segments(shift_id)):
            raise ValueError(f"Unknown reading_id for shift {shift_id}: {reading_id}")

        factor = 0.0 if action == QUARANTINE_ACTION else 1.0
        if attenuation_factor is not None:
            if action != QUARANTINE_ACTION:
                raise ValueError("attenuation_factor only applies to quarantine")
            if not (0.0 <= float(attenuation_factor) <= 1.0):
                raise ValueError("attenuation_factor must be within [0, 1]")
            factor = float(attenuation_factor)

        def _recompute(epoch: int):
            overrides = self._repo.load_overrides(shift_id)
            overrides[reading_id] = {
                "action": action,
                "reason": reason,
                "attenuation_factor": factor,
                "calibration_epoch": epoch,
            }
            result = self._recompute_for_epoch(shift_id, epoch, overrides, window)
            return (
                result.weights,
                result.metrics,
                result.holds,
                json.dumps(result.report, sort_keys=True),
            )

        receipt = self._repo.apply_late_quarantine(
            shift_id=shift_id,
            reading_id=reading_id,
            action=action,
            reason=reason,
            attenuation_factor=factor,
            recompute=_recompute,
        )
        return asdict(receipt)

    def retract_batch(self, batch_key: str) -> Dict[str, Any]:
        """Retract a late-invalidated pipe batch and recompute the canonical shift."""
        shift_id = self._repo.shift_id_for_batch(batch_key)
        if shift_id is None:
            from ice_slurry_mine.cooling_ckpt_repo.contracts import CoolingCkptError

            raise CoolingCkptError(f"Unknown batch_key: {batch_key}")
        window = self._repo.load_window(shift_id)

        def _recompute(epoch: int):
            remaining = [
                s for s in self._repo.load_segments(shift_id) if s.batch_key != batch_key
            ]
            if window is None:
                # Degenerate fallback: keep only remaining segments within their span.
                starts = [s.sample_ts for s in remaining]
                win = (min(starts), max(starts)) if starts else (0.0, 0.0)
            else:
                win = window
            overrides = self._repo.load_overrides(shift_id)
            result = recompute_shift(
                shift_id=shift_id,
                calibration_epoch=epoch,
                window=win,
                segments=remaining,
                overrides=overrides,
            )
            return (
                result.weights,
                result.metrics,
                result.holds,
                json.dumps(result.report, sort_keys=True),
            )

        receipt = self._repo.retract_batch_canonical(batch_key, _recompute)
        return asdict(receipt)

    def rollback_shift(self, shift_id: str, target_epoch: int) -> Dict[str, Any]:
        """Roll back checkpoint ledger and fence downstream accumulator, ledger, and guard."""
        accum = self._accumulators.get(shift_id)
        ledger = self._ledgers.get(shift_id)
        guard = self._guards.get(shift_id)
        receipt = self._repo.rollback_to_epoch(
            shift_id=shift_id,
            target_epoch=target_epoch,
            accumulator=accum,
            ledger=ledger,
            guard=guard,
        )
        return {
            "rollback": asdict(receipt),
            "downstream_epochs": {
                "accumulator": accum.calibration_epoch if accum else None,
                "ledger": ledger.calibration_epoch if ledger else None,
                "guard": guard.calibration_epoch if guard else None,
            },
        }
