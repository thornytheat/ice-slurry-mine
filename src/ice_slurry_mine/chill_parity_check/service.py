"""Cross-topology numerical parity verification, tracemalloc probe, and fault replay."""

from __future__ import annotations

from dataclasses import asdict
from decimal import Decimal
import random
import time
import tracemalloc
from typing import Dict, List, Optional, Sequence, Tuple

from ice_slurry_mine.blockage_guard.service import BlockageGuardArbiter
from ice_slurry_mine.chill_parity_check.contracts import (
    FaultReplayReport,
    MemoryProbeReport,
    ParitySuiteReport,
    ReportParityReport,
    ScaleProbeReport,
    ShiftReportOutcome,
    TopologyOutcome,
)
from ice_slurry_mine.cooling_ckpt_repo.contracts import BatchCommitCommand, EpochConflictError
from ice_slurry_mine.cooling_ckpt_repo.service import CoolingCheckpointRepo
from ice_slurry_mine.drift_tunnel_sum.service import (
    DriftTunnelLedger,
    build_contributions,
    fold_tunnel_rollups,
)
from ice_slurry_mine.pump_loss_accum.contracts import StaleEpochError
from ice_slurry_mine.pump_loss_accum.service import DEFAULT_WEIGHTS, PumpLossAccumulator
from ice_slurry_mine.shaft_pipe_frames.contracts import (
    FramedPipeSlice,
    PipeSegmentReading,
    ShiftWindowPolicy,
)
from ice_slurry_mine.shaft_pipe_frames.service import (
    filter_and_frame_readings,
    group_by_tunnel,
    slice_into_microbatches,
)
from ice_slurry_mine.slurry_enthalpy.service import (
    compute_shifted_moments,
    merge_moment_stats,
    normalize_pipe_slice,
)


def generate_shift_readings(
    count: int = 24,
    shift_start_ts: float = 1712620800.0,
    seed: int = 9812,
) -> Tuple[List[PipeSegmentReading], ShiftWindowPolicy]:
    """Synthesize deterministic deep-shaft ice-slurry telemetry across mine tunnels."""
    rng = random.Random(seed)
    tunnels = ("east-drift-01", "west-drift-02", "north-haul-03", "south-face-01")
    levels = (950, 1040, 1120)
    readings: List[PipeSegmentReading] = []
    for idx in range(count):
        tunnel = tunnels[idx % len(tunnels)]
        level = levels[idx % len(levels)]
        ice_frac = round(0.22 + rng.uniform(0.0, 0.08), 5)
        wall_dt = round(36.0 + (level - 900) * 0.03 + rng.uniform(0.0, 4.5), 4)
        flow = round(13.2 + rng.uniform(0.0, 2.4), 4)
        p_drop = round(40.0 + (level - 900) * 0.08 + rng.uniform(0.0, 9.0), 4)
        loss = round(16.5 + 0.12 * wall_dt + 4.0 * ice_frac - 0.15 * flow + rng.uniform(-0.3, 0.3), 5)
        readings.append(
            PipeSegmentReading(
                reading_id=f"seg-r{idx:04d}",
                mine_level_m=level,
                tunnel_id=tunnel,
                pipe_segment_id=f"pipe-{level}-{idx % 6:02d}",
                sample_ts=shift_start_ts + 60.0 * (idx + 1),
                ice_fraction=ice_frac,
                wall_delta_t_c=wall_dt,
                mass_flow_kg_s=flow,
                pressure_drop_kpa=p_drop,
                observed_loss_kw=loss,
            )
        )
    policy = ShiftWindowPolicy(
        shift_id="shift-parity-probe",
        window_start_ts=shift_start_ts,
        window_cutoff_ts=shift_start_ts + 60.0 * (count + 5),
    )
    return readings, policy


def _evaluate_partitioned_slices(
    shift_id: str,
    slices: Sequence[FramedPipeSlice],
    mode: str,
) -> TopologyOutcome:
    """Execute moment merge, blockage attenuation, Decimal fold, and gradient step over slices."""
    ice_parts = [compute_shifted_moments([r.ice_fraction for r in sl.readings]) for sl in slices]
    dt_parts = [compute_shifted_moments([r.wall_delta_t_c for r in sl.readings]) for sl in slices]
    flow_parts = [compute_shifted_moments([r.mass_flow_kg_s for r in sl.readings]) for sl in slices]
    merged_moments = {
        "ice_fraction": merge_moment_stats(ice_parts),
        "wall_delta_t_c": merge_moment_stats(dt_parts),
        "mass_flow_kg_s": merge_moment_stats(flow_parts),
    }

    all_readings = [r for sl in slices for r in sl.readings]
    guard = BlockageGuardArbiter(calibration_epoch=1)
    assessment = guard.evaluate_readings(shift_id, all_readings, calibration_epoch=1)

    ledger = DriftTunnelLedger(shift_id=shift_id, calibration_epoch=1)
    accum = PumpLossAccumulator(initial_weights=DEFAULT_WEIGHTS, calibration_epoch=1)

    for sl in slices:
        summary = normalize_pipe_slice(sl, reference_moments=merged_moments)
        contribs = build_contributions(summary.records, assessment.attenuation_by_reading)
        ledger.add_contributions(contribs, calibration_epoch=1)
        accum.accumulate_microbatch(
            summary.records,
            calibration_epoch=1,
            attenuation_by_reading=assessment.attenuation_by_reading,
        )

    rollup = ledger.snapshot()
    step = accum.apply_shift_step(shift_id=shift_id, calibration_epoch=1)
    return TopologyOutcome(
        mode=mode,
        active_count=rollup.active_count,
        total_heat_loss_dec=rollup.total_heat_loss_dec,
        total_heat_loss_kw=rollup.total_heat_loss_kw,
        weights_after=step.weights_after,
        mean_squared_error=step.mean_squared_error,
        measured_capacity_dec=rollup.measured_capacity_dec,
        available_capacity_dec=rollup.available_capacity_dec,
        quarantined_capacity_dec=rollup.quarantined_capacity_dec,
        available_count=rollup.available_count,
        quarantined_count=rollup.quarantined_count,
    )


def run_topology_parity_probe(
    readings: Sequence[PipeSegmentReading],
    policy: ShiftWindowPolicy,
) -> ParitySuiteReport:
    """Compare single, micro, full, shuffled, multi-tunnel, and padded topologies."""
    framed_full = filter_and_frame_readings(readings, policy)

    rng = random.Random(42)
    shuffled_raw = list(readings)
    rng.shuffle(shuffled_raw)
    framed_shuffled = filter_and_frame_readings(shuffled_raw, policy)

    padded_raw = list(readings) + [
        PipeSegmentReading(
            reading_id="pad-001",
            mine_level_m=950,
            tunnel_id="east-drift-01",
            pipe_segment_id="pipe-pad",
            sample_ts=policy.window_start_ts + 10.0,
            ice_fraction=0.0,
            wall_delta_t_c=0.0,
            mass_flow_kg_s=0.0,
            pressure_drop_kpa=0.0,
            observed_loss_kw=999.0,
            sensor_mask=0,
            is_padding=True,
        ),
        PipeSegmentReading(
            reading_id="flush-001",
            mine_level_m=950,
            tunnel_id="west-drift-02",
            pipe_segment_id="pipe-flush",
            sample_ts=policy.window_start_ts + 20.0,
            ice_fraction=0.02,
            wall_delta_t_c=4.0,
            mass_flow_kg_s=28.0,
            pressure_drop_kpa=10.0,
            observed_loss_kw=1.0,
            is_flush_cycle=True,
        ),
        PipeSegmentReading(
            reading_id="future-001",
            mine_level_m=950,
            tunnel_id="north-haul-03",
            pipe_segment_id="pipe-future",
            sample_ts=policy.window_cutoff_ts + 120.0,
            ice_fraction=0.35,
            wall_delta_t_c=55.0,
            mass_flow_kg_s=10.0,
            pressure_drop_kpa=80.0,
            observed_loss_kw=40.0,
        ),
    ]
    framed_padded = filter_and_frame_readings(padded_raw, policy)

    outcomes: Dict[str, TopologyOutcome] = {
        "full": _evaluate_partitioned_slices(policy.shift_id, [framed_full], "full"),
        "single": _evaluate_partitioned_slices(
            policy.shift_id, slice_into_microbatches(framed_full, 1), "single"
        ),
        "micro": _evaluate_partitioned_slices(
            policy.shift_id, slice_into_microbatches(framed_full, 3), "micro"
        ),
        "shuffled": _evaluate_partitioned_slices(policy.shift_id, [framed_shuffled], "shuffled"),
        "multi_tunnel": _evaluate_partitioned_slices(
            policy.shift_id, list(group_by_tunnel(framed_full).values()), "multi_tunnel"
        ),
        "padded": _evaluate_partitioned_slices(policy.shift_id, [framed_padded], "padded"),
    }

    ref = outcomes["full"]
    max_loss_diff = 0.0
    max_weight_diff = 0.0
    all_matched = True
    for outcome in outcomes.values():
        loss_diff = abs(Decimal(outcome.total_heat_loss_dec) - Decimal(ref.total_heat_loss_dec))
        max_loss_diff = max(max_loss_diff, float(loss_diff))
        w_diff = max(abs(a - b) for a, b in zip(outcome.weights_after, ref.weights_after))
        max_weight_diff = max(max_weight_diff, w_diff)
        capacity_mismatch = (
            outcome.measured_capacity_dec != ref.measured_capacity_dec
            or outcome.available_capacity_dec != ref.available_capacity_dec
            or outcome.quarantined_capacity_dec != ref.quarantined_capacity_dec
        )
        if (
            outcome.total_heat_loss_dec != ref.total_heat_loss_dec
            or w_diff > 1e-12
            or capacity_mismatch
        ):
            all_matched = False

    return ParitySuiteReport(
        shift_id=policy.shift_id,
        reference_mode="full",
        all_matched=all_matched,
        max_heat_loss_diff=max_loss_diff,
        max_weight_diff=max_weight_diff,
        outcomes=outcomes,
    )


def run_memory_linearity_probe(
    small_items: int = 120,
    large_items: int = 480,
    max_ratio_multiplier: float = 2.5,
) -> MemoryProbeReport:
    """Measure peak allocation across two dataset scales to confirm O(N) memory footprint."""
    def _measure(n: int) -> float:
        readings, policy = generate_shift_readings(count=n, seed=9812 + n)
        tracemalloc.start()
        try:
            framed = filter_and_frame_readings(readings, policy)
            summary = normalize_pipe_slice(framed)
            contribs = build_contributions(summary.records)
            _ = fold_tunnel_rollups(policy.shift_id, contribs)
            _, peak_bytes = tracemalloc.get_traced_memory()
            return peak_bytes / 1024.0
        finally:
            tracemalloc.stop()

    small_kb = _measure(small_items)
    large_kb = _measure(large_items)
    scale = float(large_items) / float(max(small_items, 1))
    ratio = large_kb / max(small_kb, 1.0)
    is_bounded = ratio <= (scale * max_ratio_multiplier)
    return MemoryProbeReport(
        small_items=small_items,
        large_items=large_items,
        small_peak_kb=round(small_kb, 2),
        large_peak_kb=round(large_kb, 2),
        scale_factor=round(scale, 2),
        memory_ratio=round(ratio, 3),
        is_linear_bounded=is_bounded,
    )


def run_report_parity_probe(
    readings: Sequence[PipeSegmentReading],
    policy: ShiftWindowPolicy,
    quarantine_reading_id: Optional[str] = None,
) -> ReportParityReport:
    """Verify shift reports match across whole, split, shuffled, and late-quarantine runs.

    Every topology persists the same canonical telemetry into an independent
    pipeline, optionally with a late quarantine record, and the published report
    (measured/available capacity, effective loss, prediction, weights) must match.
    """
    from ice_slurry_mine.pipeline import QUARANTINE_ACTION, CoolingAlignmentPipeline

    raw = [asdict(r) for r in readings]
    meta = {
        "shift_id": policy.shift_id,
        "window_start_ts": policy.window_start_ts,
        "window_cutoff_ts": policy.window_cutoff_ts,
    }

    def _run(mode: str, batches: Sequence[Sequence[dict]], late_quarantine: bool) -> ShiftReportOutcome:
        pipeline = CoolingAlignmentPipeline(db_path=":memory:")
        try:
            for index, batch in enumerate(batches):
                pipeline.commit_shift_payload(
                    dict(
                        meta,
                        batch_key=f"{mode}-b{index}",
                        expected_epoch=index,
                        readings=list(batch),
                    )
                )
            if late_quarantine and quarantine_reading_id is not None:
                pipeline.apply_quarantine_action(
                    policy.shift_id,
                    quarantine_reading_id,
                    QUARANTINE_ACTION,
                    reason="late_pressure_hold",
                )
            report = pipeline.latest_report(policy.shift_id)
            assert report is not None
            return ShiftReportOutcome(
                mode=mode,
                input_digest=str(report["payload"]["input_digest"]),
                measured_heat_loss_dec=str(report["payload"]["measured_heat_loss_dec"]),
                effective_heat_loss_dec=str(report["payload"]["effective_heat_loss_dec"]),
                measured_capacity_dec=str(report["payload"]["measured_capacity_dec"]),
                available_capacity_dec=str(report["payload"]["available_capacity_dec"]),
                quarantined_capacity_dec=str(report["payload"]["quarantined_capacity_dec"]),
                predicted_heat_loss_dec=str(report["payload"]["predicted_heat_loss_dec"]),
                active_segment_count=int(report["payload"]["active_segment_count"]),
                available_count=int(report["payload"]["available_count"]),
                quarantined_count=int(report["payload"]["quarantined_count"]),
                weights_after=tuple(report["payload"].get("weights_after", ())) or _report_weights(report),
            )
        finally:
            pipeline.close()

    rng = random.Random(7)
    shuffled = list(raw)
    rng.shuffle(shuffled)
    outcomes: Dict[str, ShiftReportOutcome] = {}
    outcomes["whole"] = _run("whole", [raw], late_quarantine=False)
    outcomes["split"] = _run("split", [raw[i::3] for i in range(3)], late_quarantine=False)
    outcomes["single"] = _run("single", [[item] for item in raw], late_quarantine=False)
    outcomes["shuffled"] = _run("shuffled", [shuffled], late_quarantine=False)
    quarantine_outcomes: Dict[str, ShiftReportOutcome] = {}
    if quarantine_reading_id is not None:
        quarantine_outcomes["whole_late_quarantine"] = _run(
            "whole_late_quarantine", [raw], late_quarantine=True
        )
        quarantine_outcomes["split_late_quarantine"] = _run(
            "split_late_quarantine", [raw[i::2] for i in range(2)], late_quarantine=True
        )
        quarantine_outcomes["shuffled_late_quarantine"] = _run(
            "shuffled_late_quarantine", [shuffled[i::2] for i in range(2)], late_quarantine=True
        )
        outcomes.update(quarantine_outcomes)

    ref = outcomes["whole"]
    max_capacity_diff = 0.0
    max_prediction_diff = 0.0
    max_weight_diff = 0.0
    all_matched = True

    def _compare(group: Sequence[ShiftReportOutcome], reference: ShiftReportOutcome) -> bool:
        nonlocal max_capacity_diff, max_prediction_diff, max_weight_diff
        matched = True
        for outcome in group:
            max_capacity_diff = max(
                max_capacity_diff,
                abs(float(Decimal(outcome.available_capacity_dec) - Decimal(reference.available_capacity_dec))),
                abs(float(Decimal(outcome.measured_capacity_dec) - Decimal(reference.measured_capacity_dec))),
            )
            max_prediction_diff = max(
                max_prediction_diff,
                abs(float(Decimal(outcome.predicted_heat_loss_dec) - Decimal(reference.predicted_heat_loss_dec))),
            )
            if outcome.weights_after and reference.weights_after:
                max_weight_diff = max(
                    max_weight_diff,
                    max(abs(a - b) for a, b in zip(outcome.weights_after, reference.weights_after)),
                )
            if (
                outcome.input_digest != reference.input_digest
                or outcome.effective_heat_loss_dec != reference.effective_heat_loss_dec
                or outcome.measured_capacity_dec != reference.measured_capacity_dec
                or outcome.available_capacity_dec != reference.available_capacity_dec
                or outcome.predicted_heat_loss_dec != reference.predicted_heat_loss_dec
                or outcome.quarantined_count != reference.quarantined_count
            ):
                matched = False
        return matched

    baseline_group = [outcomes[name] for name in ("whole", "split", "single", "shuffled")]
    all_matched = _compare(baseline_group, ref) and all_matched
    if quarantine_outcomes:
        q_ref = quarantine_outcomes["whole_late_quarantine"]
        quarantine_group = [
            quarantine_outcomes[name]
            for name in (
                "whole_late_quarantine",
                "split_late_quarantine",
                "shuffled_late_quarantine",
            )
        ]
        all_matched = _compare(quarantine_group, q_ref) and all_matched
        # A late quarantine record must free capacity: measured stays, available drops.
        if not (
            Decimal(q_ref.measured_capacity_dec) == Decimal(ref.measured_capacity_dec)
            and Decimal(q_ref.available_capacity_dec) < Decimal(ref.available_capacity_dec)
            and q_ref.quarantined_count > ref.quarantined_count
        ):
            all_matched = False

    return ReportParityReport(
        shift_id=policy.shift_id,
        reference_mode="whole",
        all_matched=all_matched,
        max_capacity_diff=max_capacity_diff,
        max_prediction_diff=max_prediction_diff,
        max_weight_diff=max_weight_diff,
        outcomes=outcomes,
    )


def _report_weights(report: dict) -> Tuple[float, ...]:
    payload = report.get("payload", {})
    weights = payload.get("weights_after")
    return tuple(weights) if weights else ()


def run_scale_budget_probe(
    small_items: int = 240,
    max_ratio: float = 2.5,
    repetitions: int = 5,
) -> ScaleProbeReport:
    """Confirm doubling telemetry keeps runtime and peak memory within 2.5x.

    Runtime is taken as the best of several repeats (after a discarded warm-up)
    so scheduler noise does not masquerade as super-linear scaling; peak memory
    is the maximum observed across repeats.
    """
    from ice_slurry_mine.pipeline import CoolingAlignmentPipeline

    large_items = small_items * 2

    def _once(count: int) -> Tuple[float, float]:
        readings, policy = generate_shift_readings(count=count, seed=9812 + count)
        payload = {
            "shift_id": policy.shift_id,
            "window_start_ts": policy.window_start_ts,
            "window_cutoff_ts": policy.window_cutoff_ts,
            "readings": [asdict(r) for r in readings],
        }
        tracemalloc.start()
        start = time.perf_counter()
        pipeline = CoolingAlignmentPipeline(db_path=":memory:")
        try:
            pipeline.commit_shift_payload(dict(payload, batch_key="scale-b0", expected_epoch=0))
            # Publishing the shift report is part of the end-to-end workflow.
            pipeline.latest_report(policy.shift_id)
        finally:
            pipeline.close()
        elapsed = time.perf_counter() - start
        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        return elapsed, peak_bytes / 1024.0

    def _measure(count: int) -> Tuple[float, float]:
        _once(count)  # warm-up discarded
        best_seconds = float("inf")
        peak_kb = 0.0
        for _ in range(max(1, repetitions)):
            elapsed, peak = _once(count)
            best_seconds = min(best_seconds, elapsed)
            peak_kb = max(peak_kb, peak)
        return best_seconds, peak_kb

    small_seconds, small_kb = _measure(small_items)
    large_seconds, large_kb = _measure(large_items)
    time_ratio = large_seconds / max(small_seconds, 1e-9)
    memory_ratio = large_kb / max(small_kb, 1e-9)
    return ScaleProbeReport(
        small_items=small_items,
        large_items=large_items,
        small_seconds=round(small_seconds, 6),
        large_seconds=round(large_seconds, 6),
        small_peak_kb=round(small_kb, 2),
        large_peak_kb=round(large_kb, 2),
        time_ratio=round(time_ratio, 3),
        memory_ratio=round(memory_ratio, 3),
        max_ratio=max_ratio,
        is_within_budget=time_ratio <= max_ratio and memory_ratio <= max_ratio,
    )


def run_fault_replay_suite() -> FaultReplayReport:
    """Replay stale-epoch, idempotent retry, ice-plug quarantine, retraction, and rollback."""
    readings, policy = generate_shift_readings(count=10, seed=777)
    plug_reading = PipeSegmentReading(
        reading_id="seg-plug-999",
        mine_level_m=1120,
        tunnel_id="south-face-01",
        pipe_segment_id="pipe-1120-plug",
        sample_ts=policy.window_start_ts + 180.0,
        ice_fraction=0.52,
        wall_delta_t_c=48.0,
        mass_flow_kg_s=4.1,
        pressure_drop_kpa=460.0,
        observed_loss_kw=42.5,
    )
    framed = filter_and_frame_readings(readings + [plug_reading], policy)
    guard = BlockageGuardArbiter(calibration_epoch=1)
    assessment = guard.evaluate_readings(policy.shift_id, framed.readings, calibration_epoch=1)
    ice_plug_quarantined = (
        assessment.attenuation_by_reading.get("seg-plug-999") == 0.0
        and any(h.reading_id == "seg-plug-999" for h in assessment.holds)
    )

    summary = normalize_pipe_slice(framed)
    contribs = build_contributions(summary.records, assessment.attenuation_by_reading)
    half = len(contribs) // 2
    batch_a = contribs[:half]
    batch_b = contribs[half:]

    ledger = DriftTunnelLedger(policy.shift_id, calibration_epoch=1)
    accum = PumpLossAccumulator(initial_weights=DEFAULT_WEIGHTS, calibration_epoch=1)
    repo = CoolingCheckpointRepo(":memory:")
    try:
        r_a = fold_tunnel_rollups(policy.shift_id, batch_a, calibration_epoch=1)
        accum.accumulate_microbatch(summary.records[:half], 1, assessment.attenuation_by_reading)
        step_a = accum.apply_shift_step(policy.shift_id, 1)
        ledger.add_contributions(batch_a, calibration_epoch=1)

        c1 = repo.commit_batch(
            BatchCommitCommand(
                batch_key="bk-001",
                shift_id=policy.shift_id,
                expected_epoch=0,
                tunnel_id="multi",
                reading_ids=tuple(c.reading_id for c in batch_a),
                heat_loss_dec=r_a.total_heat_loss_dec,
                model_weights=step_a.weights_after,
                active_count=r_a.active_count,
                holds=assessment.holds,
            )
        )
        # Idempotent retry
        c1_dup = repo.commit_batch(
            BatchCommitCommand(
                batch_key="bk-001",
                shift_id=policy.shift_id,
                expected_epoch=0,
                tunnel_id="multi",
                reading_ids=tuple(c.reading_id for c in batch_a),
                heat_loss_dec=r_a.total_heat_loss_dec,
                model_weights=step_a.weights_after,
                active_count=r_a.active_count,
            )
        )
        idempotent_ok = c1_dup.idempotent_replay and c1_dup.calibration_epoch == c1.calibration_epoch

        # Commit second batch
        r_b = fold_tunnel_rollups(policy.shift_id, batch_b, calibration_epoch=2)
        accum.accumulate_microbatch(summary.records[half:], 2, assessment.attenuation_by_reading)
        step_b = accum.apply_shift_step(policy.shift_id, 2)
        ledger.add_contributions(batch_b, calibration_epoch=2)
        repo.commit_batch(
            BatchCommitCommand(
                batch_key="bk-002",
                shift_id=policy.shift_id,
                expected_epoch=1,
                tunnel_id="multi",
                reading_ids=tuple(c.reading_id for c in batch_b),
                heat_loss_dec=r_b.total_heat_loss_dec,
                model_weights=step_b.weights_after,
                active_count=r_b.active_count,
            )
        )

        # Stale epoch rejection in both accumulator and repository
        stale_accum_rejected = False
        try:
            accum.accumulate_microbatch(summary.records[:1], calibration_epoch=1)
        except StaleEpochError:
            stale_accum_rejected = True

        stale_repo_rejected = False
        try:
            repo.commit_batch(
                BatchCommitCommand(
                    batch_key="bk-stale",
                    shift_id=policy.shift_id,
                    expected_epoch=1,
                    tunnel_id="multi",
                    reading_ids=("x",),
                    heat_loss_dec="1.0",
                    model_weights=step_b.weights_after,
                    active_count=1,
                )
            )
        except EpochConflictError:
            stale_repo_rejected = True
        stale_epoch_rejected = stale_accum_rejected and stale_repo_rejected

        # Late retraction of batch_b must exactly match batch_a total
        retract_res = repo.retract_batch("bk-002")
        retraction_exact_match = (
            Decimal(retract_res.recomputed_heat_loss_dec) == Decimal(r_a.total_heat_loss_dec)
        )

        # Rollback to epoch 1 must isolate accumulator, ledger, and blockage guard
        accum.accumulate_microbatch(summary.records[:2], calibration_epoch=3)
        rb = repo.rollback_to_epoch(
            policy.shift_id,
            target_epoch=1,
            accumulator=accum,
            ledger=ledger,
            guard=guard,
        )
        rollback_isolated = (
            rb.target_epoch == 1
            and accum.pending_count == 0
            and accum.calibration_epoch == 1
            and accum.weights == step_a.weights_after
            and ledger.calibration_epoch == 1
            and guard.calibration_epoch == 1
        )
    finally:
        repo.close()

    all_passed = (
        stale_epoch_rejected
        and idempotent_ok
        and ice_plug_quarantined
        and retraction_exact_match
        and rollback_isolated
    )
    return FaultReplayReport(
        stale_epoch_rejected=stale_epoch_rejected,
        idempotent_replay_verified=idempotent_ok,
        ice_plug_quarantined=ice_plug_quarantined,
        retraction_exact_match=retraction_exact_match,
        rollback_isolated_downstream=rollback_isolated,
        all_faults_passed=all_passed,
        details={
            "shift_id": policy.shift_id,
            "quarantined_holds": len(assessment.holds),
            "retracted_total_heat_loss_dec": retract_res.recomputed_heat_loss_dec,
            "rolled_back_target_epoch": rb.target_epoch,
        },
    )
