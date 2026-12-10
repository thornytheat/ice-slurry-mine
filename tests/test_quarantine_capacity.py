"""Tests for quarantine-aware shift reports, late hold/release recompute, and reuse."""

from __future__ import annotations

from dataclasses import asdict
from decimal import Decimal
import random
import unittest

from ice_slurry_mine.chill_parity_check import generate_shift_readings
from ice_slurry_mine.pipeline import (
    QUARANTINE_ACTION,
    RELEASE_ACTION,
    CoolingAlignmentPipeline,
    recompute_shift,
)
from ice_slurry_mine.cooling_ckpt_repo.contracts import CanonicalSegment
from ice_slurry_mine.pump_loss_accum.service import predict_total_loss_dec
from ice_slurry_mine.slurry_enthalpy import normalize_pipe_slice


def _base_payload(policy) -> dict:
    return {
        "shift_id": policy.shift_id,
        "window_start_ts": policy.window_start_ts,
        "window_cutoff_ts": policy.window_cutoff_ts,
    }


class TestQuarantineCapacity(unittest.TestCase):
    def _commit_in_batches(self, pipeline, policy, raw_readings, size):
        batches = [raw_readings[i : i + size] for i in range(0, len(raw_readings), size)]
        for index, batch in enumerate(batches):
            pipeline.commit_shift_payload(
                dict(
                    _base_payload(policy),
                    batch_key=f"bk-{index}",
                    expected_epoch=index,
                    readings=list(batch),
                )
            )
        return batches

    def test_hard_plug_frees_available_capacity_but_keeps_measured(self) -> None:
        readings, policy = generate_shift_readings(count=8, seed=9812)
        plug = readings[0]
        # Force a hard plug by rewriting the reading into a quarantined surge.
        from ice_slurry_mine.shaft_pipe_frames import PipeSegmentReading

        plugged = PipeSegmentReading(
            reading_id=plug.reading_id,
            mine_level_m=plug.mine_level_m,
            tunnel_id=plug.tunnel_id,
            pipe_segment_id=plug.pipe_segment_id,
            sample_ts=plug.sample_ts,
            ice_fraction=0.52,
            wall_delta_t_c=plug.wall_delta_t_c,
            mass_flow_kg_s=3.5,
            pressure_drop_kpa=480.0,
            observed_loss_kw=plug.observed_loss_kw,
        )
        readings = [plugged] + readings[1:]
        pipeline = CoolingAlignmentPipeline(":memory:")
        try:
            pipeline.commit_shift_payload(
                dict(_base_payload(policy), batch_key="b0", expected_epoch=0,
                     readings=[asdict(r) for r in readings])
            )
            report = pipeline.latest_report(policy.shift_id)["payload"]
            self.assertEqual(report["quarantined_count"], 1)
            self.assertEqual(report["available_count"], len(readings) - 1)
            self.assertGreater(Decimal(report["quarantined_capacity_dec"]), Decimal("0"))
            self.assertEqual(
                Decimal(report["measured_capacity_dec"]),
                Decimal(report["available_capacity_dec"])
                + Decimal(report["quarantined_capacity_dec"]),
            )
            # Measured heat loss keeps the plug; effective loss excludes it.
            self.assertNotEqual(
                report["measured_heat_loss_dec"], report["effective_heat_loss_dec"]
            )
        finally:
            pipeline.close()

    def test_split_and_shuffled_commits_publish_identical_report(self) -> None:
        readings, policy = generate_shift_readings(count=18, seed=4242)
        raw = [asdict(r) for r in readings]

        whole = CoolingAlignmentPipeline(":memory:")
        split = CoolingAlignmentPipeline(":memory:")
        shuffled_raw = list(raw)
        random.Random(9).shuffle(shuffled_raw)
        try:
            whole.commit_shift_payload(
                dict(_base_payload(policy), batch_key="w", expected_epoch=0, readings=raw)
            )
            self._commit_in_batches(split, policy, shuffled_raw, 5)
            w_report = whole.latest_report(policy.shift_id)
            s_report = split.latest_report(policy.shift_id)
            assert w_report is not None and s_report is not None
            self.assertEqual(w_report["input_digest"], s_report["input_digest"])
            self.assertEqual(
                w_report["payload"]["available_capacity_dec"],
                s_report["payload"]["available_capacity_dec"],
            )
            self.assertEqual(
                w_report["payload"]["predicted_heat_loss_dec"],
                s_report["payload"]["predicted_heat_loss_dec"],
            )
            self.assertEqual(
                w_report["payload"]["effective_heat_loss_dec"],
                s_report["payload"]["effective_heat_loss_dec"],
            )
        finally:
            whole.close()
            split.close()

    def test_late_quarantine_corrects_capacity_and_prediction(self) -> None:
        readings, policy = generate_shift_readings(count=10, seed=77)
        pipeline = CoolingAlignmentPipeline(":memory:")
        try:
            pipeline.commit_shift_payload(
                dict(_base_payload(policy), batch_key="b0", expected_epoch=0,
                     readings=[asdict(r) for r in readings])
            )
            before = pipeline.latest_report(policy.shift_id)
            assert before is not None
            target = readings[3].reading_id
            receipt = pipeline.apply_quarantine_action(
                policy.shift_id, target, QUARANTINE_ACTION, reason="late_scada_hold"
            )
            after = pipeline.latest_report(policy.shift_id)
            assert after is not None
            self.assertFalse(receipt["already_applied"])
            self.assertEqual(receipt["new_calibration_epoch"], before["report_epoch"] + 1)
            self.assertLess(
                Decimal(after["payload"]["available_capacity_dec"]),
                Decimal(before["payload"]["available_capacity_dec"]),
            )
            self.assertNotEqual(
                after["payload"]["predicted_heat_loss_dec"],
                before["payload"]["predicted_heat_loss_dec"],
            )
            # Measured inventory is unchanged by a quarantine record.
            self.assertEqual(
                after["payload"]["measured_capacity_dec"],
                before["payload"]["measured_capacity_dec"],
            )
            # Repeated identical late record is idempotent.
            dup = pipeline.apply_quarantine_action(
                policy.shift_id, target, QUARANTINE_ACTION, reason="late_scada_hold"
            )
            self.assertTrue(dup["already_applied"])
            self.assertEqual(dup["new_calibration_epoch"], receipt["new_calibration_epoch"])
        finally:
            pipeline.close()

    def test_release_restores_capacity_and_old_report_becomes_reusable(self) -> None:
        readings, policy = generate_shift_readings(count=9, seed=31)
        pipeline = CoolingAlignmentPipeline(":memory:")
        try:
            pipeline.commit_shift_payload(
                dict(_base_payload(policy), batch_key="b0", expected_epoch=0,
                     readings=[asdict(r) for r in readings])
            )
            baseline = pipeline.latest_report(policy.shift_id)
            assert baseline is not None
            target = readings[2].reading_id
            pipeline.apply_quarantine_action(policy.shift_id, target, QUARANTINE_ACTION)
            held = pipeline.latest_report(policy.shift_id)
            assert held is not None
            self.assertEqual(held["payload"]["quarantined_count"], 1)

            release = pipeline.apply_quarantine_action(policy.shift_id, target, RELEASE_ACTION)
            self.assertFalse(release["already_applied"])
            restored = pipeline.latest_report(policy.shift_id)
            assert restored is not None
            self.assertEqual(restored["payload"]["quarantined_count"], 0)
            self.assertEqual(
                restored["payload"]["available_capacity_dec"],
                baseline["payload"]["available_capacity_dec"],
            )

            reports = {r["report_epoch"]: r for r in pipeline.list_reports(policy.shift_id)}
            # The original pre-quarantine report is byte-identical in inputs and
            # therefore reusable again; the quarantined report is superseded.
            self.assertEqual(reports[baseline["report_epoch"]]["status"], "REUSABLE")
            self.assertEqual(reports[held["report_epoch"]]["status"], "SUPERSEDED")
            self.assertEqual(reports[release["new_calibration_epoch"]]["status"], "CURRENT")
        finally:
            pipeline.close()

    def test_recompute_is_partition_and_order_invariant(self) -> None:
        readings, policy = generate_shift_readings(count=15, seed=555)
        window = (policy.window_start_ts, policy.window_cutoff_ts)
        segments = [
            CanonicalSegment.from_reading(r, "b") for r in readings
        ]
        shuffled = list(segments)
        random.Random(3).shuffle(shuffled)
        overrides = {readings[0].reading_id: {
            "action": QUARANTINE_ACTION, "reason": "x", "attenuation_factor": 0.0,
        }}
        a = recompute_shift(policy.shift_id, 1, window, segments, overrides)
        b = recompute_shift(policy.shift_id, 1, window, shuffled, overrides)
        self.assertEqual(a.metrics, b.metrics)
        self.assertEqual(a.weights, b.weights)
        self.assertEqual(a.report["input_digest"], b.report["input_digest"])

    def test_prediction_drops_fully_quarantined_segment(self) -> None:
        readings, policy = generate_shift_readings(count=6, seed=101)
        from ice_slurry_mine.shaft_pipe_frames.service import filter_and_frame_readings

        framed = filter_and_frame_readings(readings, policy)
        summary = normalize_pipe_slice(framed)
        weights = (18.0, 1.0, 2.0, -1.0)
        full = predict_total_loss_dec(summary.records, weights)
        att = {r.reading_id: 1.0 for r in readings}
        att[readings[0].reading_id] = 0.0
        held = predict_total_loss_dec(summary.records, weights, attenuation_by_reading=att)
        self.assertNotEqual(full, held)
        # Fully zero attenuation on every segment predicts a net zero shift.
        zero_all = {r.reading_id: 0.0 for r in readings}
        self.assertEqual(
            Decimal(predict_total_loss_dec(summary.records, weights, zero_all)),
            Decimal("0"),
        )

    def test_quarantine_persists_across_reopen_and_rollback(self) -> None:
        import os
        import tempfile

        readings, policy = generate_shift_readings(count=8, seed=303)
        base = _base_payload(policy)
        target = readings[0].reading_id
        with tempfile.TemporaryDirectory() as tmp:
            db_path = os.path.join(tmp, "mine.sqlite3")
            pipeline = CoolingAlignmentPipeline(db_path)
            pipeline.commit_shift_payload(
                dict(base, batch_key="b0", expected_epoch=0,
                     readings=[asdict(r) for r in readings[:4]])
            )
            pipeline.commit_shift_payload(
                dict(base, batch_key="b1", expected_epoch=1,
                     readings=[asdict(r) for r in readings[4:]])
            )
            pipeline.apply_quarantine_action(policy.shift_id, target, QUARANTINE_ACTION)
            held_epoch = pipeline.latest_report(policy.shift_id)["report_epoch"]
            held_capacity = pipeline.latest_report(policy.shift_id)["payload"]["available_capacity_dec"]
            pipeline.close()

            reopened = CoolingAlignmentPipeline(db_path)
            try:
                rep = reopened.latest_report(policy.shift_id)
                assert rep is not None
                self.assertEqual(rep["payload"]["available_capacity_dec"], held_capacity)
                self.assertEqual(rep["payload"]["quarantined_count"], 1)
                # Rolling back past the quarantine epoch drops the override.
                reopened.rollback_shift(policy.shift_id, target_epoch=held_epoch - 1)
                post = reopened.latest_report(policy.shift_id)
                assert post is not None
                self.assertEqual(post["payload"]["quarantined_count"], 0)
                self.assertGreater(
                    Decimal(post["payload"]["available_capacity_dec"]),
                    Decimal(held_capacity),
                )
            finally:
                reopened.close()

    def test_incremental_commit_count_matches_single_pass(self) -> None:
        readings, policy = generate_shift_readings(count=24, seed=808)
        base = _base_payload(policy)
        whole = CoolingAlignmentPipeline(":memory:")
        split = CoolingAlignmentPipeline(":memory:")
        try:
            whole.commit_shift_payload(
                dict(base, batch_key="w", expected_epoch=0,
                     readings=[asdict(r) for r in readings])
            )
            for index in range(0, len(readings), 7):
                chunk = readings[index : index + 7]
                split.commit_shift_payload(
                    dict(base, batch_key=f"s{index}", expected_epoch=index // 7,
                         readings=[asdict(r) for r in chunk])
                )
            w = whole.latest_report(policy.shift_id)["payload"]
            s = split.latest_report(policy.shift_id)["payload"]
            for key in (
                "active_segment_count",
                "available_count",
                "quarantined_count",
                "measured_capacity_dec",
                "available_capacity_dec",
                "effective_heat_loss_dec",
                "predicted_heat_loss_dec",
            ):
                self.assertEqual(w[key], s[key], key)
        finally:
            whole.close()
            split.close()


if __name__ == "__main__":
    unittest.main()
