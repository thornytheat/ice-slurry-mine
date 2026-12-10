"""SQLite WAL repository for shift epochs, idempotent pipe batches, and blockage holds."""

from __future__ import annotations

from decimal import Decimal
import json
import sqlite3
import time
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

from ice_slurry_mine.blockage_guard.service import BlockageGuardArbiter
from ice_slurry_mine.cooling_ckpt_repo.contracts import (
    BatchCommitCommand,
    CanonicalSegment,
    CommitReceipt,
    CoolingCkptError,
    EpochConflictError,
    EpochMetrics,
    EpochSnapshot,
    LateQuarantineReceipt,
    RetractionReceipt,
    RollbackReceipt,
    ShiftReportRecord,
)
from ice_slurry_mine.drift_tunnel_sum.service import DriftTunnelLedger, pairwise_decimal_sum
from ice_slurry_mine.pump_loss_accum.service import DEFAULT_WEIGHTS, PumpLossAccumulator

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS cooling_epochs (
    shift_id TEXT NOT NULL,
    calibration_epoch INTEGER NOT NULL,
    model_weights_json TEXT NOT NULL,
    total_heat_loss_dec TEXT NOT NULL,
    active_segment_count INTEGER NOT NULL,
    status TEXT NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY (shift_id, calibration_epoch)
);

CREATE TABLE IF NOT EXISTS pipe_batches (
    batch_key TEXT PRIMARY KEY,
    shift_id TEXT NOT NULL,
    calibration_epoch INTEGER NOT NULL,
    tunnel_id TEXT NOT NULL,
    reading_ids_json TEXT NOT NULL,
    heat_loss_dec TEXT NOT NULL,
    model_weights_json TEXT NOT NULL,
    active_count INTEGER NOT NULL,
    retracted INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS blockage_holds (
    hold_id TEXT PRIMARY KEY,
    shift_id TEXT NOT NULL,
    calibration_epoch INTEGER NOT NULL,
    reading_id TEXT NOT NULL,
    tunnel_id TEXT NOT NULL,
    pipe_segment_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    pressure_drop_kpa REAL NOT NULL,
    attenuation_factor REAL NOT NULL,
    status TEXT NOT NULL,
    created_at REAL NOT NULL
);

-- Canonical per-shift telemetry so a shift report and heat-loss prediction can
-- be recomputed identically for whole-batch, split-batch, or out-of-order input.
CREATE TABLE IF NOT EXISTS shift_windows (
    shift_id TEXT PRIMARY KEY,
    window_start_ts REAL NOT NULL,
    window_cutoff_ts REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS shift_segments (
    shift_id TEXT NOT NULL,
    reading_id TEXT NOT NULL,
    mine_level_m INTEGER NOT NULL,
    tunnel_id TEXT NOT NULL,
    pipe_segment_id TEXT NOT NULL,
    sample_ts REAL NOT NULL,
    ice_fraction REAL NOT NULL,
    wall_delta_t_c REAL NOT NULL,
    mass_flow_kg_s REAL NOT NULL,
    pressure_drop_kpa REAL NOT NULL,
    observed_loss_kw REAL NOT NULL,
    sensor_mask INTEGER NOT NULL,
    is_flush_cycle INTEGER NOT NULL,
    is_padding INTEGER NOT NULL,
    batch_key TEXT NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY (shift_id, reading_id)
);

-- Late-arriving quarantine records / releases override automatic guard output.
CREATE TABLE IF NOT EXISTS blockage_overrides (
    shift_id TEXT NOT NULL,
    reading_id TEXT NOT NULL,
    action TEXT NOT NULL,
    reason TEXT NOT NULL,
    attenuation_factor REAL NOT NULL,
    calibration_epoch INTEGER NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY (shift_id, reading_id)
);

-- Published shift reports are retained with an input digest so the system can
-- decide which previously published results are still usable after a recompute.
CREATE TABLE IF NOT EXISTS shift_reports (
    shift_id TEXT NOT NULL,
    report_epoch INTEGER NOT NULL,
    input_digest TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY (shift_id, report_epoch)
);

CREATE INDEX IF NOT EXISTS idx_shift_segments_batch
    ON shift_segments (shift_id, batch_key);
CREATE INDEX IF NOT EXISTS idx_shift_reports_shift
    ON shift_reports (shift_id, report_epoch);
"""

_EPOCH_EXTRA_COLUMNS = (
    ("measured_capacity_dec", "TEXT NOT NULL DEFAULT '0'"),
    ("available_capacity_dec", "TEXT NOT NULL DEFAULT '0'"),
    ("quarantined_capacity_dec", "TEXT NOT NULL DEFAULT '0'"),
    ("predicted_heat_loss_dec", "TEXT NOT NULL DEFAULT '0'"),
    ("available_count", "INTEGER NOT NULL DEFAULT 0"),
    ("quarantined_count", "INTEGER NOT NULL DEFAULT 0"),
    ("input_digest", "TEXT NOT NULL DEFAULT ''"),
)

REPORT_CURRENT = "CURRENT"
REPORT_REUSABLE = "REUSABLE"
REPORT_SUPERSEDED = "SUPERSEDED"

_OVERRIDE_ACTIONS = {"quarantine", "release"}
QUARANTINE_ACTION = "quarantine"
RELEASE_ACTION = "release"


def _parse_weights(raw_json: str) -> Tuple[float, float, float, float]:
    vals = json.loads(raw_json)
    return (float(vals[0]), float(vals[1]), float(vals[2]), float(vals[3]))


def _segment_sort_key(segment: CanonicalSegment) -> Tuple[int, str, str, float, str]:
    return (
        segment.mine_level_m,
        segment.tunnel_id,
        segment.pipe_segment_id,
        segment.sample_ts,
        segment.reading_id,
    )


class CoolingCheckpointRepo:
    """SQLite WAL checkpoint ledger with BEGIN IMMEDIATE optimistic concurrency."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._db_path = db_path
        self._conn = sqlite3.connect(
            db_path,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        if db_path != ":memory:":
            self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA foreign_keys=ON;")
        self._conn.execute("PRAGMA busy_timeout=5000;")
        self._conn.executescript(_SCHEMA_SQL)
        self._migrate_epoch_columns()

    def _migrate_epoch_columns(self) -> None:
        existing = {
            str(row["name"])
            for row in self._conn.execute("PRAGMA table_info(cooling_epochs)").fetchall()
        }
        for column, decl in _EPOCH_EXTRA_COLUMNS:
            if column not in existing:
                self._conn.execute(f"ALTER TABLE cooling_epochs ADD COLUMN {column} {decl}")

    def close(self) -> None:
        self._conn.close()

    # ------------------------------------------------------------------
    # Read helpers
    # ------------------------------------------------------------------
    def _active_epoch_row(self, shift_id: str) -> Optional[sqlite3.Row]:
        return self._conn.execute(
            """
            SELECT * FROM cooling_epochs
            WHERE shift_id = ? AND status = 'COMMITTED'
            ORDER BY calibration_epoch DESC
            LIMIT 1
            """,
            (shift_id,),
        ).fetchone()

    def active_epoch(self, shift_id: str) -> int:
        row = self._active_epoch_row(shift_id)
        return int(row["calibration_epoch"]) if row else 0

    def has_batch(self, batch_key: str) -> bool:
        row = self._conn.execute(
            "SELECT 1 FROM pipe_batches WHERE batch_key = ?",
            (batch_key,),
        ).fetchone()
        return row is not None

    def shift_id_for_batch(self, batch_key: str) -> Optional[str]:
        row = self._conn.execute(
            "SELECT shift_id FROM pipe_batches WHERE batch_key = ?",
            (batch_key,),
        ).fetchone()
        return str(row["shift_id"]) if row else None

    def load_segments_by_ids(
        self, shift_id: str, reading_ids: Sequence[str]
    ) -> Dict[str, CanonicalSegment]:
        """Fetch only the stored segments that collide with an incoming batch."""
        ids = list(dict.fromkeys(str(rid) for rid in reading_ids))
        if not ids:
            return {}
        found: Dict[str, CanonicalSegment] = {}
        chunk = 500
        for start in range(0, len(ids), chunk):
            part = ids[start : start + chunk]
            placeholders = ",".join("?" for _ in part)
            rows = self._conn.execute(
                f"SELECT * FROM shift_segments WHERE shift_id = ? AND reading_id IN ({placeholders})",
                (shift_id, *part),
            ).fetchall()
            for row in rows:
                segment = CanonicalSegment.from_row(row)
                found[segment.reading_id] = segment
        return found

    def latest_epoch_snapshot(self, shift_id: str) -> Optional[Dict[str, object]]:
        row = self._active_epoch_row(shift_id)
        if row is None:
            return None
        return {
            "calibration_epoch": int(row["calibration_epoch"]),
            "total_heat_loss_dec": str(row["total_heat_loss_dec"]),
            "measured_capacity_dec": str(row["measured_capacity_dec"]),
            "available_capacity_dec": str(row["available_capacity_dec"]),
            "quarantined_capacity_dec": str(row["quarantined_capacity_dec"]),
            "predicted_heat_loss_dec": str(row["predicted_heat_loss_dec"]),
            "active_segment_count": int(row["active_segment_count"]),
            "available_count": int(row["available_count"]),
            "quarantined_count": int(row["quarantined_count"]),
            "input_digest": str(row["input_digest"]),
        }

    def _batch_row(self, batch_key: str) -> Optional[sqlite3.Row]:
        return self._conn.execute(
            "SELECT * FROM pipe_batches WHERE batch_key = ?",
            (batch_key,),
        ).fetchone()

    def load_window(self, shift_id: str) -> Optional[Tuple[float, float]]:
        row = self._conn.execute(
            "SELECT window_start_ts, window_cutoff_ts FROM shift_windows WHERE shift_id = ?",
            (shift_id,),
        ).fetchone()
        if row is None:
            return None
        return float(row["window_start_ts"]), float(row["window_cutoff_ts"])

    def load_segments(self, shift_id: str) -> List[CanonicalSegment]:
        rows = self._conn.execute(
            "SELECT * FROM shift_segments WHERE shift_id = ? ORDER BY reading_id ASC",
            (shift_id,),
        ).fetchall()
        return [CanonicalSegment.from_row(row) for row in rows]

    def load_segments_upto_epoch(self, shift_id: str, epoch: int) -> List[CanonicalSegment]:
        """Segments belonging to non-retracted batches committed at or before ``epoch``."""
        rows = self._conn.execute(
            """
            SELECT s.* FROM shift_segments AS s
            JOIN pipe_batches AS b ON b.batch_key = s.batch_key
            WHERE s.shift_id = ? AND b.calibration_epoch <= ? AND b.retracted = 0
            ORDER BY s.reading_id ASC
            """,
            (shift_id, epoch),
        ).fetchall()
        return [CanonicalSegment.from_row(row) for row in rows]

    def load_overrides_upto_epoch(
        self, shift_id: str, epoch: int
    ) -> Dict[str, Dict[str, object]]:
        rows = self._conn.execute(
            """
            SELECT reading_id, action, reason, attenuation_factor, calibration_epoch
            FROM blockage_overrides
            WHERE shift_id = ? AND calibration_epoch <= ?
            ORDER BY reading_id ASC
            """,
            (shift_id, epoch),
        ).fetchall()
        return {
            str(row["reading_id"]): {
                "action": str(row["action"]),
                "reason": str(row["reason"]),
                "attenuation_factor": float(row["attenuation_factor"]),
                "calibration_epoch": int(row["calibration_epoch"]),
            }
            for row in rows
        }

    def load_overrides(self, shift_id: str) -> Dict[str, Dict[str, object]]:
        rows = self._conn.execute(
            """
            SELECT reading_id, action, reason, attenuation_factor, calibration_epoch
            FROM blockage_overrides WHERE shift_id = ?
            ORDER BY reading_id ASC
            """,
            (shift_id,),
        ).fetchall()
        return {
            str(row["reading_id"]): {
                "action": str(row["action"]),
                "reason": str(row["reason"]),
                "attenuation_factor": float(row["attenuation_factor"]),
                "calibration_epoch": int(row["calibration_epoch"]),
            }
            for row in rows
        }

    def list_reports(self, shift_id: str) -> List[ShiftReportRecord]:
        rows = self._conn.execute(
            """
            SELECT * FROM shift_reports WHERE shift_id = ?
            ORDER BY report_epoch ASC
            """,
            (shift_id,),
        ).fetchall()
        return [
            ShiftReportRecord(
                shift_id=str(row["shift_id"]),
                report_epoch=int(row["report_epoch"]),
                input_digest=str(row["input_digest"]),
                payload=json.loads(row["payload_json"]),
                status=str(row["status"]),
                created_at=float(row["created_at"]),
            )
            for row in rows
        ]

    def latest_report(self, shift_id: str) -> Optional[ShiftReportRecord]:
        """Return the CURRENT report, falling back to the highest published epoch."""
        reports = self.list_reports(shift_id)
        for report in reversed(reports):
            if report.status == REPORT_CURRENT:
                return report
        return reports[-1] if reports else None

    # ------------------------------------------------------------------
    # Low-level writes (must be called inside an open transaction)
    # ------------------------------------------------------------------
    def _upsert_window(self, shift_id: str, start: float, cutoff: float, now: float) -> None:
        # Union bounds keep the framing window independent of split/arrival order.
        self._conn.execute(
            """
            INSERT INTO shift_windows (shift_id, window_start_ts, window_cutoff_ts, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(shift_id) DO UPDATE SET
                window_start_ts = MIN(shift_windows.window_start_ts, excluded.window_start_ts),
                window_cutoff_ts = MAX(shift_windows.window_cutoff_ts, excluded.window_cutoff_ts),
                updated_at = excluded.updated_at
            """,
            (shift_id, float(start), float(cutoff), now),
        )

    def _upsert_segments(
        self,
        shift_id: str,
        segments: Iterable[CanonicalSegment],
        now: float,
    ) -> int:
        """Insert segments, resolving duplicate reading_id by canonical order, not arrival."""
        incoming = list(segments)
        if not incoming:
            return 0
        # Only probe the IDs in this batch so incremental ingestion stays O(batch)
        # rather than scanning every stored segment of the shift.
        existing = self.load_segments_by_ids(shift_id, [s.reading_id for s in incoming])
        inserted = 0
        for segment in incoming:
            current = existing.get(segment.reading_id)
            if current is not None:
                # Keep the canonically smaller record; ignore arrival order.
                if _segment_sort_key(segment) >= _segment_sort_key(current):
                    continue
                self._conn.execute(
                    """
                    UPDATE shift_segments SET
                        mine_level_m = ?, tunnel_id = ?, pipe_segment_id = ?,
                        sample_ts = ?, ice_fraction = ?, wall_delta_t_c = ?,
                        mass_flow_kg_s = ?, pressure_drop_kpa = ?, observed_loss_kw = ?,
                        sensor_mask = ?, is_flush_cycle = ?, is_padding = ?,
                        batch_key = ?, created_at = ?
                    WHERE shift_id = ? AND reading_id = ?
                    """,
                    (
                        segment.mine_level_m,
                        segment.tunnel_id,
                        segment.pipe_segment_id,
                        segment.sample_ts,
                        segment.ice_fraction,
                        segment.wall_delta_t_c,
                        segment.mass_flow_kg_s,
                        segment.pressure_drop_kpa,
                        segment.observed_loss_kw,
                        segment.sensor_mask,
                        1 if segment.is_flush_cycle else 0,
                        1 if segment.is_padding else 0,
                        segment.batch_key,
                        now,
                        shift_id,
                        segment.reading_id,
                    ),
                )
                existing[segment.reading_id] = segment
                inserted += 1
                continue
            self._conn.execute(
                """
                INSERT INTO shift_segments (
                    shift_id, reading_id, mine_level_m, tunnel_id, pipe_segment_id,
                    sample_ts, ice_fraction, wall_delta_t_c, mass_flow_kg_s,
                    pressure_drop_kpa, observed_loss_kw, sensor_mask,
                    is_flush_cycle, is_padding, batch_key, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (shift_id, *segment.to_row(), now),
            )
            existing[segment.reading_id] = segment
            inserted += 1
        return inserted

    def _upsert_override(
        self,
        shift_id: str,
        reading_id: str,
        action: str,
        reason: str,
        attenuation_factor: float,
        calibration_epoch: int,
        now: float,
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO blockage_overrides (
                shift_id, reading_id, action, reason, attenuation_factor,
                calibration_epoch, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(shift_id, reading_id) DO UPDATE SET
                action = excluded.action,
                reason = excluded.reason,
                attenuation_factor = excluded.attenuation_factor,
                calibration_epoch = excluded.calibration_epoch,
                updated_at = excluded.updated_at
            """,
            (
                shift_id,
                reading_id,
                action,
                reason,
                float(attenuation_factor),
                int(calibration_epoch),
                now,
            ),
        )

    def _clear_holds(self, shift_id: str) -> None:
        self._conn.execute("DELETE FROM blockage_holds WHERE shift_id = ?", (shift_id,))

    def _insert_holds(
        self,
        shift_id: str,
        epoch: int,
        holds: Sequence[object],
        now: float,
    ) -> int:
        recorded = 0
        for hold in holds:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO blockage_holds (
                    hold_id, shift_id, calibration_epoch, reading_id,
                    tunnel_id, pipe_segment_id, reason, pressure_drop_kpa,
                    attenuation_factor, status, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'ACTIVE', ?)
                """,
                (
                    hold.hold_id,
                    shift_id,
                    epoch,
                    hold.reading_id,
                    hold.tunnel_id,
                    hold.pipe_segment_id,
                    hold.reason,
                    hold.pressure_drop_kpa,
                    hold.attenuation_factor,
                    now,
                ),
            )
            recorded += 1
        return recorded

    def _write_epoch(
        self,
        shift_id: str,
        epoch: int,
        weights: Tuple[float, float, float, float],
        total_heat_loss_dec: str,
        active_count: int,
        metrics: Optional[EpochMetrics],
        now: float,
    ) -> None:
        if metrics is not None:
            metrics.validate()
        self._conn.execute(
            """
            INSERT OR REPLACE INTO cooling_epochs (
                shift_id, calibration_epoch, model_weights_json,
                total_heat_loss_dec, active_segment_count, status, updated_at,
                measured_capacity_dec, available_capacity_dec,
                quarantined_capacity_dec, predicted_heat_loss_dec,
                available_count, quarantined_count, input_digest
            ) VALUES (?, ?, ?, ?, ?, 'COMMITTED', ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                shift_id,
                epoch,
                json.dumps(list(weights)),
                total_heat_loss_dec,
                active_count,
                now,
                metrics.measured_capacity_dec if metrics else "0",
                metrics.available_capacity_dec if metrics else "0",
                metrics.quarantined_capacity_dec if metrics else "0",
                metrics.predicted_heat_loss_dec if metrics else "0",
                metrics.available_count if metrics else 0,
                metrics.quarantined_count if metrics else 0,
                metrics.input_digest if metrics else "",
            ),
        )

    def _publish_report(
        self,
        shift_id: str,
        epoch: int,
        input_digest: str,
        payload_json: str,
        now: float,
    ) -> str:
        """Insert a report and reclassify earlier ones by input-digest equivalence.

        A previously published report remains reusable only when the canonical
        inputs that produced it still match the freshly recomputed digest.
        """
        rows = self._conn.execute(
            "SELECT report_epoch, input_digest FROM shift_reports WHERE shift_id = ?",
            (shift_id,),
        ).fetchall()
        for row in rows:
            prior_epoch = int(row["report_epoch"])
            prior_digest = str(row["input_digest"])
            if prior_digest == input_digest:
                status = REPORT_CURRENT if prior_epoch == epoch else REPORT_REUSABLE
            else:
                status = REPORT_SUPERSEDED
            self._conn.execute(
                "UPDATE shift_reports SET status = ? WHERE shift_id = ? AND report_epoch = ?",
                (status, shift_id, prior_epoch),
            )
        self._conn.execute(
            """
            INSERT OR REPLACE INTO shift_reports (
                shift_id, report_epoch, input_digest, payload_json, status, created_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (shift_id, epoch, input_digest, payload_json, REPORT_CURRENT, now),
        )
        return REPORT_CURRENT

    def _recompute_active_totals(self, shift_id: str) -> Tuple[str, int]:
        rows = self._conn.execute(
            """
            SELECT heat_loss_dec, active_count FROM pipe_batches
            WHERE shift_id = ? AND retracted = 0
            ORDER BY batch_key ASC
            """,
            (shift_id,),
        ).fetchall()
        decimals = [Decimal(row["heat_loss_dec"]) for row in rows]
        total_dec = pairwise_decimal_sum(decimals)
        total_count = sum(int(row["active_count"]) for row in rows)
        return format(total_dec, "f"), total_count

    # ------------------------------------------------------------------
    # Public commit / retract / rollback
    # ------------------------------------------------------------------
    def commit_batch(self, cmd: BatchCommitCommand) -> CommitReceipt:
        """Atomically commit a pipe batch with idempotent replay and optimistic epoch guard.

        When ``cmd.metrics`` is supplied the epoch totals come from the canonical
        whole-shift recompute rather than summing per-batch heat loss, so the
        same readings produce identical reports regardless of batch boundaries.
        """
        if not cmd.batch_key.strip() or not cmd.shift_id.strip():
            raise CoolingCkptError("batch_key and shift_id must be non-empty")

        now = time.time()
        self._conn.execute("BEGIN IMMEDIATE;")
        try:
            existing = self._conn.execute(
                "SELECT * FROM pipe_batches WHERE batch_key = ?",
                (cmd.batch_key,),
            ).fetchone()
            if existing is not None:
                latest = self._active_epoch_row(existing["shift_id"])
                epoch_num = int(latest["calibration_epoch"]) if latest else int(existing["calibration_epoch"])
                total_dec = str(latest["total_heat_loss_dec"]) if latest else str(existing["heat_loss_dec"])
                active_cnt = int(latest["active_segment_count"]) if latest else int(existing["active_count"])
                weights = _parse_weights(latest["model_weights_json"]) if latest else _parse_weights(existing["model_weights_json"])
                self._conn.execute("COMMIT;")
                return self._receipt_from_epoch_row(
                    batch_key=cmd.batch_key,
                    shift_id=str(existing["shift_id"]),
                    epoch_row=latest,
                    fallback_epoch=epoch_num,
                    fallback_total=total_dec,
                    fallback_count=active_cnt,
                    fallback_weights=weights,
                    idempotent_replay=True,
                    holds_recorded=0,
                )

            current = self._active_epoch_row(cmd.shift_id)
            current_epoch = int(current["calibration_epoch"]) if current else 0
            if cmd.expected_epoch != current_epoch:
                raise EpochConflictError(
                    f"Optimistic lock mismatch for {cmd.shift_id}: expected epoch {cmd.expected_epoch}, active is {current_epoch}"
                )

            next_epoch = current_epoch + 1
            weights_json = json.dumps(list(cmd.model_weights))
            self._conn.execute(
                """
                INSERT INTO pipe_batches (
                    batch_key, shift_id, calibration_epoch, tunnel_id,
                    reading_ids_json, heat_loss_dec, model_weights_json,
                    active_count, retracted, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?)
                """,
                (
                    cmd.batch_key,
                    cmd.shift_id,
                    next_epoch,
                    cmd.tunnel_id,
                    json.dumps(list(cmd.reading_ids)),
                    cmd.heat_loss_dec,
                    weights_json,
                    cmd.active_count,
                    now,
                ),
            )

            if cmd.segments:
                self._upsert_segments(cmd.shift_id, cmd.segments, now)
            if cmd.window_start_ts is not None and cmd.window_cutoff_ts is not None:
                self._upsert_window(
                    cmd.shift_id, cmd.window_start_ts, cmd.window_cutoff_ts, now
                )
            for reading_id, action, reason, attenuation in cmd.overrides:
                self._upsert_override(
                    cmd.shift_id,
                    str(reading_id),
                    str(action),
                    str(reason),
                    float(attenuation),
                    next_epoch,
                    now,
                )

            if cmd.replace_holds:
                self._clear_holds(cmd.shift_id)
            holds_recorded = self._insert_holds(cmd.shift_id, next_epoch, cmd.holds, now)

            if cmd.metrics is not None:
                total_dec = cmd.metrics.total_heat_loss_dec
                total_count = cmd.metrics.active_segment_count
            else:
                total_dec, total_count = self._recompute_active_totals(cmd.shift_id)
            self._write_epoch(
                shift_id=cmd.shift_id,
                epoch=next_epoch,
                weights=cmd.model_weights,
                total_heat_loss_dec=total_dec,
                active_count=total_count,
                metrics=cmd.metrics,
                now=now,
            )
            if cmd.metrics is not None and cmd.report_payload_json is not None:
                self._publish_report(
                    cmd.shift_id,
                    next_epoch,
                    cmd.metrics.input_digest,
                    cmd.report_payload_json,
                    now,
                )
            self._conn.execute("COMMIT;")
            return CommitReceipt(
                batch_key=cmd.batch_key,
                shift_id=cmd.shift_id,
                calibration_epoch=next_epoch,
                total_heat_loss_dec=total_dec,
                active_segment_count=total_count,
                model_weights=cmd.model_weights,
                idempotent_replay=False,
                holds_recorded=holds_recorded,
                measured_capacity_dec=cmd.metrics.measured_capacity_dec if cmd.metrics else "0",
                available_capacity_dec=cmd.metrics.available_capacity_dec if cmd.metrics else "0",
                quarantined_capacity_dec=cmd.metrics.quarantined_capacity_dec if cmd.metrics else "0",
                predicted_heat_loss_dec=cmd.metrics.predicted_heat_loss_dec if cmd.metrics else "0",
                available_count=cmd.metrics.available_count if cmd.metrics else 0,
                quarantined_count=cmd.metrics.quarantined_count if cmd.metrics else 0,
                input_digest=cmd.metrics.input_digest if cmd.metrics else "",
            )
        except Exception:
            self._conn.execute("ROLLBACK;")
            raise

    def _receipt_from_epoch_row(
        self,
        batch_key: str,
        shift_id: str,
        epoch_row: Optional[sqlite3.Row],
        fallback_epoch: int,
        fallback_total: str,
        fallback_count: int,
        fallback_weights: Tuple[float, float, float, float],
        idempotent_replay: bool,
        holds_recorded: int,
    ) -> CommitReceipt:
        if epoch_row is None:
            return CommitReceipt(
                batch_key=batch_key,
                shift_id=shift_id,
                calibration_epoch=fallback_epoch,
                total_heat_loss_dec=fallback_total,
                active_segment_count=fallback_count,
                model_weights=fallback_weights,
                idempotent_replay=idempotent_replay,
                holds_recorded=holds_recorded,
            )
        return CommitReceipt(
            batch_key=batch_key,
            shift_id=shift_id,
            calibration_epoch=int(epoch_row["calibration_epoch"]),
            total_heat_loss_dec=str(epoch_row["total_heat_loss_dec"]),
            active_segment_count=int(epoch_row["active_segment_count"]),
            model_weights=_parse_weights(epoch_row["model_weights_json"]),
            idempotent_replay=idempotent_replay,
            holds_recorded=holds_recorded,
            measured_capacity_dec=str(epoch_row["measured_capacity_dec"]),
            available_capacity_dec=str(epoch_row["available_capacity_dec"]),
            quarantined_capacity_dec=str(epoch_row["quarantined_capacity_dec"]),
            predicted_heat_loss_dec=str(epoch_row["predicted_heat_loss_dec"]),
            available_count=int(epoch_row["available_count"]),
            quarantined_count=int(epoch_row["quarantined_count"]),
            input_digest=str(epoch_row["input_digest"]),
        )

    def retract_batch(self, batch_key: str) -> RetractionReceipt:
        """Retract a committed pipe batch and recompute exact shift heat loss."""
        now = time.time()
        self._conn.execute("BEGIN IMMEDIATE;")
        try:
            row = self._conn.execute(
                "SELECT * FROM pipe_batches WHERE batch_key = ?",
                (batch_key,),
            ).fetchone()
            if row is None:
                raise CoolingCkptError(f"Unknown batch_key: {batch_key}")

            shift_id = str(row["shift_id"])
            current = self._active_epoch_row(shift_id)
            current_epoch = int(current["calibration_epoch"]) if current else int(row["calibration_epoch"])
            if int(row["retracted"]) == 1:
                total_dec, total_count = self._recompute_active_totals(shift_id)
                self._conn.execute("COMMIT;")
                return RetractionReceipt(
                    batch_key=batch_key,
                    shift_id=shift_id,
                    new_calibration_epoch=current_epoch,
                    recomputed_heat_loss_dec=total_dec,
                    active_segment_count=total_count,
                    already_retracted=True,
                    measured_capacity_dec=str(current["measured_capacity_dec"]) if current else "0",
                    available_capacity_dec=str(current["available_capacity_dec"]) if current else "0",
                    quarantined_capacity_dec=str(current["quarantined_capacity_dec"]) if current else "0",
                    predicted_heat_loss_dec=str(current["predicted_heat_loss_dec"]) if current else "0",
                    available_count=int(current["available_count"]) if current else 0,
                    quarantined_count=int(current["quarantined_count"]) if current else 0,
                    input_digest=str(current["input_digest"]) if current else "",
                )

            self._conn.execute(
                "UPDATE pipe_batches SET retracted = 1 WHERE batch_key = ?",
                (batch_key,),
            )
            next_epoch = current_epoch + 1
            total_dec, total_count = self._recompute_active_totals(shift_id)
            weights_json = current["model_weights_json"] if current else json.dumps(list(DEFAULT_WEIGHTS))
            self._conn.execute(
                """
                INSERT OR REPLACE INTO cooling_epochs (
                    shift_id, calibration_epoch, model_weights_json,
                    total_heat_loss_dec, active_segment_count, status, updated_at
                ) VALUES (?, ?, ?, ?, ?, 'COMMITTED', ?)
                """,
                (shift_id, next_epoch, weights_json, total_dec, total_count, now),
            )
            # Retracted batch telemetry must not resurrect on a later recompute.
            self._conn.execute(
                "DELETE FROM shift_segments WHERE shift_id = ? AND batch_key = ?",
                (shift_id, batch_key),
            )
            self._conn.execute("COMMIT;")
            return RetractionReceipt(
                batch_key=batch_key,
                shift_id=shift_id,
                new_calibration_epoch=next_epoch,
                recomputed_heat_loss_dec=total_dec,
                active_segment_count=total_count,
                already_retracted=False,
            )
        except Exception:
            self._conn.execute("ROLLBACK;")
            raise

    def refresh_canonical_epoch(
        self,
        shift_id: str,
        epoch: int,
        weights: Tuple[float, float, float, float],
        metrics: EpochMetrics,
        holds: Sequence[object],
        report_payload_json: str,
    ) -> str:
        """Overwrite one epoch with a freshly materialized canonical recompute.

        The epoch number is preserved: canonical recompute only materializes the
        exact metrics of the state already committed at that epoch, it does not
        create a new revision.
        """
        metrics.validate()
        now = time.time()
        self._conn.execute("BEGIN IMMEDIATE;")
        try:
            row = self._conn.execute(
                "SELECT 1 FROM cooling_epochs WHERE shift_id = ? AND calibration_epoch = ?",
                (shift_id, epoch),
            ).fetchone()
            if row is None:
                raise CoolingCkptError(
                    f"Cannot refresh canonical epoch {epoch}; no such epoch for {shift_id}"
                )
            self._clear_holds(shift_id)
            self._insert_holds(shift_id, epoch, holds, now)
            self._write_epoch(
                shift_id=shift_id,
                epoch=epoch,
                weights=weights,
                total_heat_loss_dec=metrics.total_heat_loss_dec,
                active_count=metrics.active_segment_count,
                metrics=metrics,
                now=now,
            )
            status = self._publish_report(
                shift_id, epoch, metrics.input_digest, report_payload_json, now
            )
            self._conn.execute("COMMIT;")
            return status
        except Exception:
            self._conn.execute("ROLLBACK;")
            raise

    def retract_batch_canonical(self, batch_key: str, recompute) -> RetractionReceipt:
        """Retract a batch, drop its canonical telemetry, and publish a fresh recompute.

        ``recompute`` is a callable ``(epoch) -> (weights, metrics, holds, report_json)``
        evaluated against the surviving canonical segments before the write.
        """
        row = self._batch_row(batch_key)
        if row is None:
            raise CoolingCkptError(f"Unknown batch_key: {batch_key}")
        shift_id = str(row["shift_id"])
        current_epoch = self.active_epoch(shift_id)
        latest_report = self.latest_report(shift_id)
        if int(row["retracted"]) == 1:
            epoch_row = self._active_epoch_row(shift_id)
            return RetractionReceipt(
                batch_key=batch_key,
                shift_id=shift_id,
                new_calibration_epoch=current_epoch,
                recomputed_heat_loss_dec=str(epoch_row["total_heat_loss_dec"]) if epoch_row else "0",
                active_segment_count=int(epoch_row["active_segment_count"]) if epoch_row else 0,
                already_retracted=True,
                measured_capacity_dec=str(epoch_row["measured_capacity_dec"]) if epoch_row else "0",
                available_capacity_dec=str(epoch_row["available_capacity_dec"]) if epoch_row else "0",
                quarantined_capacity_dec=str(epoch_row["quarantined_capacity_dec"]) if epoch_row else "0",
                predicted_heat_loss_dec=str(epoch_row["predicted_heat_loss_dec"]) if epoch_row else "0",
                available_count=int(epoch_row["available_count"]) if epoch_row else 0,
                quarantined_count=int(epoch_row["quarantined_count"]) if epoch_row else 0,
                input_digest=str(epoch_row["input_digest"]) if epoch_row else "",
                report_status=latest_report.status if latest_report else "",
            )

        next_epoch = current_epoch + 1
        weights, metrics, holds, report_json = recompute(next_epoch)
        now = time.time()
        self._conn.execute("BEGIN IMMEDIATE;")
        try:
            self._conn.execute(
                "UPDATE pipe_batches SET retracted = 1 WHERE batch_key = ?",
                (batch_key,),
            )
            self._conn.execute(
                "DELETE FROM shift_segments WHERE shift_id = ? AND batch_key = ?",
                (shift_id, batch_key),
            )
            self._clear_holds(shift_id)
            self._insert_holds(shift_id, next_epoch, holds, now)
            self._write_epoch(
                shift_id=shift_id,
                epoch=next_epoch,
                weights=weights,
                total_heat_loss_dec=metrics.total_heat_loss_dec,
                active_count=metrics.active_segment_count,
                metrics=metrics,
                now=now,
            )
            status = self._publish_report(
                shift_id, next_epoch, metrics.input_digest, report_json, now
            )
            self._conn.execute("COMMIT;")
        except Exception:
            self._conn.execute("ROLLBACK;")
            raise
        return RetractionReceipt(
            batch_key=batch_key,
            shift_id=shift_id,
            new_calibration_epoch=next_epoch,
            recomputed_heat_loss_dec=metrics.total_heat_loss_dec,
            active_segment_count=metrics.active_segment_count,
            already_retracted=False,
            measured_capacity_dec=metrics.measured_capacity_dec,
            available_capacity_dec=metrics.available_capacity_dec,
            quarantined_capacity_dec=metrics.quarantined_capacity_dec,
            predicted_heat_loss_dec=metrics.predicted_heat_loss_dec,
            available_count=metrics.available_count,
            quarantined_count=metrics.quarantined_count,
            input_digest=metrics.input_digest,
            report_status=status,
        )

    def write_canonical_epoch(
        self,
        shift_id: str,
        epoch: int,
        weights: Tuple[float, float, float, float],
        metrics: EpochMetrics,
        holds: Sequence[object],
        report_payload_json: str,
        override: Optional[Tuple[str, str, str, float]] = None,
    ) -> str:
        """Atomically persist a canonical whole-shift recompute for one epoch."""
        metrics.validate()
        now = time.time()
        self._conn.execute("BEGIN IMMEDIATE;")
        try:
            current_epoch = self.active_epoch(shift_id)
            if epoch != current_epoch and epoch != current_epoch + 1:
                raise EpochConflictError(
                    f"Canonical epoch {epoch} is not current {current_epoch} or next"
                )
            if override is not None:
                reading_id, action, reason, attenuation = override
                if action not in _OVERRIDE_ACTIONS:
                    raise CoolingCkptError(f"Unknown quarantine action: {action}")
                self._upsert_override(
                    shift_id, reading_id, action, reason, attenuation, epoch, now
                )
            self._clear_holds(shift_id)
            self._insert_holds(shift_id, epoch, holds, now)
            self._write_epoch(
                shift_id=shift_id,
                epoch=epoch,
                weights=weights,
                total_heat_loss_dec=metrics.total_heat_loss_dec,
                active_count=metrics.active_segment_count,
                metrics=metrics,
                now=now,
            )
            status = self._publish_report(
                shift_id, epoch, metrics.input_digest, report_payload_json, now
            )
            self._conn.execute("COMMIT;")
            return status
        except Exception:
            self._conn.execute("ROLLBACK;")
            raise

    def apply_late_quarantine(
        self,
        shift_id: str,
        reading_id: str,
        action: str,
        reason: str,
        attenuation_factor: float,
        recompute,
    ) -> LateQuarantineReceipt:
        """Apply or release a late quarantine record and run a canonical recompute.

        ``recompute`` is a callable ``(epoch, overrides) -> (weights, metrics,
        holds, report_json)`` supplied by the orchestration layer. It is invoked
        before the transaction so the repository write remains short.
        """
        if action not in _OVERRIDE_ACTIONS:
            raise CoolingCkptError(f"Unknown quarantine action: {action}")
        if not reading_id.strip():
            raise CoolingCkptError("reading_id must be non-empty")

        current_epoch = self.active_epoch(shift_id)
        existing = self.load_overrides(shift_id).get(reading_id)
        if existing is not None and existing["action"] == action:
            same_factor = abs(
                float(existing["attenuation_factor"]) - float(attenuation_factor)
            ) < 1e-15
            if same_factor or action == RELEASE_ACTION:
                row = self._active_epoch_row(shift_id)
                latest_report = self.latest_report(shift_id)
                return LateQuarantineReceipt(
                    shift_id=shift_id,
                    reading_id=reading_id,
                    action=action,
                    new_calibration_epoch=current_epoch,
                    total_heat_loss_dec=str(row["total_heat_loss_dec"]) if row else "0",
                    measured_capacity_dec=str(row["measured_capacity_dec"]) if row else "0",
                    available_capacity_dec=str(row["available_capacity_dec"]) if row else "0",
                    quarantined_capacity_dec=str(row["quarantined_capacity_dec"]) if row else "0",
                    predicted_heat_loss_dec=str(row["predicted_heat_loss_dec"]) if row else "0",
                    active_segment_count=int(row["active_segment_count"]) if row else 0,
                    available_count=int(row["available_count"]) if row else 0,
                    quarantined_count=int(row["quarantined_count"]) if row else 0,
                    input_digest=str(row["input_digest"]) if row else "",
                    report_status=latest_report.status if latest_report else "",
                    already_applied=True,
                )

        next_epoch = current_epoch + 1
        weights, metrics, holds, report_json = recompute(next_epoch)
        status = self.write_canonical_epoch(
            shift_id=shift_id,
            epoch=next_epoch,
            weights=weights,
            metrics=metrics,
            holds=holds,
            report_payload_json=report_json,
            override=(reading_id, action, reason, attenuation_factor),
        )
        return LateQuarantineReceipt(
            shift_id=shift_id,
            reading_id=reading_id,
            action=action,
            new_calibration_epoch=next_epoch,
            total_heat_loss_dec=metrics.total_heat_loss_dec,
            measured_capacity_dec=metrics.measured_capacity_dec,
            available_capacity_dec=metrics.available_capacity_dec,
            quarantined_capacity_dec=metrics.quarantined_capacity_dec,
            predicted_heat_loss_dec=metrics.predicted_heat_loss_dec,
            active_segment_count=metrics.active_segment_count,
            available_count=metrics.available_count,
            quarantined_count=metrics.quarantined_count,
            input_digest=metrics.input_digest,
            report_status=status,
            already_applied=False,
        )

    def rollback_to_epoch(
        self,
        shift_id: str,
        target_epoch: int,
        accumulator: Optional[PumpLossAccumulator] = None,
        ledger: Optional[DriftTunnelLedger] = None,
        guard: Optional[BlockageGuardArbiter] = None,
    ) -> RollbackReceipt:
        """Roll back checkpoint state and isolate stale downstream accumulators/guards."""
        if target_epoch < 0:
            raise CoolingCkptError("target_epoch must be non-negative")

        self._conn.execute("BEGIN IMMEDIATE;")
        try:
            current = self._active_epoch_row(shift_id)
            if current is None:
                raise CoolingCkptError(f"No committed epochs found for shift {shift_id}")
            current_epoch = int(current["calibration_epoch"])
            if target_epoch > current_epoch:
                raise EpochConflictError(
                    f"Cannot rollback to future epoch {target_epoch} > current {current_epoch}"
                )

            if target_epoch == 0:
                restored_weights = DEFAULT_WEIGHTS
                restored_loss = "0"
            else:
                target_row = self._conn.execute(
                    "SELECT * FROM cooling_epochs WHERE shift_id = ? AND calibration_epoch = ?",
                    (shift_id, target_epoch),
                ).fetchone()
                if target_row is None:
                    raise CoolingCkptError(f"Target epoch {target_epoch} not found for shift {shift_id}")
                restored_weights = _parse_weights(target_row["model_weights_json"])
                restored_loss = str(target_row["total_heat_loss_dec"])

            self._conn.execute(
                """
                UPDATE cooling_epochs
                SET status = 'ROLLED_BACK'
                WHERE shift_id = ? AND calibration_epoch > ?
                """,
                (shift_id, target_epoch),
            )
            cur_batches = self._conn.execute(
                """
                UPDATE pipe_batches
                SET retracted = 1
                WHERE shift_id = ? AND calibration_epoch > ? AND retracted = 0
                """,
                (shift_id, target_epoch),
            )
            cur_holds = self._conn.execute(
                """
                UPDATE blockage_holds
                SET status = 'ROLLED_BACK'
                WHERE shift_id = ? AND calibration_epoch > ? AND status = 'ACTIVE'
                """,
                (shift_id, target_epoch),
            )
            # Drop canonical inputs minted after the target epoch so a later
            # recompute cannot include rolled-back telemetry.
            self._conn.execute(
                """
                DELETE FROM shift_segments
                WHERE shift_id = ? AND batch_key IN (
                    SELECT batch_key FROM pipe_batches
                    WHERE shift_id = ? AND (calibration_epoch > ? OR retracted = 1)
                )
                """,
                (shift_id, shift_id, target_epoch),
            )
            self._conn.execute(
                "DELETE FROM blockage_overrides WHERE shift_id = ? AND calibration_epoch > ?",
                (shift_id, target_epoch),
            )
            self._conn.execute(
                """
                UPDATE shift_reports SET status = 'SUPERSEDED'
                WHERE shift_id = ? AND report_epoch > ?
                """,
                (shift_id, target_epoch),
            )
            self._conn.execute("COMMIT;")
        except Exception:
            self._conn.execute("ROLLBACK;")
            raise

        # Synchronize downstream runtime modules so stale microbatch state cannot leak.
        if accumulator is not None:
            accumulator.rollback_to_epoch(target_epoch, restored_weights, restored_step_index=target_epoch)
        if ledger is not None:
            ledger.rollback_to_epoch(target_epoch)
        if guard is not None:
            guard.rollback_to_epoch(target_epoch)

        return RollbackReceipt(
            shift_id=shift_id,
            rolled_back_from_epoch=current_epoch,
            target_epoch=target_epoch,
            restored_weights=restored_weights,
            restored_heat_loss_dec=restored_loss,
            invalidated_batches=cur_batches.rowcount,
            invalidated_holds=cur_holds.rowcount,
            report_status="SUPERSEDED",
        )

    def list_epochs(self, shift_id: Optional[str] = None) -> List[EpochSnapshot]:
        """Return committed and rolled-back epoch snapshots in deterministic order."""
        if shift_id:
            rows = self._conn.execute(
                """
                SELECT * FROM cooling_epochs
                WHERE shift_id = ?
                ORDER BY calibration_epoch ASC
                """,
                (shift_id,),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT * FROM cooling_epochs ORDER BY shift_id ASC, calibration_epoch ASC"
            ).fetchall()
        return [
            EpochSnapshot(
                shift_id=str(r["shift_id"]),
                calibration_epoch=int(r["calibration_epoch"]),
                model_weights=_parse_weights(r["model_weights_json"]),
                total_heat_loss_dec=str(r["total_heat_loss_dec"]),
                active_segment_count=int(r["active_segment_count"]),
                status=str(r["status"]),
                updated_at=float(r["updated_at"]),
                measured_capacity_dec=str(r["measured_capacity_dec"]),
                available_capacity_dec=str(r["available_capacity_dec"]),
                quarantined_capacity_dec=str(r["quarantined_capacity_dec"]),
                predicted_heat_loss_dec=str(r["predicted_heat_loss_dec"]),
                available_count=int(r["available_count"]),
                quarantined_count=int(r["quarantined_count"]),
                input_digest=str(r["input_digest"]),
            )
            for r in rows
        ]

    def count_active_holds(self, shift_id: str) -> int:
        row = self._conn.execute(
            "SELECT COUNT(*) AS cnt FROM blockage_holds WHERE shift_id = ? AND status = 'ACTIVE'",
            (shift_id,),
        ).fetchone()
        return int(row["cnt"]) if row else 0
