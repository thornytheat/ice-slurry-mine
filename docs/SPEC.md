# API & Data Specification (`ice-slurry-mine`)

## 1. Telemetry Reading Schema

Each pipe segment reading in `POST /api/v1/cooling/commit` or `sample_data/*.json` uses the following fields:

| Field | Type | Description |
| --- | --- | --- |
| `reading_id` | string | Unique identifier for idempotent deduplication and late retraction. |
| `mine_level_m` | integer | Underground shaft depth in meters (valid default range: `100..2000`). |
| `tunnel_id` | string | Drift or haulage tunnel branch name (e.g. `east-drift-01`). |
| `pipe_segment_id` | string | Physical pipe section identifier (e.g. `seg-950-A01`). |
| `sample_ts` | number | Unix timestamp in seconds; must satisfy `window_start_ts <= sample_ts <= window_cutoff_ts`. |
| `ice_fraction` | number | Slurry ice-packing mass fraction (typical operational range `0.15..0.35`). |
| `wall_delta_t_c` | number | Temperature differential between surrounding rock/pipe wall and slurry (deg C). |
| `mass_flow_kg_s` | number | Slurry mass flow rate (kg/s). |
| `pressure_drop_kpa` | number | Differential pressure drop across segment (kPa). |
| `observed_loss_kw` | number | Measured along-pipe cooling heat loss (kW). |
| `sensor_mask` | integer | Optional; `<= 0` excludes reading with zero contribution (default `1`). |
| `is_flush_cycle` | boolean | Optional; `true` excludes pipe flushing telemetry (default `false`). |
| `is_padding` | boolean | Optional; `true` excludes padded batch slot (default `false`). |

## 2. HTTP Endpoints

### `GET /healthz`
Returns `200 OK`:
```json
{
  "status": "ok",
  "service": "ice-slurry-mine",
  "routes_count": 6
}
```

### `GET /routes`
Returns `200 OK` with the full list of supported HTTP methods and paths.

### `POST /api/v1/cooling/commit`
Request body:
```json
{
  "batch_key": "shift-L950-b1",
  "shift_id": "shift-2026-04-09-L950",
  "expected_epoch": 0,
  "microbatch_size": 3,
  "window_start_ts": 1712620800.0,
  "window_cutoff_ts": 1712624400.0,
  "readings": []
}
```
Responses:
- `200 OK`: returns `receipt`, `slice_audit`, `step`, and `quarantined_holds`. Re-submitting the same `batch_key` returns `receipt.idempotent_replay = true`.
- `409 Conflict`: `expected_epoch` does not match the current active epoch (`code: "epoch_conflict"`).
- `400 Bad Request`: invalid schema, non-finite values, or policy violation (`code: "invalid_request"`).

Ingestion is incremental: raw per-segment telemetry is persisted atomically with the batch, and the canonical shift report is materialized in one O(N) pass the first time a report is read for that epoch. The acknowledgement's `receipt` metrics are provisional per-batch values; `GET /api/v1/cooling/reports` returns the canonical, split-invariant report.

### `GET /api/v1/cooling/epochs`
Optional query parameter: `?shift_id=<shift_id>`.
Returns `200 OK` with `epochs` list (ordered by `shift_id`, `calibration_epoch`) and `count`. Each epoch carries `measured_capacity_dec`, `available_capacity_dec`, `quarantined_capacity_dec`, `predicted_heat_loss_dec`, `available_count`, `quarantined_count`, and `input_digest`.

### `GET /api/v1/cooling/reports`
Required query parameter: `?shift_id=<shift_id>`.
Returns `200 OK` with `reports` list and `count`. Each entry is `{shift_id, report_epoch, input_digest, payload, status, created_at}` where `payload` contains:

| Field | Meaning |
| --- | --- |
| `measured_capacity_dec` | Gross measured slurry cooling capacity, including quarantined segments (inventory). |
| `available_capacity_dec` | Capacity actually usable after quarantine attenuation. |
| `quarantined_capacity_dec` | Capacity withheld by active quarantine holds. |
| `measured_heat_loss_dec` | Gross measured along-pipe heat loss (inventory). |
| `effective_heat_loss_dec` | Heat loss after quarantine attenuation. |
| `predicted_heat_loss_dec` | Model-predicted loss over segments with non-zero available capacity. |
| `active_segment_count`, `available_count`, `quarantined_count` | Segment counts. |
| `input_digest` | SHA-256 of canonical inputs + effective attenuation; the reuse key. |

`status` is one of:
- `CURRENT`: the report matching the active epoch and current input digest.
- `REUSABLE`: an earlier report whose canonical inputs still match exactly (for example after a quarantine is released back to its prior state), so it may be reused as-is.
- `SUPERSEDED`: a report whose inputs no longer match; it must not be used.

### `POST /api/v1/cooling/quarantine`
Applies a late-arriving quarantine record or releases a previously sealed segment:
```json
{"shift_id": "shift-2026-04-09-L950", "reading_id": "r950-001", "action": "quarantine", "reason": "late_scada_hold"}
```
`action` is `quarantine` or `release`; `attenuation_factor` (optional, `[0, 1]`) is only valid for `quarantine`. The response reports the corrected `available_capacity_dec`, `predicted_heat_loss_dec`, epoch, and report `status`. Re-applying an identical record is idempotent (`already_applied = true`). A late quarantine lowers available capacity and the prediction while keeping `measured_capacity_dec` intact; a release restores both and can make an older report `REUSABLE` again.

### `POST /api/v1/cooling/retract`
Request body: `{"batch_key": "shift-L950-b1"}`.
Marks the committed batch as retracted, drops its canonical telemetry, recomputes exact shift heat loss, capacity, and prediction via 30-digit `Decimal` folding over remaining active batches, bumps `calibration_epoch`, and returns `200 OK` with the recomputed metrics and report `status`.

### `POST /api/v1/cooling/rollback`
Request body: `{"shift_id": "shift-2026-04-09-L950", "target_epoch": 1}`.
Rolls back epochs, pipe batches, canonical segments, overrides, and blockage holds minted after `target_epoch`, marks newer reports `SUPERSEDED`, synchronizes downstream accumulator/ledger/guard instances to `target_epoch`, and returns `200 OK`.

## 3. SQLite WAL Tables

1. `cooling_epochs(shift_id, calibration_epoch, model_weights_json, total_heat_loss_dec, active_segment_count, status, updated_at, measured_capacity_dec, available_capacity_dec, quarantined_capacity_dec, predicted_heat_loss_dec, available_count, quarantined_count, input_digest)`
2. `pipe_batches(batch_key, shift_id, calibration_epoch, tunnel_id, reading_ids_json, heat_loss_dec, model_weights_json, active_count, retracted, created_at)`
3. `blockage_holds(hold_id, shift_id, calibration_epoch, reading_id, tunnel_id, pipe_segment_id, reason, pressure_drop_kpa, attenuation_factor, status, created_at)`
4. `shift_windows(shift_id, window_start_ts, window_cutoff_ts, updated_at)` — union of all batch windows for a shift.
5. `shift_segments(shift_id, reading_id, …raw telemetry…, batch_key, created_at)` — canonical per-segment telemetry; duplicate IDs resolve by canonical order, not arrival order.
6. `blockage_overrides(shift_id, reading_id, action, reason, attenuation_factor, calibration_epoch, updated_at)` — late quarantine/release records.
7. `shift_reports(shift_id, report_epoch, input_digest, payload_json, status, created_at)` — published reports and their reuse status.

## 4. CLI Subcommands

- `python3 -m ice_slurry_mine.cli demo`: executes sample shift commit and parity probe; prints structured JSON.
- `python3 -m ice_slurry_mine.cli bench --items 240 --batches 6`: prints `throughput_items_per_sec`, `p95_ms`, and `peak_memory_kb`.
- `python3 -m ice_slurry_mine.cli fault-replay`: prints topology parity, shift-report parity (whole/split/single/shuffled/late-quarantine), `tracemalloc` linearity, the doubled-scale budget probe, and fault replay pass flags.
- `python3 -m ice_slurry_mine.cli serve --host 127.0.0.1 --port 8080 --db-path :memory:`: runs the HTTP server.

## 5. Phase-2 Specification Notes

Future schema versions may add optional `elevation_head_m` fields to `PipeSegmentReading` and `GET /api/v1/cooling/holds` pagination without breaking existing v1 endpoints.
