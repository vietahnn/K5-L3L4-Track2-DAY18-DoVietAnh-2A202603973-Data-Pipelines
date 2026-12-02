"""LAB 18 Starter Template — Day 18: Data Pipelines (LogiX-VN Zero-Key Edition).

Complete the 7 numbered TODO functions across the 5 Core Milestones:
- Milestone 1 (Core): run_delete_visibility_drill
- Milestone 2 (Core): write_order_and_outbox_atomic, route_outbox_event
- Milestone 3 (Core — Primary Grading Proof): consume_batch_with_sink, run_crash_and_replay_proof
- Milestone 4 (Core): run_slot_hygiene_drill
- Milestone 5 (Core): check_schema_evolution_backward

Run smoke test anytime:
    python lab/src/template.py
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from pipeline_engine import (
    CodSinkTable,
    KafkaMessage,
    LocalKafkaBroker,
    LocalSchemaRegistry,
    SimulatedCrashError,
    SourceDatabase,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"


# =============================================================================
# MILESTONE 1 (Core · 15m): Delete Visibility — Batch vs. Log-Based CDC
# =============================================================================
def run_delete_visibility_drill(
    seed_path: Optional[Path] = None,
    delete_shipment_id: str = "LX-DEL-001",
    hop_shipment_id: str = "LX-HOP-001",
) -> Dict[str, Any]:
    """TODO 1: Demonstrate that nightly batch misses hard-delete & intermediate states,
    while log-based CDC emits intermediate updates, delete event (op='d'), and tombstone (value=None).

    Expected return keys:
        - batch_shipment_ids: List[str]
        - batch_saw_delete: bool  (should be False)
        - batch_saw_intermediate_failed: bool  (should be False)
        - cdc_delete_events: List[Dict[str, Any]]  (events with op == 'd' for delete_shipment_id)
        - tombstone_events: List[Dict[str, Any]]  (events with key == delete_shipment_id and value is None)
        - cdc_hop_statuses: List[str]  (ordered statuses captured in WAL for hop_shipment_id)
    """
    resolved_seed_path = (
        Path(seed_path) if seed_path is not None else RAW_DATA_DIR / "logix_shipments_seed.json"
    )
    seed_rows = json.loads(resolved_seed_path.read_text(encoding="utf-8"))

    db = SourceDatabase()
    # Create the replication slot before loading seed rows so WAL captures all changes from LSN 0.
    db.create_replication_slot("logix_m1_slot", start_lsn=0)

    for row in seed_rows:
        db.insert_shipment(row)

    db.update_shipment_status(hop_shipment_id, "IN_TRANSIT", 1764661000000)
    db.update_shipment_status(hop_shipment_id, "DELIVERY_FAILED", 1764662000000)
    db.update_shipment_status(hop_shipment_id, "COD_COLLECTED", 1764663000000)
    db.hard_delete_shipment(delete_shipment_id, 1764664000000)

    batch_rows = db.extract_nightly_batch(since_ts_ms=0)
    batch_shipment_ids = [row["shipment_id"] for row in batch_rows]
    batch_saw_delete = delete_shipment_id in batch_shipment_ids
    batch_saw_intermediate_failed = any(
        row["shipment_id"] == hop_shipment_id and row["status"] == "DELIVERY_FAILED"
        for row in batch_rows
    )

    cdc_events = db.read_cdc_events("logix_m1_slot", include_tombstones=True, advance_slot=True)
    cdc_delete_events = [
        event
        for event in cdc_events
        if event.get("key") == delete_shipment_id
        and isinstance(event.get("value"), dict)
        and event["value"].get("op") == "d"
    ]
    tombstone_events = [
        event
        for event in cdc_events
        if event.get("key") == delete_shipment_id and event.get("value") is None
    ]
    cdc_hop_statuses = [
        event["value"]["after"]["status"]
        for event in cdc_events
        if event.get("key") == hop_shipment_id
        and isinstance(event.get("value"), dict)
        and isinstance(event["value"].get("after"), dict)
    ]

    return {
        "batch_shipment_ids": batch_shipment_ids,
        "batch_saw_delete": batch_saw_delete,
        "batch_saw_intermediate_failed": batch_saw_intermediate_failed,
        "cdc_delete_events": cdc_delete_events,
        "tombstone_events": tombstone_events,
        "cdc_hop_statuses": cdc_hop_statuses,
    }


# =============================================================================
# MILESTONE 2 (Core · 20m): Transactional Outbox & Keyed Routing
# =============================================================================
def write_order_and_outbox_atomic(
    db: SourceDatabase,
    order: Dict[str, Any],
    event_id: str,
    event_type: str = "ShipmentCreated",
    fail_after_order: bool = False,
) -> bool:
    """TODO 2: Insert order into `cod_shipments` and outbox record into `outbox_events`
    inside ONE atomic SQLite transaction (`with db.transaction():`).

    If `fail_after_order=True`, raise RuntimeError AFTER inserting the order and BEFORE
    inserting the outbox record so the transaction rolls back BOTH writes.
    Return True on commit.
    """
    ts_ms = int(order.get("updated_at_ms", int(time.time() * 1000)))
    order_row = {
        "shipment_id": order["shipment_id"],
        "depot_id": order["depot_id"],
        "cod_amount_vnd": int(order["cod_amount_vnd"]),
        "status": order["status"],
        "updated_at_ms": ts_ms,
    }
    outbox_row = {
        "id": event_id,
        "aggregatetype": "Shipment",
        "aggregateid": order["shipment_id"],
        "type": event_type,
        "payload": json.dumps(order_row, sort_keys=True),
        "created_at_ms": ts_ms,
    }
    with db.transaction():
        db.conn.execute(
            """
            INSERT INTO cod_shipments (shipment_id, depot_id, cod_amount_vnd, status, updated_at_ms)
            VALUES (:shipment_id, :depot_id, :cod_amount_vnd, :status, :updated_at_ms)
            """,
            order_row,
        )
        if fail_after_order:
            raise RuntimeError("simulated dual-write failure after order insert")
        db.conn.execute(
            """
            INSERT INTO outbox_events (id, aggregatetype, aggregateid, type, payload, created_at_ms)
            VALUES (:id, :aggregatetype, :aggregateid, :type, :payload, :created_at_ms)
            """,
            outbox_row,
        )
        db._append_wal("cod_shipments", "c", order_row["shipment_id"], None, order_row, ts_ms)
        db._append_wal("outbox_events", "c", outbox_row["aggregateid"], None, outbox_row, ts_ms)
    return True


def route_outbox_event(
    broker: LocalKafkaBroker,
    outbox_record: Dict[str, Any],
    topic_prefix: str = "logix",
) -> KafkaMessage:
    """TODO 3: Simulate Debezium Outbox Event Router SMT.

    Routing rules:
        - Destination topic: f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
        - Kafka message key: outbox_record["aggregateid"] (guarantees per-shipment partition ordering)
        - Kafka message value: parsed JSON dict from outbox_record["payload"]
        - Headers: {"event_id": outbox_record["id"], "event_type": outbox_record["type"]}
    """
    topic = f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
    key = outbox_record["aggregateid"]
    value = json.loads(outbox_record["payload"])
    headers = {"event_id": outbox_record["id"], "event_type": outbox_record["type"]}
    return broker.produce(topic, key=key, value=value, headers=headers)


# =============================================================================
# MILESTONE 3 (Core · 30m — Primary Grading Proof): Crash-and-Replay Proof
# =============================================================================
def consume_batch_with_sink(
    broker: LocalKafkaBroker,
    topic: str,
    group_id: str,
    sink: CodSinkTable,
    crash_after_n: Optional[int] = None,
) -> int:
    """TODO 4: Consume uncommitted messages from `broker` (in LSN order via `poll_ordered_by_lsn`)
    and apply them to `sink` using at-least-once semantics (write sink BEFORE committing offset).

    Requirements:
        1. Safely skip tombstone records (`msg.value is None`).
        2. For sink.mode == 'merge':
           - op in ('c', 'u', 'r'): call sink.upsert_shipment(...) using `after` fields + `lsn`
           - op == 'd': call sink.delete_shipment(shipment_id, lsn)
        3. For sink.mode == 'append':
           - op in ('c', 'u', 'r'): call sink.append_shipment(...) using `after` fields + `lsn`
           - op == 'd': ignore (append-only sink cannot delete existing rows)
        4. If `crash_after_n` is set and processed_count == crash_after_n:
           raise SimulatedCrashError(...) BEFORE committing offsets!
        5. After the batch completes without crashing, commit the next offset (`msg.offset + 1`)
           for every touched partition.
        6. Return number of processed messages.
    """
    # At-least-once: sink write happens BEFORE offset commit.
    processed = 0
    touched_partitions: set = set()
    for msg in broker.poll_ordered_by_lsn(topic, group_id):
        if msg.value is None:  # tombstone: skip payload handling, still counts as processed
            touched_partitions.add(msg.partition)
            broker.commit_offset(topic, group_id, msg.partition, msg.offset + 1)
            processed += 1
            continue
        touched_partitions.add(msg.partition)
        value = msg.value
        op = value.get("op")
        after = value.get("after") or {}
        lsn = value.get("lsn", 0)
        if sink.mode == "merge":
            if op == "d":
                sink.delete_shipment(msg.key, lsn)
            else:
                sink.upsert_shipment(
                    after["shipment_id"],
                    after["depot_id"],
                    after["cod_amount_vnd"],
                    after["status"],
                    lsn,
                )
        else:  # append
            if op != "d":
                sink.append_shipment(
                    after["shipment_id"],
                    after["depot_id"],
                    after["cod_amount_vnd"],
                    after["status"],
                    lsn,
                )
        processed += 1
        touched_partitions.add(msg.partition)
        if crash_after_n is not None and processed == crash_after_n:
            # Crash before committing offsets for this batch's remaining messages.
            raise SimulatedCrashError(
                f"simulated crash after {processed} processed messages (offsets uncommitted)"
            )
    return processed


def run_crash_and_replay_proof(
    events_path: Optional[Path] = None,
    crash_after_n: int = 4,
) -> Dict[str, Any]:
    """TODO 5: Run the primary LAB 18 grading proof on `raw-data/logix_cod_events.jsonl`:
    1. Golden Run (Merge Sink, no crash) -> golden_count, golden_total_cod_vnd, golden_sha256
    2. Crash-and-Replay on Merge Sink (crash after `crash_after_n` msgs before offset commit,
       catch SimulatedCrashError, then replay from prior uncommitted offsets) -> merge_* metrics
    3. Append WITHOUT crash -> append_baseline_* control metrics
    4. Crash-and-Replay on Append Sink -> append_* metrics and replay_extra_rows

    Expected return keys:
        - golden_count: int
        - golden_total_cod_vnd: int
        - golden_sha256: str
        - merge_count: int
        - merge_total_cod_vnd: int
        - merge_sha256: str
        - merge_matches_golden: bool
        - append_count: int
        - append_total_cod_vnd: int
        - append_sha256: str
        - append_corrupted: bool
        - append_baseline_count: int (same append workload, no crash)
        - append_baseline_total_cod_vnd: int
        - append_baseline_sha256: str
        - replay_extra_rows: int (append_count - append_baseline_count)
    """
    resolved_path = events_path if events_path is not None else RAW_DATA_DIR / "logix_cod_events.jsonl"
    raw_events = [
        json.loads(line)
        for line in resolved_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]

    def build_broker() -> LocalKafkaBroker:
        broker = LocalKafkaBroker()
        broker.create_topic("cod-events", num_partitions=4)
        for event in raw_events:
            key = event["key"]
            broker.produce("cod-events", key=key, value=event["value"])
        return broker

    def summarize(sink: CodSinkTable) -> Dict[str, Any]:
        return {
            "count": sink.row_count(),
            "total": sink.total_cod_vnd(),
            "sha": sink.sha256_checksum(),
        }

    # 1. Golden run: merge sink, no crash.
    golden_sink = CodSinkTable(mode="merge")
    consume_batch_with_sink(build_broker(), "cod-events", "golden-group", golden_sink)
    golden = summarize(golden_sink)

    # 2. Crash-and-replay on merge sink. Offsets were NOT committed before the crash,
    #    so the replay re-delivers those messages; upsert by LSN keeps result idempotent.
    merge_sink = CodSinkTable(mode="merge")
    merge_broker = build_broker()
    try:
        consume_batch_with_sink(merge_broker, "cod-events", "merge-group", merge_sink, crash_after_n=crash_after_n)
    except SimulatedCrashError:
        pass
    consume_batch_with_sink(merge_broker, "cod-events", "merge-group", merge_sink)  # replay
    merge = summarize(merge_sink)

    # 3. Control: append sink, no crash.
    append_baseline_sink = CodSinkTable(mode="append")
    consume_batch_with_sink(build_broker(), "cod-events", "append-baseline-group", append_baseline_sink)
    append_baseline = summarize(append_baseline_sink)

    # 4. Crash-and-replay on append sink: replayed messages are blind-inserted again.
    append_sink = CodSinkTable(mode="append")
    append_broker = build_broker()
    try:
        consume_batch_with_sink(append_broker, "cod-events", "append-group", append_sink, crash_after_n=crash_after_n)
    except SimulatedCrashError:
        pass
    consume_batch_with_sink(append_broker, "cod-events", "append-group", append_sink)  # replay
    append = summarize(append_sink)

    return {
        "golden_count": golden["count"],
        "golden_total_cod_vnd": golden["total"],
        "golden_sha256": golden["sha"],
        "merge_count": merge["count"],
        "merge_total_cod_vnd": merge["total"],
        "merge_sha256": merge["sha"],
        "merge_matches_golden": merge == golden,
        "append_count": append["count"],
        "append_total_cod_vnd": append["total"],
        "append_sha256": append["sha"],
        "append_corrupted": append != append_baseline,
        "append_baseline_count": append_baseline["count"],
        "append_baseline_total_cod_vnd": append_baseline["total"],
        "append_baseline_sha256": append_baseline["sha"],
        "replay_extra_rows": append["count"] - append_baseline["count"],
    }


# =============================================================================
# MILESTONE 4 (Core · 15m): Replication Slot Hygiene Drill
# =============================================================================
def run_slot_hygiene_drill(
    wal_alert_threshold_bytes: int = 32768,
    noise_writes: int = 12,
) -> Dict[str, Any]:
    """TODO 6: Simulate stopped connector -> WAL retention alert -> recovery via heartbeat & drop slot.

    Steps:
        1. Create SourceDatabase and replication slot "logix_cod_slot" at LSN 0.
        2. Pause connector (`pause_connector`), then generate non-CDC WAL load (`write_noise_events`).
        3. Measure `lag_while_paused_bytes` and check `alert_triggered = lag_while_paused_bytes > wal_alert_threshold_bytes`.
        4. Recovery A (Heartbeat): `resume_connector` -> `emit_heartbeat` -> measure `lag_after_heartbeat_bytes`.
        5. Recovery B (Long-term stop): `drop_replication_slot` -> `reclaim_wal` -> measure `retained_wal_after_drop_bytes`.
    """
    db = SourceDatabase()
    db.create_replication_slot("logix_cod_slot", start_lsn=0)

    # Pause the connector, then generate WAL load while nothing advances the slot.
    db.pause_connector("logix_cod_slot")
    db.write_noise_events(noise_writes)
    lag_while_paused_bytes = db.get_slot_lag_bytes("logix_cod_slot")
    alert_triggered = lag_while_paused_bytes > wal_alert_threshold_bytes

    # Recovery A: heartbeat moves the confirmed flush LSN forward once the connector resumes.
    db.resume_connector("logix_cod_slot")
    db.emit_heartbeat("logix_cod_slot")
    lag_after_heartbeat_bytes = db.get_slot_lag_bytes("logix_cod_slot")

    # Recovery B: drop the slot when the CDC stream is no longer needed, then reclaim WAL.
    db.drop_replication_slot("logix_cod_slot")
    db.reclaim_wal()
    retained_wal_after_drop_bytes = db.total_retained_wal_bytes()

    return {
        "lag_while_paused_bytes": lag_while_paused_bytes,
        "alert_triggered": alert_triggered,
        "lag_after_heartbeat_bytes": lag_after_heartbeat_bytes,
        "retained_wal_after_drop_bytes": retained_wal_after_drop_bytes,
    }


# =============================================================================
# MILESTONE 5 (Core · 15m): Schema Evolution Compatibility Check (BACKWARD)
# =============================================================================
def check_schema_evolution_backward(
    registry: LocalSchemaRegistry,
    subject: str,
    candidate_schema: Dict[str, Any],
) -> Dict[str, Any]:
    """TODO 7: Validate `candidate_schema` against the latest registered schema under BACKWARD compatibility.

    BACKWARD rules (new consumer reading old producer data):
        - If no previous schema exists for `subject`: compatible=True, register and return.
        - Adding a new field WITH a `"default"` key (or `required=False` with default): ALLOWED.
        - Adding a new field WITHOUT `"default"` when `required=True`: BREAKING (reject).
        - Changing an existing field's `"type"`: BREAKING (reject).
        - If compatible, register via `registry.register_raw(subject, candidate_schema)`.

    Expected return keys:
        - compatible: bool
        - registered_version: Optional[int]
        - breaking_fields: List[str]
        - reasons: List[str]
    """
    previous = registry.get_latest_schema(subject)
    breaking_fields: List[str] = []
    reasons: List[str] = []

    if previous is None:
        version = registry.register_raw(subject, candidate_schema)
        return {"compatible": True, "registered_version": version, "breaking_fields": [], "reasons": []}

    prev_fields = {f["name"]: f for f in previous["fields"]}
    for field in candidate_schema["fields"]:
        name = field["name"]
        old = prev_fields.get(name)
        if old is None:
            if field.get("required") and "default" not in field:
                breaking_fields.append(name)
                reasons.append(
                    f"new field '{name}' is required without a default; old producers cannot supply it"
                )
        elif field.get("type") != old.get("type"):
            breaking_fields.append(name)
            reasons.append(
                f"field '{name}' changed type from '{old.get('type')}' to '{field.get('type')}'"
            )

    if breaking_fields:
        return {
            "compatible": False,
            "registered_version": None,
            "breaking_fields": breaking_fields,
            "reasons": reasons,
        }

    version = registry.register_raw(subject, candidate_schema)
    return {"compatible": True, "registered_version": version, "breaking_fields": [], "reasons": []}


def main() -> None:
    """Smoke runner so the starter executes cleanly out of the box (Gate G7)."""
    print("=== LAB 18 Smoke Run (Starter Template) ===")
    m1 = run_delete_visibility_drill()
    print(f"[M1 Delete Visibility]  batch_saw_delete={m1['batch_saw_delete']} | tombstones={len(m1['tombstone_events'])}")

    db = SourceDatabase()
    m2_ok = write_order_and_outbox_atomic(
        db,
        {"shipment_id": "LX-SMOKE-1", "depot_id": "HN-CG", "cod_amount_vnd": 100000, "status": "CREATED"},
        event_id="evt-smoke-1",
    )
    print(f"[M2 Outbox Atomic]      committed={m2_ok}")

    m3 = run_crash_and_replay_proof()
    print(
        f"[M3 Crash & Replay]     merge_matches_golden={m3['merge_matches_golden']} "
        f"| append_corrupted={m3['append_corrupted']}"
    )

    m4 = run_slot_hygiene_drill()
    print(
        f"[M4 Slot Hygiene]       alert_triggered={m4['alert_triggered']} "
        f"| lag_after_hb={m4['lag_after_heartbeat_bytes']}"
    )

    schema_file = RAW_DATA_DIR / "schema_versions.json"
    if schema_file.exists():
        schemas = json.loads(schema_file.read_text(encoding="utf-8"))
        reg = LocalSchemaRegistry(compatibility="BACKWARD")
        r1 = check_schema_evolution_backward(reg, schemas["subject"], schemas["v1_baseline"])
        print(f"[M5 Schema BACKWARD]    v1_compatible={r1['compatible']}")
    print("Starter template ran cleanly without crashing. Now complete TODO 1-7!")


if __name__ == "__main__":
    main()
