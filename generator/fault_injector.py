"""Fault injection helpers matching `database/events.md` Section 5.

Produces two distinct classes of dirty events:
1. Recoverable / normalizable events (Section 5.2): valid domain events with
   non-canonical formatting (lowercase enums, surrounding whitespace, offset
   timestamps, uppercase UUIDs, or omitted defaultable optional fields) that
   Apache NiFi must normalize and forward to `*-clean`.
2. Invalid / rejectable events (Sections 5.1 & 5.4): syntactically or
   semantically broken payloads (malformed JSON, missing required IDs, invalid
   timestamps, unknown/cross-domain event types, non-positive item_count, etc.)
   that Apache NiFi must reject/quarantine without corrupting live patient state.
"""

from __future__ import annotations

import copy
import json
import random
from datetime import datetime, timedelta, timezone
from typing import Any

from models import (
    DEPARTMENTS,
    TOPIC_CLINIC_RAW,
    TOPIC_PHARMACY_RAW,
    format_utc_iso,
    new_event_id,
)


def make_normalizable(payload: dict[str, Any], rng: random.Random) -> tuple[dict[str, Any], str]:
    """Return a copy of a valid event mutated with NiFi-recoverable dirtiness.

    Kafka partition keys remain untouched by the caller so ordering is preserved.
    Returns `(mutated_payload, mutation_label)`.
    """
    dirty = copy.deepcopy(payload)
    strategies = [
        "lowercase_event_type",
        "extra_whitespace",
        "non_canonical_timestamp",
        "uppercase_uuid_and_enum_case",
    ]
    if "priority" in dirty or "outcome" in dirty or "prescription_issued" in dirty:
        strategies.append("omit_optional_defaults")

    choice = rng.choice(strategies)

    if choice == "lowercase_event_type":
        dirty["event_type"] = str(dirty["event_type"]).lower()
        if "priority" in dirty and isinstance(dirty["priority"], str):
            dirty["priority"] = dirty["priority"].lower()
        if "status" in dirty and isinstance(dirty["status"], str):
            dirty["status"] = dirty["status"].lower()

    elif choice == "extra_whitespace":
        for field_name in (
            "department",
            "patient_id",
            "visit_id",
            "prescription_id",
            "room_id",
            "doctor_id",
            "counter_id",
            "pharmacist_id",
            "kiosk_id",
        ):
            val = dirty.get(field_name)
            if isinstance(val, str):
                dirty[field_name] = f"  {val}  "
                break

    elif choice == "non_canonical_timestamp":
        # Valid ISO-8601 timestamp with non-canonical timezone offset (+02:00 or +00:00)
        # or microsecond precision; preserves exact millisecond ordering so NiFi
        # normalization to YYYY-MM-DDTHH:MM:SS.SSSZ never causes negative durations.
        raw_ts = str(dirty["event_time"])
        parsed = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
        ms = parsed.microsecond // 1000
        if rng.random() < 0.5:
            tz_plus2 = timezone(timedelta(hours=2))
            shifted = parsed.astimezone(tz_plus2)
            dirty["event_time"] = shifted.strftime("%Y-%m-%dT%H:%M:%S.") + f"{ms:03d}+02:00"
        else:
            utc_dt = parsed.astimezone(timezone.utc)
            dirty["event_time"] = utc_dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{ms:03d}000+00:00"

    elif choice == "uppercase_uuid_and_enum_case":
        dirty["event_id"] = str(dirty["event_id"]).upper()
        dirty["event_type"] = str(dirty["event_type"]).title()
        if "outcome" in dirty and isinstance(dirty["outcome"], str):
            dirty["outcome"] = dirty["outcome"].lower()

    elif choice == "omit_optional_defaults":
        # NiFi defaults priority->NORMAL, outcome->COMPLETED, prescription_issued->false.
        # Only omit fields whose value already matches the NiFi default so live domain
        # semantics (e.g., URGENT/CRITICAL priority or REFERRED outcome) are preserved.
        if (
            dirty.get("event_type") in ("CHECK_IN", "RX_RECEIVED")
            and dirty.get("priority") == "NORMAL"
        ):
            dirty.pop("priority", None)
        elif dirty.get("event_type") == "CONSULT_END" and (
            dirty.get("outcome") == "COMPLETED" or not dirty.get("prescription_issued")
        ):
            if dirty.get("outcome") == "COMPLETED":
                dirty.pop("outcome", None)
            if not dirty.get("prescription_issued"):
                dirty.pop("prescription_issued", None)
        else:
            dirty["event_type"] = str(dirty["event_type"]).lower()

    return dirty, choice


def make_invalid_event(
    topic: str,
    now_utc: datetime,
    rng: random.Random,
) -> tuple[str, str, str]:
    """Generate a synthetic invalid raw message that NiFi MUST reject.

    Returns `(kafka_key, raw_payload_string, fault_label)`.
    These events are emitted out-of-band so they never corrupt real visits.
    """
    iso_now = format_utc_iso(now_utc)
    dept = rng.choice(DEPARTMENTS)

    if topic == TOPIC_CLINIC_RAW:
        fault_kind = rng.choice(
            [
                "malformed_json",
                "missing_visit_id",
                "invalid_timestamp",
                "unknown_event_type",
                "cross_domain_event",
                "invalid_room_status",
                "invalid_event_id",
            ]
        )

        if fault_kind == "malformed_json":
            return (
                "BAD-JSON-CLINIC",
                '{"event_id": "bad-json", "event_type": "CHECK_IN"',
                fault_kind,
            )

        if fault_kind == "missing_visit_id":
            # Matches database/events.md Section 5.4 example 2
            payload = {
                "event_id": new_event_id(),
                "event_type": "CHECK_IN",
                "event_time": iso_now,
                "patient_id": None,
                "department": dept,
            }
            return ("BAD-MISSING-VISIT", json.dumps(payload, separators=(",", ":")), fault_kind)

        if fault_kind == "invalid_timestamp":
            payload = {
                "event_id": new_event_id(),
                "event_type": "CHECK_IN",
                "event_time": "not-a-date",
                "patient_id": "PAT-99901",
                "visit_id": "VIS-BAD-0001",
                "department": dept,
                "priority": "NORMAL",
            }
            return ("VIS-BAD-0001", json.dumps(payload, separators=(",", ":")), fault_kind)

        if fault_kind == "unknown_event_type":
            # Matches database/events.md Section 5.4 example 4
            payload = {
                "event_id": new_event_id(),
                "event_type": "UNKNOWN_EVENT",
                "event_time": iso_now,
                "patient_id": "PAT-99902",
                "visit_id": "VIS-BAD-0002",
                "department": dept,
            }
            return ("VIS-BAD-0002", json.dumps(payload, separators=(",", ":")), fault_kind)

        if fault_kind == "cross_domain_event":
            # Pharmacy event sent to clinic-events-raw
            payload = {
                "event_id": new_event_id(),
                "event_type": "RX_RECEIVED",
                "event_time": iso_now,
                "prescription_id": "RX-BAD-0001",
                "patient_id": "PAT-99903",
                "visit_id": "VIS-BAD-0003",
                "counter_id": "PHARM-C1",
                "item_count": 2,
            }
            return ("RX-BAD-0001", json.dumps(payload, separators=(",", ":")), fault_kind)

        if fault_kind == "invalid_room_status":
            payload = {
                "event_id": new_event_id(),
                "event_type": "ROOM_STATUS",
                "event_time": iso_now,
                "room_id": "ROOM-999",
                "department": dept,
                "status": "ON_BREAK",
                "doctor_id": None,
                "visit_id": None,
            }
            return ("ROOM-999", json.dumps(payload, separators=(",", ":")), fault_kind)

        # invalid_event_id
        payload = {
            "event_id": "not-a-valid-uuid",
            "event_type": "CHECK_IN",
            "event_time": iso_now,
            "patient_id": "PAT-99904",
            "visit_id": "VIS-BAD-0004",
            "department": dept,
        }
        return ("VIS-BAD-0004", json.dumps(payload, separators=(",", ":")), fault_kind)

    # TOPIC_PHARMACY_RAW
    fault_kind = rng.choice(
        [
            "malformed_json",
            "missing_prescription_id",
            "invalid_timestamp",
            "invalid_item_count",
            "unknown_event_type",
            "cross_domain_event",
        ]
    )

    if fault_kind == "malformed_json":
        return (
            "BAD-JSON-PHARMACY",
            '{"event_id": "bad-json", "event_type": "RX_RECEIVED", "item_count":',
            fault_kind,
        )

    if fault_kind == "missing_prescription_id":
        payload = {
            "event_id": new_event_id(),
            "event_type": "RX_RECEIVED",
            "event_time": iso_now,
            "patient_id": "PAT-99911",
            "visit_id": "VIS-BAD-0011",
            "department": dept,
            "counter_id": "PHARM-C1",
            "item_count": 2,
        }
        return ("BAD-MISSING-RX", json.dumps(payload, separators=(",", ":")), fault_kind)

    if fault_kind == "invalid_timestamp":
        # Matches database/events.md Section 5.4 example 3
        payload = {
            "event_id": new_event_id(),
            "event_type": "RX_RECEIVED",
            "event_time": "05/01/2026 99:99",
            "prescription_id": "RX-BAD-0012",
            "patient_id": "PAT-99912",
            "visit_id": "VIS-BAD-0012",
            "counter_id": "PHARM-C1",
            "item_count": 2,
        }
        return ("RX-BAD-0012", json.dumps(payload, separators=(",", ":")), fault_kind)

    if fault_kind == "invalid_item_count":
        # Matches database/events.md Section 5.4 example 5 (0 or negative)
        bad_count = rng.choice([0, -1, -3])
        payload = {
            "event_id": new_event_id(),
            "event_type": "RX_RECEIVED",
            "event_time": iso_now,
            "prescription_id": "RX-BAD-0013",
            "patient_id": "PAT-99913",
            "visit_id": "VIS-BAD-0013",
            "counter_id": "PHARM-C2",
            "item_count": bad_count,
        }
        return ("RX-BAD-0013", json.dumps(payload, separators=(",", ":")), fault_kind)

    if fault_kind == "unknown_event_type":
        payload = {
            "event_id": new_event_id(),
            "event_type": "PHARMACY_CANCELLED",
            "event_time": iso_now,
            "prescription_id": "RX-BAD-0014",
            "patient_id": "PAT-99914",
            "visit_id": "VIS-BAD-0014",
            "counter_id": "PHARM-C1",
        }
        return ("RX-BAD-0014", json.dumps(payload, separators=(",", ":")), fault_kind)

    # cross_domain_event (clinic event sent to pharmacy-events-raw)
    payload = {
        "event_id": new_event_id(),
        "event_type": "CHECK_IN",
        "event_time": iso_now,
        "patient_id": "PAT-99915",
        "visit_id": "VIS-BAD-0015",
        "department": dept,
    }
    return ("VIS-BAD-0015", json.dumps(payload, separators=(",", ":")), fault_kind)
