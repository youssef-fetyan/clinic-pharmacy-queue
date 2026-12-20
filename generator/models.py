"""Domain models, constants, and canonical event builders for Project 17.

Every topic name, field name, enum value, identifier format, timestamp format,
and Kafka partition key strictly conforms to `database/events.md`.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional

# Kafka topics (raw ingestion stage)
TOPIC_CLINIC_RAW = "clinic-events-raw"
TOPIC_PHARMACY_RAW = "pharmacy-events-raw"

# Allowed event types per domain
CLINIC_EVENT_TYPES = ("CHECK_IN", "CONSULT_START", "CONSULT_END", "ROOM_STATUS")
PHARMACY_EVENT_TYPES = ("RX_RECEIVED", "DISPENSE_START", "DISPENSED")

# Standard enums matching database/events.md and PostgreSQL CHECK constraints
DEPARTMENTS = (
    "General Medicine",
    "Cardiology",
    "Pediatrics",
    "Orthopedics",
    "Dermatology",
)
PRIORITIES = ("NORMAL", "URGENT", "CRITICAL")
PRIORITY_RANK = {"CRITICAL": 0, "URGENT": 1, "NORMAL": 2}
OUTCOMES = ("COMPLETED", "REFERRED", "FOLLOW_UP")
ROOM_STATUSES = ("AVAILABLE", "OCCUPIED", "CLEANING", "OUT_OF_SERVICE")

KIOSK_IDS = ("KIOSK-01", "KIOSK-02", "KIOSK-03", "KIOSK-04")

# Initial consultation room & doctor topology (2 rooms per department = 10 rooms)
INITIAL_ROOM_SPECS: tuple[tuple[str, str, str], ...] = (
    ("ROOM-101", "General Medicine", "DOC-01"),
    ("ROOM-102", "General Medicine", "DOC-02"),
    ("ROOM-201", "Cardiology", "DOC-03"),
    ("ROOM-202", "Cardiology", "DOC-04"),
    ("ROOM-301", "Pediatrics", "DOC-05"),
    ("ROOM-302", "Pediatrics", "DOC-06"),
    ("ROOM-401", "Orthopedics", "DOC-07"),
    ("ROOM-402", "Orthopedics", "DOC-08"),
    ("ROOM-501", "Dermatology", "DOC-09"),
    ("ROOM-502", "Dermatology", "DOC-10"),
)

# Pharmacy counters & assigned pharmacists
INITIAL_COUNTER_SPECS: tuple[tuple[str, str], ...] = (
    ("PHARM-C1", "PH-01"),
    ("PHARM-C2", "PH-02"),
    ("PHARM-C3", "PH-03"),
)


def format_utc_iso(dt: datetime) -> str:
    """Format a datetime as canonical ISO-8601 UTC with millisecond precision."""
    utc_dt = dt.astimezone(timezone.utc)
    return utc_dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{utc_dt.microsecond // 1000:03d}Z"


def new_event_id() -> str:
    """Return a lowercase UUID v4 string."""
    return str(uuid.uuid4())


@dataclass(frozen=True)
class ModeProfile:
    """Simulation timing and arrival parameters for normal vs busy modes."""

    name: str
    mean_arrival_interval_s: float
    department_weights: dict[str, float]
    priority_weights: tuple[float, float, float]  # NORMAL, URGENT, CRITICAL
    consult_duration_range_s: tuple[float, float]
    cleaning_duration_range_s: tuple[float, float]
    room_break_probability: float
    room_break_duration_range_s: tuple[float, float]
    start_one_room_out_of_service: bool
    prescription_probability: float
    walk_to_pharmacy_range_s: tuple[float, float]
    dispense_base_range_s: tuple[float, float]
    dispense_per_item_s: float
    heartbeat_interval_s: float
    max_waiting_per_dept: int = 0  # 0 = uncapped
    max_pharmacy_waiting_per_counter: int = 0  # 0 = uncapped


MODE_PROFILES: dict[str, ModeProfile] = {
    "normal": ModeProfile(
        name="normal",
        mean_arrival_interval_s=0.80,
        department_weights={
            "General Medicine": 0.28,
            "Cardiology": 0.20,
            "Pediatrics": 0.20,
            "Orthopedics": 0.17,
            "Dermatology": 0.15,
        },
        priority_weights=(0.80, 0.16, 0.04),
        consult_duration_range_s=(2.0, 3.8),
        cleaning_duration_range_s=(0.6, 1.2),
        room_break_probability=0.04,
        room_break_duration_range_s=(5.0, 9.0),
        start_one_room_out_of_service=False,
        prescription_probability=0.80,
        walk_to_pharmacy_range_s=(0.25, 0.6),
        dispense_base_range_s=(1.2, 2.2),
        dispense_per_item_s=0.20,
        heartbeat_interval_s=5.0,
    ),
    "busy": ModeProfile(
        name="busy",
        mean_arrival_interval_s=0.45,
        department_weights={
            "General Medicine": 0.30,
            "Cardiology": 0.28,
            "Pediatrics": 0.18,
            "Orthopedics": 0.14,
            "Dermatology": 0.10,
        },
        priority_weights=(0.70, 0.22, 0.08),
        consult_duration_range_s=(2.2, 4.6),
        cleaning_duration_range_s=(0.8, 1.6),
        room_break_probability=0.08,
        room_break_duration_range_s=(7.0, 12.0),
        start_one_room_out_of_service=True,
        prescription_probability=0.85,
        walk_to_pharmacy_range_s=(0.25, 0.55),
        dispense_base_range_s=(1.5, 2.4),
        dispense_per_item_s=0.22,
        heartbeat_interval_s=4.0,
        max_waiting_per_dept=10,
        max_pharmacy_waiting_per_counter=5,
    ),
}


@dataclass
class PatientVisit:
    """Tracks a single outpatient clinic visit lifecycle."""

    visit_id: str
    patient_id: str
    department: str
    priority: str
    kiosk_id: str
    check_in_monotonic: float
    last_event_utc: Optional[datetime] = None
    room_id: Optional[str] = None
    doctor_id: Optional[str] = None
    status: str = "WAITING"  # WAITING -> IN_CONSULT -> COMPLETED


@dataclass
class ConsultationRoom:
    """Tracks the operational state of a consultation room."""

    room_id: str
    department: str
    assigned_doctor_id: str
    status: str = "AVAILABLE"  # AVAILABLE | OCCUPIED | CLEANING | OUT_OF_SERVICE
    current_visit_id: Optional[str] = None
    last_event_utc: Optional[datetime] = None

    @property
    def active_doctor_id(self) -> Optional[str]:
        """Doctor ID is populated when AVAILABLE or OCCUPIED, else None."""
        if self.status in ("AVAILABLE", "OCCUPIED"):
            return self.assigned_doctor_id
        return None


@dataclass
class Prescription:
    """Tracks a single pharmacy prescription lifecycle."""

    prescription_id: str
    patient_id: str
    visit_id: str
    department: str
    counter_id: str
    item_count: int
    priority: str
    rx_received_monotonic: float
    last_event_utc: Optional[datetime] = None
    pharmacist_id: Optional[str] = None
    status: str = "WAITING"  # WAITING -> DISPENSING -> DISPENSED


@dataclass
class PharmacyCounter:
    """Tracks a pharmacy dispensing counter and its waiting queue."""

    counter_id: str
    pharmacist_id: str
    active_prescription_id: Optional[str] = None
    waiting_queue: list[Prescription] = field(default_factory=list)

    @property
    def queue_load(self) -> int:
        return len(self.waiting_queue) + (1 if self.active_prescription_id else 0)


# ---------------------------------------------------------------------------
# Canonical Event Payload Builders (database/events.md Sections 3 & 4)
# ---------------------------------------------------------------------------


def build_check_in_event(visit: PatientVisit, event_time: datetime) -> dict[str, Any]:
    return {
        "event_id": new_event_id(),
        "event_type": "CHECK_IN",
        "event_time": format_utc_iso(event_time),
        "patient_id": visit.patient_id,
        "visit_id": visit.visit_id,
        "department": visit.department,
        "priority": visit.priority,
        "kiosk_id": visit.kiosk_id,
    }


def build_consult_start_event(visit: PatientVisit, event_time: datetime) -> dict[str, Any]:
    return {
        "event_id": new_event_id(),
        "event_type": "CONSULT_START",
        "event_time": format_utc_iso(event_time),
        "patient_id": visit.patient_id,
        "visit_id": visit.visit_id,
        "department": visit.department,
        "room_id": visit.room_id,
        "doctor_id": visit.doctor_id,
    }


def build_consult_end_event(
    visit: PatientVisit,
    event_time: datetime,
    prescription_issued: bool,
    outcome: str,
) -> dict[str, Any]:
    return {
        "event_id": new_event_id(),
        "event_type": "CONSULT_END",
        "event_time": format_utc_iso(event_time),
        "patient_id": visit.patient_id,
        "visit_id": visit.visit_id,
        "department": visit.department,
        "room_id": visit.room_id,
        "doctor_id": visit.doctor_id,
        "prescription_issued": prescription_issued,
        "outcome": outcome,
    }


def build_room_status_event(room: ConsultationRoom, event_time: datetime) -> dict[str, Any]:
    return {
        "event_id": new_event_id(),
        "event_type": "ROOM_STATUS",
        "event_time": format_utc_iso(event_time),
        "room_id": room.room_id,
        "department": room.department,
        "status": room.status,
        "doctor_id": room.active_doctor_id,
        "visit_id": room.current_visit_id if room.status == "OCCUPIED" else None,
    }


def build_rx_received_event(rx: Prescription, event_time: datetime) -> dict[str, Any]:
    return {
        "event_id": new_event_id(),
        "event_type": "RX_RECEIVED",
        "event_time": format_utc_iso(event_time),
        "prescription_id": rx.prescription_id,
        "patient_id": rx.patient_id,
        "visit_id": rx.visit_id,
        "department": rx.department,
        "counter_id": rx.counter_id,
        "item_count": rx.item_count,
        "priority": rx.priority,
    }


def build_dispense_start_event(rx: Prescription, event_time: datetime) -> dict[str, Any]:
    return {
        "event_id": new_event_id(),
        "event_type": "DISPENSE_START",
        "event_time": format_utc_iso(event_time),
        "prescription_id": rx.prescription_id,
        "patient_id": rx.patient_id,
        "visit_id": rx.visit_id,
        "counter_id": rx.counter_id,
        "pharmacist_id": rx.pharmacist_id,
        "department": rx.department,
    }


def build_dispensed_event(rx: Prescription, event_time: datetime) -> dict[str, Any]:
    return {
        "event_id": new_event_id(),
        "event_type": "DISPENSED",
        "event_time": format_utc_iso(event_time),
        "prescription_id": rx.prescription_id,
        "patient_id": rx.patient_id,
        "visit_id": rx.visit_id,
        "counter_id": rx.counter_id,
        "pharmacist_id": rx.pharmacist_id,
        "department": rx.department,
        "item_count": rx.item_count,
    }
