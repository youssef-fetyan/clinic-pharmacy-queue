#!/usr/bin/env python3
"""Real-Time Outpatient Clinic & Pharmacy Event Simulator (Phase 2).

Generates stateful, causally ordered outpatient clinic and pharmacy event
streams conforming strictly to `database/events.md` and publishes them to
Kafka (`clinic-events-raw`, `pharmacy-events-raw`) or stdout (`--dry-run`).
"""

from __future__ import annotations

import argparse
import heapq
import random
import signal
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Optional

# Ensure sibling modules resolve cleanly regardless of working directory.
_SCRIPT_DIR = Path(__file__).resolve().parent
if str(_SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPT_DIR))

from fault_injector import make_invalid_event, make_normalizable
from models import (
    DEPARTMENTS,
    INITIAL_COUNTER_SPECS,
    INITIAL_ROOM_SPECS,
    KIOSK_IDS,
    MODE_PROFILES,
    OUTCOMES,
    PRIORITIES,
    PRIORITY_RANK,
    TOPIC_CLINIC_RAW,
    TOPIC_PHARMACY_RAW,
    ConsultationRoom,
    ModeProfile,
    PatientVisit,
    PharmacyCounter,
    Prescription,
    build_check_in_event,
    build_consult_end_event,
    build_consult_start_event,
    build_dispense_start_event,
    build_dispensed_event,
    build_room_status_event,
    build_rx_received_event,
)
from publisher import BasePublisher, DryRunPublisher, KafkaEventPublisher


class ClinicPharmacySimulator:
    """Discrete-event real-time simulator for outpatient clinic & pharmacy queues."""

    def __init__(
        self,
        publisher: BasePublisher,
        profile: ModeProfile,
        bad_event_rate: float = 0.05,
        speed: float = 1.0,
        duration: float = 0.0,
        seed: Optional[int] = None,
    ) -> None:
        self.publisher = publisher
        self.profile = profile
        self.bad_event_rate = bad_event_rate
        self.speed = speed
        self.duration = duration
        self.rng = random.Random(seed)

        self._stop_requested = False
        self._event_heap: list[tuple[float, int, Callable[[], None]]] = []
        self._heap_seq = 0

        # Sequence counters (offset from wall clock seconds to minimize PK reuse across runs)
        base_offset = ((int(time.time()) % 7000) + 1000) if seed is None else 0
        self._patient_seq = 10000 + base_offset
        self._visit_seq = base_offset
        self._rx_seq = base_offset

        # Clinic state
        self.rooms: dict[str, ConsultationRoom] = {}
        self.rooms_by_dept: dict[str, list[ConsultationRoom]] = {d: [] for d in DEPARTMENTS}
        self._reserved_rooms: set[str] = set()
        self.waiting_by_dept: dict[str, list[PatientVisit]] = {d: [] for d in DEPARTMENTS}
        self.active_visits: dict[str, PatientVisit] = {}
        self.completed_visits_count = 0

        # Pharmacy state
        self.counters: dict[str, PharmacyCounter] = {}
        self._scheduled_counters: set[str] = set()
        self.active_prescriptions: dict[str, Prescription] = {}
        self.dispensed_count = 0

        self._init_topology()

    def _init_topology(self) -> None:
        for room_id, dept, doc_id in INITIAL_ROOM_SPECS:
            room = ConsultationRoom(
                room_id=room_id,
                department=dept,
                assigned_doctor_id=doc_id,
                status="AVAILABLE",
            )
            self.rooms[room_id] = room
            self.rooms_by_dept[dept].append(room)

        if self.profile.start_one_room_out_of_service:
            # Put one Cardiology room on break at startup in busy mode to build queue pressure
            break_room = self.rooms["ROOM-202"]
            break_room.status = "OUT_OF_SERVICE"

        for counter_id, pharmacist_id in INITIAL_COUNTER_SPECS:
            self.counters[counter_id] = PharmacyCounter(
                counter_id=counter_id,
                pharmacist_id=pharmacist_id,
            )

    def request_stop(self, *_args: Any) -> None:
        self._stop_requested = True

    def _scaled(self, seconds: float) -> float:
        return seconds / self.speed

    def _schedule(self, delay_seconds: float, callback: Callable[[], None]) -> None:
        self._heap_seq += 1
        fire_at = time.monotonic() + max(0.0, delay_seconds)
        heapq.heappush(self._event_heap, (fire_at, self._heap_seq, callback))

    @staticmethod
    def _monotonic_utc(last_utc: Optional[datetime]) -> datetime:
        now = datetime.now(timezone.utc)
        now = now.replace(microsecond=(now.microsecond // 1000) * 1000)
        if last_utc is not None:
            last_ms = last_utc.replace(microsecond=(last_utc.microsecond // 1000) * 1000)
            if now <= last_ms:
                now = last_ms + timedelta(milliseconds=1)
        return now

    def _next_patient_id(self) -> str:
        self._patient_seq += 1
        return f"PAT-{self._patient_seq:05d}"

    def _next_visit_id(self, now_utc: datetime) -> str:
        self._visit_seq += 1
        return f"VIS-{now_utc.strftime('%Y%m%d')}-{self._visit_seq:04d}"

    def _next_rx_id(self, now_utc: datetime) -> str:
        self._rx_seq += 1
        return f"RX-{now_utc.strftime('%Y%m%d')}-{self._rx_seq:04d}"

    def _emit_event(
        self,
        topic: str,
        key: str,
        payload: dict[str, Any],
        now_utc: datetime,
    ) -> None:
        """Emit a canonical event, applying configured normalizable & invalid fault rates."""
        canonical_type = str(payload["event_type"])

        # Half of bad_event_rate mutates valid events into NiFi-normalizable form
        # (preserving partition key and causal lifecycle integrity).
        if self.bad_event_rate > 0.0 and self.rng.random() < (self.bad_event_rate * 0.5):
            dirty_payload, label = make_normalizable(payload, self.rng)
            self.publisher.publish_dict(
                topic=topic,
                key=key,
                payload=dirty_payload,
                category="normalizable",
                canonical_event_type=canonical_type,
                fault_label=f"norm:{label}",
            )
        else:
            self.publisher.publish_dict(
                topic=topic,
                key=key,
                payload=payload,
                category="valid",
                canonical_event_type=canonical_type,
            )

        # Other half of bad_event_rate injects an out-of-band invalid/rejectable event
        # so NiFi dead-letter routing is tested without corrupting live journeys.
        if self.bad_event_rate > 0.0 and self.rng.random() < (self.bad_event_rate * 0.5):
            bad_key, bad_raw, fault_label = make_invalid_event(topic, now_utc, self.rng)
            self.publisher.publish_raw(
                topic=topic,
                key=bad_key,
                raw_payload=bad_raw,
                category="invalid",
                canonical_event_type=None,
                fault_label=f"inv:{fault_label}",
            )

    def _emit_room_status(self, room: ConsultationRoom) -> None:
        now_utc = self._monotonic_utc(room.last_event_utc)
        room.last_event_utc = now_utc
        payload = build_room_status_event(room, now_utc)
        self._emit_event(TOPIC_CLINIC_RAW, room.room_id, payload, now_utc)

    # -----------------------------------------------------------------------
    # Clinic State Transitions
    # -----------------------------------------------------------------------

    def _on_patient_arrival(self) -> None:
        now_utc = datetime.now(timezone.utc)
        depts = list(self.profile.department_weights.keys())
        weights = list(self.profile.department_weights.values())
        department = self.rng.choices(depts, weights=weights, k=1)[0]

        max_dept_q = self.profile.max_waiting_per_dept
        if max_dept_q <= 0 or len(self.waiting_by_dept[department]) < max_dept_q:
            priority = self.rng.choices(PRIORITIES, weights=self.profile.priority_weights, k=1)[0]
            kiosk_id = self.rng.choice(KIOSK_IDS)

            visit = PatientVisit(
                visit_id=self._next_visit_id(now_utc),
                patient_id=self._next_patient_id(),
                department=department,
                priority=priority,
                kiosk_id=kiosk_id,
                check_in_monotonic=time.monotonic(),
                last_event_utc=now_utc,
            )
            self.active_visits[visit.visit_id] = visit
            self.waiting_by_dept[department].append(visit)

            payload = build_check_in_event(visit, now_utc)
            self._emit_event(TOPIC_CLINIC_RAW, visit.visit_id, payload, now_utc)

            # Dispatch immediately if an unreserved AVAILABLE room exists in this department
            self._try_dispatch_department(department)

        # Schedule the next check-in arrival (exponential inter-arrival process)
        next_delay = self._scaled(self.rng.expovariate(1.0 / self.profile.mean_arrival_interval_s))
        self._schedule(next_delay, self._on_patient_arrival)

    def _try_dispatch_department(self, department: str) -> None:
        if not self.waiting_by_dept[department]:
            return
        for room in self.rooms_by_dept[department]:
            if room.status == "AVAILABLE" and room.room_id not in self._reserved_rooms:
                self._reserved_rooms.add(room.room_id)
                call_delay = self._scaled(self.rng.uniform(0.12, 0.30))
                self._schedule(call_delay, lambda r=room: self._on_consult_start(r))
                break

    def _on_consult_start(self, room: ConsultationRoom) -> None:
        self._reserved_rooms.discard(room.room_id)
        if room.status != "AVAILABLE":
            return

        queue = self.waiting_by_dept[room.department]
        if not queue:
            return

        # Priority-aware FIFO (CRITICAL > URGENT > NORMAL, then earliest check-in)
        queue.sort(key=lambda v: (PRIORITY_RANK[v.priority], v.check_in_monotonic))
        visit = queue.pop(0)

        now_utc = self._monotonic_utc(visit.last_event_utc)
        visit.last_event_utc = now_utc
        visit.status = "IN_CONSULT"
        visit.room_id = room.room_id
        visit.doctor_id = room.assigned_doctor_id

        payload = build_consult_start_event(visit, now_utc)
        self._emit_event(TOPIC_CLINIC_RAW, visit.visit_id, payload, now_utc)

        room.status = "OCCUPIED"
        room.current_visit_id = visit.visit_id
        self._emit_room_status(room)

        consult_duration = self._scaled(self.rng.uniform(*self.profile.consult_duration_range_s))
        self._schedule(consult_duration, lambda v=visit, r=room: self._on_consult_end(v, r))

    def _on_consult_end(self, visit: PatientVisit, room: ConsultationRoom) -> None:
        now_utc = self._monotonic_utc(visit.last_event_utc)
        visit.last_event_utc = now_utc
        visit.status = "COMPLETED"
        self.completed_visits_count += 1
        self.active_visits.pop(visit.visit_id, None)

        prescription_issued = self.rng.random() < self.profile.prescription_probability
        max_rx_q = self.profile.max_pharmacy_waiting_per_counter
        if (
            prescription_issued
            and max_rx_q > 0
            and all(len(c.waiting_queue) >= max_rx_q for c in self.counters.values())
        ):
            # Counter-queue backpressure: external pharmacy fill when all counters are at cap
            prescription_issued = False
        outcome = self.rng.choices(OUTCOMES, weights=(0.75, 0.08, 0.17), k=1)[0]

        payload = build_consult_end_event(
            visit=visit,
            event_time=now_utc,
            prescription_issued=prescription_issued,
            outcome=outcome,
        )
        self._emit_event(TOPIC_CLINIC_RAW, visit.visit_id, payload, now_utc)

        # Room transitions OCCUPIED -> CLEANING
        room.status = "CLEANING"
        room.current_visit_id = None
        self._emit_room_status(room)

        clean_delay = self._scaled(self.rng.uniform(*self.profile.cleaning_duration_range_s))
        self._schedule(clean_delay, lambda r=room: self._on_room_cleaned(r))

        if prescription_issued:
            walk_delay = self._scaled(self.rng.uniform(*self.profile.walk_to_pharmacy_range_s))
            self._schedule(walk_delay, lambda v=visit: self._on_rx_received(v))

    def _on_room_cleaned(self, room: ConsultationRoom) -> None:
        # Optionally rotate a room into OUT_OF_SERVICE (break) if another room in dept isn't out
        other_operational = any(
            r.room_id != room.room_id and r.status != "OUT_OF_SERVICE"
            for r in self.rooms_by_dept[room.department]
        )
        if other_operational and self.rng.random() < self.profile.room_break_probability:
            room.status = "OUT_OF_SERVICE"
            room.current_visit_id = None
            self._emit_room_status(room)
            break_delay = self._scaled(self.rng.uniform(*self.profile.room_break_duration_range_s))
            self._schedule(break_delay, lambda r=room: self._on_room_break_end(r))
            return

        room.status = "AVAILABLE"
        room.current_visit_id = None
        if self.waiting_by_dept[room.department]:
            # Pull next waiting patient directly (CLEANING -> OCCUPIED) without a spurious AVAILABLE flicker
            self._on_consult_start(room)
        else:
            self._emit_room_status(room)

    def _on_room_break_end(self, room: ConsultationRoom) -> None:
        room.status = "AVAILABLE"
        room.current_visit_id = None
        if self.waiting_by_dept[room.department]:
            # Pull next waiting patient directly (OUT_OF_SERVICE -> OCCUPIED) without a spurious AVAILABLE flicker
            self._on_consult_start(room)
        else:
            self._emit_room_status(room)

    def _on_room_heartbeat(self) -> None:
        for room in self.rooms.values():
            self._emit_room_status(room)
        self._schedule(self._scaled(self.profile.heartbeat_interval_s), self._on_room_heartbeat)

    # -----------------------------------------------------------------------
    # Pharmacy State Transitions
    # -----------------------------------------------------------------------

    def _select_counter(self) -> PharmacyCounter:
        counters = list(self.counters.values())
        min_load = min(c.queue_load for c in counters)
        candidates = [c for c in counters if c.queue_load == min_load]
        return self.rng.choice(candidates)

    def _on_rx_received(self, visit: PatientVisit) -> None:
        counter = self._select_counter()
        now_utc = self._monotonic_utc(visit.last_event_utc)
        rx = Prescription(
            prescription_id=self._next_rx_id(now_utc),
            patient_id=visit.patient_id,
            visit_id=visit.visit_id,
            department=visit.department,
            counter_id=counter.counter_id,
            item_count=self.rng.randint(1, 5),
            priority=visit.priority,
            rx_received_monotonic=time.monotonic(),
            last_event_utc=now_utc,
        )
        self.active_prescriptions[rx.prescription_id] = rx
        counter.waiting_queue.append(rx)

        payload = build_rx_received_event(rx, now_utc)
        self._emit_event(TOPIC_PHARMACY_RAW, rx.prescription_id, payload, now_utc)

        self._try_dispatch_counter(counter)

    def _try_dispatch_counter(self, counter: PharmacyCounter) -> None:
        if (
            counter.active_prescription_id is None
            and counter.waiting_queue
            and counter.counter_id not in self._scheduled_counters
        ):
            self._scheduled_counters.add(counter.counter_id)
            pickup_delay = self._scaled(self.rng.uniform(0.12, 0.30))
            self._schedule(pickup_delay, lambda c=counter: self._on_dispense_start(c))

    def _on_dispense_start(self, counter: PharmacyCounter) -> None:
        self._scheduled_counters.discard(counter.counter_id)
        if counter.active_prescription_id is not None or not counter.waiting_queue:
            return

        counter.waiting_queue.sort(
            key=lambda r: (PRIORITY_RANK[r.priority], r.rx_received_monotonic)
        )
        rx = counter.waiting_queue.pop(0)

        now_utc = self._monotonic_utc(rx.last_event_utc)
        rx.last_event_utc = now_utc
        rx.status = "DISPENSING"
        rx.pharmacist_id = counter.pharmacist_id
        counter.active_prescription_id = rx.prescription_id

        payload = build_dispense_start_event(rx, now_utc)
        self._emit_event(TOPIC_PHARMACY_RAW, rx.prescription_id, payload, now_utc)

        base_dispense = self.rng.uniform(*self.profile.dispense_base_range_s)
        dispense_duration = self._scaled(
            base_dispense + rx.item_count * self.profile.dispense_per_item_s
        )
        self._schedule(dispense_duration, lambda r=rx, c=counter: self._on_dispensed(r, c))

    def _on_dispensed(self, rx: Prescription, counter: PharmacyCounter) -> None:
        now_utc = self._monotonic_utc(rx.last_event_utc)
        rx.last_event_utc = now_utc
        rx.status = "DISPENSED"
        counter.active_prescription_id = None
        self.dispensed_count += 1
        self.active_prescriptions.pop(rx.prescription_id, None)

        payload = build_dispensed_event(rx, now_utc)
        self._emit_event(TOPIC_PHARMACY_RAW, rx.prescription_id, payload, now_utc)

        self._try_dispatch_counter(counter)

    # -----------------------------------------------------------------------
    # Main Event Loop
    # -----------------------------------------------------------------------

    def _close_in_flight_on_exit(self) -> None:
        """Emit causally ordered closing events for all in-flight and WAITING items on exit."""
        self._reserved_rooms.clear()
        self._scheduled_counters.clear()

        # 1. Finish currently OCCUPIED consultations
        for room in self.rooms.values():
            if room.status == "OCCUPIED" and room.current_visit_id:
                visit = self.active_visits.pop(room.current_visit_id, None)
                if visit is not None:
                    now_utc = self._monotonic_utc(visit.last_event_utc)
                    visit.last_event_utc = now_utc
                    visit.status = "COMPLETED"
                    self.completed_visits_count += 1
                    payload = build_consult_end_event(
                        visit=visit,
                        event_time=now_utc,
                        prescription_issued=False,
                        outcome="COMPLETED",
                    )
                    self._emit_event(TOPIC_CLINIC_RAW, visit.visit_id, payload, now_utc)
                room.current_visit_id = None

        # 2. Drain remaining WAITING clinic visits (CONSULT_START -> CONSULT_END)
        for dept, queue in self.waiting_by_dept.items():
            if not queue:
                continue
            queue.sort(key=lambda v: (PRIORITY_RANK[v.priority], v.check_in_monotonic))
            dept_rooms = self.rooms_by_dept[dept]
            idx = 0
            while queue:
                visit = queue.pop(0)
                self.active_visits.pop(visit.visit_id, None)
                room = dept_rooms[idx % len(dept_rooms)]
                idx += 1

                visit.room_id = room.room_id
                visit.doctor_id = room.assigned_doctor_id

                start_utc = self._monotonic_utc(visit.last_event_utc)
                visit.last_event_utc = start_utc
                visit.status = "IN_CONSULT"
                self._emit_event(
                    TOPIC_CLINIC_RAW,
                    visit.visit_id,
                    build_consult_start_event(visit, start_utc),
                    start_utc,
                )

                end_utc = self._monotonic_utc(visit.last_event_utc)
                visit.last_event_utc = end_utc
                visit.status = "COMPLETED"
                self.completed_visits_count += 1
                self._emit_event(
                    TOPIC_CLINIC_RAW,
                    visit.visit_id,
                    build_consult_end_event(
                        visit=visit,
                        event_time=end_utc,
                        prescription_issued=False,
                        outcome="COMPLETED",
                    ),
                    end_utc,
                )

        # 3. Return all OCCUPIED / CLEANING / OUT_OF_SERVICE (break) rooms to AVAILABLE
        for room in self.rooms.values():
            if room.status != "AVAILABLE" or room.current_visit_id is not None:
                room.status = "AVAILABLE"
                room.current_visit_id = None
                self._emit_room_status(room)

        # 4. Finish currently DISPENSING prescriptions and drain remaining WAITING prescriptions
        for counter in self.counters.values():
            if counter.active_prescription_id:
                rx = self.active_prescriptions.pop(counter.active_prescription_id, None)
                counter.active_prescription_id = None
                if rx is not None:
                    now_utc = self._monotonic_utc(rx.last_event_utc)
                    rx.last_event_utc = now_utc
                    rx.status = "DISPENSED"
                    self.dispensed_count += 1
                    payload = build_dispensed_event(rx, now_utc)
                    self._emit_event(TOPIC_PHARMACY_RAW, rx.prescription_id, payload, now_utc)

            if counter.waiting_queue:
                counter.waiting_queue.sort(
                    key=lambda r: (PRIORITY_RANK[r.priority], r.rx_received_monotonic)
                )
                while counter.waiting_queue:
                    rx = counter.waiting_queue.pop(0)
                    self.active_prescriptions.pop(rx.prescription_id, None)
                    rx.pharmacist_id = counter.pharmacist_id

                    start_utc = self._monotonic_utc(rx.last_event_utc)
                    rx.last_event_utc = start_utc
                    rx.status = "DISPENSING"
                    self._emit_event(
                        TOPIC_PHARMACY_RAW,
                        rx.prescription_id,
                        build_dispense_start_event(rx, start_utc),
                        start_utc,
                    )

                    end_utc = self._monotonic_utc(rx.last_event_utc)
                    rx.last_event_utc = end_utc
                    rx.status = "DISPENSED"
                    self.dispensed_count += 1
                    self._emit_event(
                        TOPIC_PHARMACY_RAW,
                        rx.prescription_id,
                        build_dispensed_event(rx, end_utc),
                        end_utc,
                    )

    def _format_live_queue_snapshot(self) -> str:
        clinic_waiting = sum(len(q) for q in self.waiting_by_dept.values())
        in_consult = sum(1 for r in self.rooms.values() if r.status == "OCCUPIED")
        out_of_service = sum(1 for r in self.rooms.values() if r.status == "OUT_OF_SERVICE")
        pharm_waiting = sum(len(c.waiting_queue) for c in self.counters.values())
        pharm_dispensing = sum(
            1 for c in self.counters.values() if c.active_prescription_id is not None
        )
        dept_breakdown = ", ".join(
            f"{dept}={len(q)}" for dept, q in self.waiting_by_dept.items()
        )
        counter_breakdown = ", ".join(
            f"{c.counter_id}={len(c.waiting_queue)}" for c in self.counters.values()
        )
        return "\n".join(
            [
                "Final Live Operational State:",
                f"  Clinic waiting={clinic_waiting} ({dept_breakdown})",
                f"  Clinic in_consult={in_consult}, rooms_out_of_service={out_of_service}, "
                f"completed_consults={self.completed_visits_count}",
                f"  Pharmacy waiting={pharm_waiting} ({counter_breakdown}), "
                f"dispensing={pharm_dispensing}, dispensed={self.dispensed_count}",
            ]
        )

    def run(self) -> None:
        start_mono = time.monotonic()
        end_mono = (start_mono + self.duration) if self.duration > 0 else None

        # Emit initial room statuses at startup
        for room in self.rooms.values():
            self._emit_room_status(room)
            if room.status == "OUT_OF_SERVICE":
                break_delay = self._scaled(
                    self.rng.uniform(*self.profile.room_break_duration_range_s)
                )
                self._schedule(break_delay, lambda r=room: self._on_room_break_end(r))

        # Kick off arrivals immediately and schedule periodic room heartbeats
        self._schedule(0.05, self._on_patient_arrival)
        self._schedule(self._scaled(self.profile.heartbeat_interval_s), self._on_room_heartbeat)

        try:
            while not self._stop_requested and self._event_heap:
                now_mono = time.monotonic()
                if end_mono is not None and now_mono >= end_mono:
                    break

                next_fire = self._event_heap[0][0]
                if end_mono is not None and next_fire > end_mono:
                    remaining = end_mono - now_mono
                    if remaining > 0:
                        time.sleep(min(remaining, 0.1))
                    continue

                if next_fire > now_mono:
                    time.sleep(min(next_fire - now_mono, 0.1))
                    continue

                _, _, callback = heapq.heappop(self._event_heap)
                callback()
        except KeyboardInterrupt:
            self._stop_requested = True
        finally:
            self._close_in_flight_on_exit()
            elapsed = time.monotonic() - start_mono
            self.publisher.flush_and_close()

            extra_parts = [self._format_live_queue_snapshot()]
            if isinstance(self.publisher, KafkaEventPublisher):
                part_summary = self.publisher.format_partition_summary()
                if part_summary:
                    extra_parts.append(part_summary)

            print(
                self.publisher.stats.format_summary(
                    elapsed_seconds=elapsed,
                    extra_status="\n\n".join(extra_parts),
                ),
                flush=True,
            )


def _valid_rate(value: str) -> float:
    parsed = float(value)
    if not (0.0 <= parsed <= 1.0):
        raise argparse.ArgumentTypeError("--bad-event-rate must be between 0.0 and 1.0")
    return parsed


def _positive_float(value: str) -> float:
    parsed = float(value)
    if parsed <= 0.0:
        raise argparse.ArgumentTypeError("value must be > 0.0")
    return parsed


def _non_negative_float(value: str) -> float:
    parsed = float(value)
    if parsed < 0.0:
        raise argparse.ArgumentTypeError("--duration must be >= 0")
    return parsed


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Project 17 Real-Time Outpatient Clinic & Pharmacy Event Simulator",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:29092",
        help="Kafka bootstrap servers (default: localhost:29092)",
    )
    parser.add_argument(
        "--mode",
        choices=("normal", "busy"),
        default="normal",
        help="Traffic profile: 'normal' (healthy queues) or 'busy' (queue surge) (default: normal)",
    )
    parser.add_argument(
        "--bad-event-rate",
        type=_valid_rate,
        default=0.05,
        help="Rate [0.0-1.0] of dirty events split between normalizable and invalid (default: 0.05)",
    )
    parser.add_argument(
        "--speed",
        type=_positive_float,
        default=1.0,
        help="Time-compression multiplier (> 0, e.g. 2.0 runs 2x faster) (default: 1.0)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print generated (topic, key, payload) lines to stdout without connecting to Kafka",
    )
    parser.add_argument(
        "--duration",
        type=_non_negative_float,
        default=0.0,
        help="Run duration in seconds (0 = run until Ctrl+C) (default: 0)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Optional PRNG seed for reproducible runs",
    )
    return parser.parse_args(argv)


def main(argv: Optional[list[str]] = None) -> int:
    args = parse_args(argv)
    profile = MODE_PROFILES[args.mode]

    if args.dry_run:
        publisher: BasePublisher = DryRunPublisher()
        target_desc = "stdout (--dry-run)"
    else:
        try:
            publisher = KafkaEventPublisher(args.bootstrap_servers)
        except Exception as exc:
            print(
                f"[ERROR] Failed to connect to Kafka at '{args.bootstrap_servers}': {exc}",
                file=sys.stderr,
            )
            return 1
        target_desc = f"Kafka ({args.bootstrap_servers})"

    duration_desc = f"{args.duration}s" if args.duration > 0 else "until Ctrl+C"
    print(
        f"Starting Clinic & Pharmacy Event Simulator | target={target_desc} | "
        f"mode={args.mode} | bad_event_rate={args.bad_event_rate} | "
        f"speed={args.speed}x | duration={duration_desc}",
        flush=True,
    )

    sim = ClinicPharmacySimulator(
        publisher=publisher,
        profile=profile,
        bad_event_rate=args.bad_event_rate,
        speed=args.speed,
        duration=args.duration,
        seed=args.seed,
    )

    signal.signal(signal.SIGINT, sim.request_stop)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, sim.request_stop)

    sim.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
