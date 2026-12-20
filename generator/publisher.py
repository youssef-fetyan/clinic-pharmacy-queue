"""Event publishing layer supporting live Kafka and stdout dry-run modes."""

from __future__ import annotations

import json
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import Any, Optional

from models import TOPIC_CLINIC_RAW, TOPIC_PHARMACY_RAW


@dataclass
class PublishStats:
    """Tracks counts of valid, normalizable, and invalid events per topic."""

    by_topic: dict[str, Counter[str]] = field(
        default_factory=lambda: {
            TOPIC_CLINIC_RAW: Counter(),
            TOPIC_PHARMACY_RAW: Counter(),
        }
    )
    by_event_type: Counter[str] = field(default_factory=Counter)
    by_fault_label: Counter[str] = field(default_factory=Counter)
    delivery_errors: int = 0

    def record(
        self,
        topic: str,
        category: str,
        event_type: Optional[str] = None,
        fault_label: Optional[str] = None,
    ) -> None:
        if topic not in self.by_topic:
            self.by_topic[topic] = Counter()
        self.by_topic[topic][category] += 1
        if event_type:
            self.by_event_type[event_type] += 1
        if fault_label:
            self.by_fault_label[fault_label] += 1

    def format_summary(self, elapsed_seconds: float, extra_status: Optional[str] = None) -> str:
        lines = [
            "",
            "=" * 72,
            f"Simulation Summary (elapsed: {elapsed_seconds:.2f}s)",
            "=" * 72,
            f"{'Topic':<24} {'Valid':>8} {'Normalizable':>14} {'Invalid':>9} {'Total':>8}",
            "-" * 72,
        ]
        grand_valid = grand_norm = grand_invalid = 0
        for topic in (TOPIC_CLINIC_RAW, TOPIC_PHARMACY_RAW):
            counts = self.by_topic.get(topic, Counter())
            v = counts["valid"]
            n = counts["normalizable"]
            inv = counts["invalid"]
            tot = v + n + inv
            grand_valid += v
            grand_norm += n
            grand_invalid += inv
            lines.append(f"{topic:<24} {v:>8} {n:>14} {inv:>9} {tot:>8}")

        lines.append("-" * 72)
        lines.append(
            f"{'TOTAL':<24} {grand_valid:>8} {grand_norm:>14} {grand_invalid:>9} "
            f"{grand_valid + grand_norm + grand_invalid:>8}"
        )

        if self.by_event_type:
            lines.append("")
            lines.append("Valid + Normalizable Events by Type:")
            for etype in sorted(self.by_event_type):
                lines.append(f"  {etype:<18} {self.by_event_type[etype]:>6}")

        if self.by_fault_label:
            lines.append("")
            lines.append("Injected Faults (Normalizable & Invalid):")
            for label, count in sorted(self.by_fault_label.items()):
                lines.append(f"  {label:<32} {count:>6}")

        if self.delivery_errors:
            lines.append(f"\nKafka delivery errors: {self.delivery_errors}")

        if extra_status:
            lines.append("")
            lines.append(extra_status)

        lines.append("=" * 72)
        return "\n".join(lines)


class BasePublisher:
    """Common interface for Kafka and dry-run publishers."""

    def __init__(self) -> None:
        self.stats = PublishStats()

    def publish_dict(
        self,
        topic: str,
        key: str,
        payload: dict[str, Any],
        category: str,
        canonical_event_type: str,
        fault_label: Optional[str] = None,
    ) -> None:
        raw_json = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
        self.publish_raw(
            topic=topic,
            key=key,
            raw_payload=raw_json,
            category=category,
            canonical_event_type=canonical_event_type,
            fault_label=fault_label,
        )

    def publish_raw(
        self,
        topic: str,
        key: str,
        raw_payload: str,
        category: str,
        canonical_event_type: Optional[str] = None,
        fault_label: Optional[str] = None,
    ) -> None:
        raise NotImplementedError

    def flush_and_close(self) -> None:
        pass


class DryRunPublisher(BasePublisher):
    """Prints generated (topic, key, payload) lines to stdout without Kafka."""

    def publish_raw(
        self,
        topic: str,
        key: str,
        raw_payload: str,
        category: str,
        canonical_event_type: Optional[str] = None,
        fault_label: Optional[str] = None,
    ) -> None:
        self.stats.record(topic, category, canonical_event_type, fault_label)
        tag = f"{category}:{fault_label}" if fault_label else category
        print(f"[{tag}] ({topic}, {key}) {raw_payload}", flush=True)


class KafkaEventPublisher(BasePublisher):
    """Publishes UTF-8 keyed JSON events to Kafka using kafka-python-ng."""

    def __init__(self, bootstrap_servers: str) -> None:
        super().__init__()
        from kafka import KafkaProducer  # Deferred so --dry-run works without kafka client

        servers = [s.strip() for s in bootstrap_servers.split(",") if s.strip()]
        self._producer = KafkaProducer(
            bootstrap_servers=servers,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: v.encode("utf-8"),
            acks="all",
            retries=3,
            linger_ms=10,
            request_timeout_ms=15000,
        )
        self._partition_counts: dict[str, Counter[int]] = defaultdict(Counter)

    def _on_error(self, exc: BaseException) -> None:
        self.stats.delivery_errors += 1
        print(f"[ERROR] Kafka delivery failed: {exc}", file=sys.stderr, flush=True)

    def _make_success_cb(self, topic: str):
        def _on_success(record_metadata: Any) -> None:
            self._partition_counts[topic][record_metadata.partition] += 1

        return _on_success

    def publish_raw(
        self,
        topic: str,
        key: str,
        raw_payload: str,
        category: str,
        canonical_event_type: Optional[str] = None,
        fault_label: Optional[str] = None,
    ) -> None:
        self.stats.record(topic, category, canonical_event_type, fault_label)
        future = self._producer.send(topic, key=key, value=raw_payload)
        future.add_callback(self._make_success_cb(topic))
        future.add_errback(self._on_error)

    def flush_and_close(self) -> None:
        self._producer.flush(timeout=15)
        self._producer.close(timeout=10)

    def format_partition_summary(self) -> str:
        if not self._partition_counts:
            return ""
        lines = ["Kafka Partition Distribution (broker-confirmed):"]
        for topic in (TOPIC_CLINIC_RAW, TOPIC_PHARMACY_RAW):
            parts = self._partition_counts.get(topic)
            if parts:
                dist = ", ".join(f"p{p}={parts[p]}" for p in sorted(parts))
                lines.append(f"  {topic:<24} {dist}")
        return "\n".join(lines)
