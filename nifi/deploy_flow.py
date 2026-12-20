#!/usr/bin/env python3
"""Programmatic & Idempotent Apache NiFi 2.10.0 Flow Deployer (Phase 3).

Creates (or cleanly recreates) the `Clinic-Pharmacy-ETL` Process Group on the
NiFi root canvas via NiFi 2.10.0's REST API, configures a shared
`Kafka3ConnectionService`, deploys both the Clinic and Pharmacy real-time ETL
branches (ConsumeKafka -> ExecuteGroovyScript -> PublishKafka, plus
PublishKafka DLQ topics and LogAttribute audit sinks), starts all components,
and exports the Flow Definition JSON to `nifi/flow/clinic_pharmacy_etl.json`.

Domain validation, normalization, schema-length enforcement, canonical key
enforcement, and `ingested_at` enrichment live in standalone Groovy scripts
under `nifi/scripts/`.

Uses Python standard library only (no external pip dependencies required).
"""

from __future__ import annotations

import argparse
import json
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Optional

DEFAULT_NIFI_URL = "https://localhost:8443"
DEFAULT_USERNAME = "admin"
DEFAULT_PASSWORD = "adminadmin123"
DEFAULT_KAFKA_BROKERS = "kafka:9092"
PROCESS_GROUP_NAME = "Clinic-Pharmacy-ETL"

SCRIPT_DIR = Path(__file__).resolve().parent
SCRIPTS_DIR = SCRIPT_DIR / "scripts"
DEFAULT_EXPORT_PATH = SCRIPT_DIR / "flow" / "clinic_pharmacy_etl.json"

# ---------------------------------------------------------------------------
# NiFi 2.10.0 Component Class Names (verified against /nifi-api/flow/*-types)
# ---------------------------------------------------------------------------
CS_KAFKA3 = "org.apache.nifi.kafka.service.Kafka3ConnectionService"
PROC_CONSUME_KAFKA = "org.apache.nifi.kafka.processors.ConsumeKafka"
PROC_PUBLISH_KAFKA = "org.apache.nifi.kafka.processors.PublishKafka"
PROC_GROOVY = "org.apache.nifi.processors.groovyx.ExecuteGroovyScript"
PROC_LOG_ATTR = "org.apache.nifi.processors.standard.LogAttribute"


def load_validation_groovy_script(domain: str) -> str:
    """Load the standalone Groovy ETL script for the given domain from `nifi/scripts/`.

    Each domain script (`validate_clinic.groovy`, `validate_pharmacy.groovy`) contains
    only its own reachable event-type rules and enforces:
      - Strict JSON object parsing and string whitespace trimming
      - UUID validation + lowercase normalization for `event_id`
      - Domain-scoped `event_type` allowlist + uppercase normalization
      - Strict ISO-8601 (with timezone) parsing + canonical UTC ms `event_time`
      - Per-event-type required identifier, type, enum, and optional default rules
      - PostgreSQL `VARCHAR(N)` max-length bounds matching `database/init/01_schema.sql`
      - Direct UTC ms `ingested_at` enrichment (overwriting any spoofed value)
      - Strict canonical Kafka partition key enforcement (`visit_id` / `room_id` / `prescription_id`)
      - Explicit routing of invalid records to `REL_FAILURE` with `validation.reason`
    """
    if domain not in ("clinic", "pharmacy"):
        raise ValueError(f"Unsupported domain: {domain!r}")

    script_path = SCRIPTS_DIR / f"validate_{domain}.groovy"
    if not script_path.is_file():
        raise FileNotFoundError(f"Missing NiFi Groovy validator script: {script_path}")
    return script_path.read_text(encoding="utf-8")


class NiFiClient:
    """Minimal zero-dependency REST client for Apache NiFi 2.10.0."""

    def __init__(self, base_url: str, username: str, password: str, timeout: int = 30) -> None:
        self.base_url = base_url.rstrip("/")
        self.username = username
        self.password = password
        self.timeout = timeout
        self._ssl_ctx = ssl._create_unverified_context()
        self._token: Optional[str] = None

    def authenticate(self) -> str:
        payload = urllib.parse.urlencode(
            {"username": self.username, "password": self.password}
        ).encode("utf-8")
        req = urllib.request.Request(
            f"{self.base_url}/nifi-api/access/token",
            data=payload,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            method="POST",
        )
        with urllib.request.urlopen(req, context=self._ssl_ctx, timeout=self.timeout) as resp:
            self._token = resp.read().decode("utf-8").strip()
        return self._token

    def request_raw(
        self,
        method: str,
        path: str,
        body: Optional[dict[str, Any]] = None,
    ) -> bytes:
        if not self._token:
            self.authenticate()
        headers = {"Authorization": f"Bearer {self._token}"}
        data: Optional[bytes] = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(body).encode("utf-8")
        req = urllib.request.Request(
            f"{self.base_url}{path}",
            data=data,
            headers=headers,
            method=method,
        )
        try:
            with urllib.request.urlopen(req, context=self._ssl_ctx, timeout=self.timeout) as resp:
                return resp.read()
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(
                f"NiFi API {method} {path} failed with HTTP {exc.code}: {err_body}"
            ) from exc

    def request_json(
        self,
        method: str,
        path: str,
        body: Optional[dict[str, Any]] = None,
    ) -> dict[str, Any]:
        raw = self.request_raw(method, path, body)
        return json.loads(raw.decode("utf-8")) if raw else {}

    def verify_available_types(self) -> None:
        ptypes = {
            p["type"]
            for p in self.request_json("GET", "/nifi-api/flow/processor-types").get(
                "processorTypes", []
            )
        }
        cstypes = {
            c["type"]
            for c in self.request_json("GET", "/nifi-api/flow/controller-service-types").get(
                "controllerServiceTypes", []
            )
        }
        required_procs = [
            PROC_CONSUME_KAFKA,
            PROC_PUBLISH_KAFKA,
            PROC_GROOVY,
            PROC_LOG_ATTR,
        ]
        missing_procs = [p for p in required_procs if p not in ptypes]
        if missing_procs:
            raise RuntimeError(f"Missing required NiFi 2.10.0 processor types: {missing_procs}")
        if CS_KAFKA3 not in cstypes:
            raise RuntimeError(f"Missing required Controller Service type: {CS_KAFKA3}")

    def get_root_pg_id(self) -> str:
        return self.request_json("GET", "/nifi-api/flow/process-groups/root")[
            "processGroupFlow"
        ]["id"]

    def find_process_groups_by_name(self, parent_id: str, name: str) -> list[dict[str, Any]]:
        flow = self.request_json("GET", f"/nifi-api/flow/process-groups/{parent_id}")[
            "processGroupFlow"
        ]["flow"]
        return [pg for pg in flow.get("processGroups", []) if pg["component"]["name"] == name]

    def stop_and_delete_process_group(self, pg_id: str) -> None:
        # 1. Stop all processors in the Process Group
        self.request_json(
            "PUT",
            f"/nifi-api/flow/process-groups/{pg_id}",
            {"id": pg_id, "state": "STOPPED"},
        )
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            flow = self.request_json("GET", f"/nifi-api/flow/process-groups/{pg_id}")[
                "processGroupFlow"
            ]["flow"]
            procs = flow.get("processors", [])
            busy = [
                p
                for p in procs
                if p["status"]["runStatus"] == "Running"
                or p["status"]["aggregateSnapshot"].get("activeThreadCount", 0) > 0
            ]
            if not busy:
                break
            time.sleep(0.5)

        # 2. Empty all queued FlowFiles inside the Process Group
        drop_req = self.request_json(
            "POST", f"/nifi-api/process-groups/{pg_id}/empty-all-connections-requests"
        )
        drop_id = drop_req["dropRequest"]["id"]
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            status = self.request_json(
                "GET",
                f"/nifi-api/process-groups/{pg_id}/empty-all-connections-requests/{drop_id}",
            )
            if status["dropRequest"].get("finished"):
                break
            time.sleep(0.3)
        try:
            self.request_json(
                "DELETE",
                f"/nifi-api/process-groups/{pg_id}/empty-all-connections-requests/{drop_id}",
            )
        except RuntimeError:
            pass

        # 3. Disable all Controller Services inside the Process Group
        self.request_json(
            "PUT",
            f"/nifi-api/flow/process-groups/{pg_id}/controller-services",
            {"id": pg_id, "state": "DISABLED"},
        )
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            services = self.request_json(
                "GET", f"/nifi-api/flow/process-groups/{pg_id}/controller-services"
            ).get("controllerServices", [])
            active = [
                s for s in services if s["component"].get("state") not in ("DISABLED",)
            ]
            if not active:
                break
            time.sleep(0.5)

        # 4. Delete the Process Group
        pg = self.request_json("GET", f"/nifi-api/process-groups/{pg_id}")
        version = pg["revision"]["version"]
        self.request_json("DELETE", f"/nifi-api/process-groups/{pg_id}?version={version}")

    def create_process_group(
        self,
        parent_id: str,
        name: str,
        x: float,
        y: float,
        comments: str = "",
    ) -> dict[str, Any]:
        return self.request_json(
            "POST",
            f"/nifi-api/process-groups/{parent_id}/process-groups",
            {
                "revision": {"version": 0},
                "component": {
                    "name": name,
                    "comments": comments,
                    "position": {"x": x, "y": y},
                },
            },
        )

    def create_controller_service(
        self,
        pg_id: str,
        cs_type: str,
        name: str,
        properties: dict[str, Any],
        comments: str = "",
    ) -> dict[str, Any]:
        return self.request_json(
            "POST",
            f"/nifi-api/process-groups/{pg_id}/controller-services",
            {
                "revision": {"version": 0},
                "component": {
                    "type": cs_type,
                    "name": name,
                    "comments": comments,
                    "properties": properties,
                },
            },
        )

    def create_processor(
        self,
        pg_id: str,
        proc_type: str,
        name: str,
        x: float,
        y: float,
        properties: dict[str, Any],
        auto_terminated: Optional[list[str]] = None,
        comments: str = "",
        scheduling_period: str = "0 sec",
        bulletin_level: str = "WARN",
    ) -> dict[str, Any]:
        return self.request_json(
            "POST",
            f"/nifi-api/process-groups/{pg_id}/processors",
            {
                "revision": {"version": 0},
                "component": {
                    "type": proc_type,
                    "name": name,
                    "position": {"x": x, "y": y},
                    "config": {
                        "properties": properties,
                        "autoTerminatedRelationships": auto_terminated or [],
                        "schedulingPeriod": scheduling_period,
                        "bulletinLevel": bulletin_level,
                        "comments": comments,
                    },
                },
            },
        )

    def create_connection(
        self,
        pg_id: str,
        source_id: str,
        dest_id: str,
        relationships: list[str],
        name: str = "",
        bends: Optional[list[dict[str, float]]] = None,
    ) -> dict[str, Any]:
        component: dict[str, Any] = {
            "name": name,
            "source": {
                "id": source_id,
                "groupId": pg_id,
                "type": "PROCESSOR",
            },
            "destination": {
                "id": dest_id,
                "groupId": pg_id,
                "type": "PROCESSOR",
            },
            "selectedRelationships": relationships,
            "backPressureDataSizeThreshold": "1 GB",
            "backPressureObjectThreshold": 10000,
        }
        if bends:
            component["bends"] = bends
        return self.request_json(
            "POST",
            f"/nifi-api/process-groups/{pg_id}/connections",
            {"revision": {"version": 0}, "component": component},
        )

    def create_label(
        self,
        pg_id: str,
        label_text: str,
        x: float,
        y: float,
        width: float,
        height: float,
        bg_color: str = "#e8f1fb",
        font_size: str = "16px",
    ) -> dict[str, Any]:
        return self.request_json(
            "POST",
            f"/nifi-api/process-groups/{pg_id}/labels",
            {
                "revision": {"version": 0},
                "component": {
                    "label": label_text,
                    "position": {"x": x, "y": y},
                    "width": width,
                    "height": height,
                    "style": {
                        "background-color": bg_color,
                        "font-size": font_size,
                    },
                },
            },
        )

    def enable_controller_services(self, pg_id: str) -> None:
        self.request_json(
            "PUT",
            f"/nifi-api/flow/process-groups/{pg_id}/controller-services",
            {"id": pg_id, "state": "ENABLED"},
        )
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            services = self.request_json(
                "GET", f"/nifi-api/flow/process-groups/{pg_id}/controller-services"
            ).get("controllerServices", [])
            not_ready = [
                s
                for s in services
                if s["component"].get("state") != "ENABLED"
                or s["component"].get("validationStatus") != "VALID"
            ]
            if not not_ready:
                return
            time.sleep(0.5)
        services = self.request_json(
            "GET", f"/nifi-api/flow/process-groups/{pg_id}/controller-services"
        ).get("controllerServices", [])
        details = [
            (s["component"]["name"], s["component"].get("state"), s["component"].get("validationErrors"))
            for s in services
        ]
        raise RuntimeError(f"Controller services failed to enable cleanly: {details}")

    def wait_processors_valid(self, pg_id: str) -> None:
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            procs = self.request_json("GET", f"/nifi-api/flow/process-groups/{pg_id}")[
                "processGroupFlow"
            ]["flow"].get("processors", [])
            invalid = [
                p for p in procs if p["component"].get("validationStatus") != "VALID"
            ]
            if not invalid:
                return
            time.sleep(0.5)
        procs = self.request_json("GET", f"/nifi-api/flow/process-groups/{pg_id}")[
            "processGroupFlow"
        ]["flow"].get("processors", [])
        errors = [
            (p["component"]["name"], p["component"].get("validationStatus"), p["component"].get("validationErrors"))
            for p in procs
            if p["component"].get("validationStatus") != "VALID"
        ]
        raise RuntimeError(f"Processors failed validation: {errors}")

    def start_process_group(self, pg_id: str) -> None:
        self.request_json(
            "PUT",
            f"/nifi-api/flow/process-groups/{pg_id}",
            {"id": pg_id, "state": "RUNNING"},
        )

    def download_flow_definition(self, pg_id: str) -> dict[str, Any]:
        raw = self.request_raw("GET", f"/nifi-api/process-groups/{pg_id}/download")
        return json.loads(raw.decode("utf-8"))


def build_branch(
    client: NiFiClient,
    pg_id: str,
    kafka_cs_id: str,
    *,
    domain: str,
    title_label: str,
    label_color: str,
    raw_topic: str,
    clean_topic: str,
    dlq_topic: str,
    consumer_group: str,
    y_offset: float,
) -> dict[str, str]:
    """Build one complete domain ETL pipeline branch inside the Process Group."""
    cap = domain.capitalize()

    # Visual banner label for the university defense UI presentation
    client.create_label(
        pg_id,
        label_text=title_label,
        x=80,
        y=y_offset,
        width=1320,
        height=48,
        bg_color=label_color,
        font_size="16px",
    )

    main_y = y_offset + 80
    dlq_y = y_offset + 300

    # 1. ConsumeKafka (FLOW_FILE strategy, UTF-8 kafka.key attribute, earliest offset)
    consume = client.create_processor(
        pg_id,
        PROC_CONSUME_KAFKA,
        name=f"Consume {cap} Raw",
        x=80,
        y=main_y,
        properties={
            "Kafka Connection Service": kafka_cs_id,
            "Group ID": consumer_group,
            "Topic Format": "names",
            "Topics": raw_topic,
            "auto.offset.reset": "earliest",
            "Commit Offsets": "true",
            "Max Uncommitted Time": "100 millis",
            "Processing Strategy": "FLOW_FILE",
            "Output Strategy": "USE_VALUE",
            "Key Attribute Encoding": "utf-8",
            "Key Format": "byte-array",
            "Separate By Key": "false",
        },
        comments=(
            f"Consumes raw {cap} events from Kafka topic '{raw_topic}' "
            f"(group '{consumer_group}', auto.offset.reset=earliest) using "
            "FLOW_FILE strategy so each message is processed individually."
        ),
    )

    # 2. ExecuteGroovyScript (Schema & Length Validation, Normalization, Enrichment & Key Enforcement)
    validate = client.create_processor(
        pg_id,
        PROC_GROOVY,
        name=f"Validate, Normalize & Enrich {cap}",
        x=560,
        y=main_y,
        properties={
            "Script Body": load_validation_groovy_script(domain),
            "Failure Strategy": "transfer to failure",
        },
        comments=(
            f"Enforces database/events.md Section 5 and 01_schema.sql VARCHAR bounds for {cap}: "
            "validates JSON, UUID event_id, ISO-8601 event_time (-> UTC millis), domain event_type, "
            "required IDs/enums/item_count, and max string lengths; trims strings, normalizes case, "
            "applies defaults, stamps canonical UTC ms ingested_at, and enforces canonical kafka.key. "
            "Routes invalid records to failure."
        ),
    )

    # 3. PublishKafka (Clean topic, publishing with enforced canonical `${kafka.key}`)
    publish = client.create_processor(
        pg_id,
        PROC_PUBLISH_KAFKA,
        name=f"Publish {cap} Clean",
        x=1040,
        y=main_y,
        properties={
            "Kafka Connection Service": kafka_cs_id,
            "Topic Name": clean_topic,
            "Failure Strategy": "Route to Failure",
            "acks": "all",
            "Transactions Enabled": "false",
            "Publish Strategy": "USE_VALUE",
            "Kafka Key": "${kafka.key}",
            "Kafka Key Attribute Encoding": "utf-8",
            "Record Metadata Strategy": "FROM_PROPERTIES",
        },
        auto_terminated=["success"],
        comments=(
            f"Publishes validated, normalized, and enriched {cap} events to "
            f"'{clean_topic}', using the strictly enforced canonical entity partition key `${{kafka.key}}`."
        ),
    )

    # 4. Dead-Letter Queue Publisher (PublishKafka to *-dlq topic with validation headers)
    publish_dlq = client.create_processor(
        pg_id,
        PROC_PUBLISH_KAFKA,
        name=f"Publish {cap} DLQ",
        x=560,
        y=dlq_y,
        properties={
            "Kafka Connection Service": kafka_cs_id,
            "Topic Name": dlq_topic,
            "Failure Strategy": "Route to Failure",
            "acks": "all",
            "Transactions Enabled": "false",
            "Publish Strategy": "USE_VALUE",
            "Kafka Key": "${kafka.key}",
            "Kafka Key Attribute Encoding": "utf-8",
            "Record Metadata Strategy": "FROM_PROPERTIES",
            "FlowFile Attribute Header Pattern": (
                "event\\.domain|event_id|validation\\.(status|reason)|"
                "kafka\\.(topic|partition|offset)"
            ),
        },
        comments=(
            f"Publishes rejected/invalid {cap} events to Kafka DLQ topic '{dlq_topic}' "
            "with diagnostic validation.reason, event_id, and source Kafka metadata headers."
        ),
    )

    # 5. Dead-Letter Audit Log Sink (LogAttribute at WARN level, metadata-only to avoid log bloat)
    dead_letter = client.create_processor(
        pg_id,
        PROC_LOG_ATTR,
        name=f"{cap} Dead-Letter",
        x=1040,
        y=dlq_y,
        properties={
            "Log Level": "warn",
            "Log Payload": "false",
            "Attributes to Log": (
                "event.domain,event_id,validation.status,validation.reason,"
                "kafka.topic,kafka.partition,kafka.offset,kafka.key"
            ),
            "Log FlowFile Properties": "true",
            "Output Format": "Single Line",
            "Log Prefix": f"[{cap.upper()}-DEAD-LETTER]",
            "Character Set": "UTF-8",
        },
        auto_terminated=["success"],
        bulletin_level="ERROR",
        comments=(
            f"Audit log sink for quarantined {cap} events routed to '{dlq_topic}'. "
            "Logs validation.reason, event_id, Kafka coordinates, and key at WARN level "
            "(without full payloads, which are persisted in Kafka DLQ) and cleanly terminates FlowFiles."
        ),
    )

    # Connections: Main happy path (single-pass Groovy -> Publish Clean)
    client.create_connection(
        pg_id,
        consume["id"],
        validate["id"],
        relationships=["success"],
        name=f"{cap} Raw Events",
    )
    client.create_connection(
        pg_id,
        validate["id"],
        publish["id"],
        relationships=["success"],
        name=f"Validated & Enriched {cap}",
    )

    # Connections: Dead-letter quarantine -> Kafka DLQ -> Audit Log
    client.create_connection(
        pg_id,
        validate["id"],
        publish_dlq["id"],
        relationships=["failure"],
        name=f"Invalid {cap} (To DLQ)",
    )
    client.create_connection(
        pg_id,
        publish_dlq["id"],
        dead_letter["id"],
        relationships=["success"],
        name=f"{cap} DLQ Published",
    )
    client.create_connection(
        pg_id,
        publish_dlq["id"],
        dead_letter["id"],
        relationships=["failure"],
        name=f"{cap} DLQ Publish Failure",
        bends=[{"x": 960, "y": dlq_y + 115}],
    )
    client.create_connection(
        pg_id,
        publish["id"],
        dead_letter["id"],
        relationships=["failure"],
        name=f"{cap} Clean Publish Failure",
    )

    return {
        "consume": consume["id"],
        "validate": validate["id"],
        "publish": publish["id"],
        "publish_dlq": publish_dlq["id"],
        "dead_letter": dead_letter["id"],
    }


def deploy_flow(
    nifi_url: str,
    username: str,
    password: str,
    kafka_brokers: str,
    export_path: Path,
    start_flow: bool = True,
) -> dict[str, Any]:
    client = NiFiClient(nifi_url, username, password)
    client.authenticate()
    client.verify_available_types()

    root_id = client.get_root_pg_id()
    existing = client.find_process_groups_by_name(root_id, PROCESS_GROUP_NAME)
    for old_pg in existing:
        print(f"Removing existing Process Group '{PROCESS_GROUP_NAME}' ({old_pg['id']})...")
        client.stop_and_delete_process_group(old_pg["id"])

    pg = client.create_process_group(
        root_id,
        name=PROCESS_GROUP_NAME,
        x=200,
        y=160,
        comments=(
            "Project 17 (Real-time Outpatient Clinic & Pharmacy Queue) — Phase 3 "
            "Apache NiFi 2.10.0 Real-Time ETL Pipeline: validates, normalizes, and "
            "enriches clinic-events-raw and pharmacy-events-raw into *-clean topics."
        ),
    )
    pg_id = pg["id"]
    print(f"Created Process Group '{PROCESS_GROUP_NAME}' (id={pg_id})")

    kafka_cs = client.create_controller_service(
        pg_id,
        CS_KAFKA3,
        name="Kafka3-Clinic-Pharmacy-Broker",
        properties={
            "bootstrap.servers": kafka_brokers,
            "security.protocol": "PLAINTEXT",
            "isolation.level": "read_committed",
            "max.poll.records": "10000",
            "ack.wait.time": "5 sec",
        },
        comments=f"Shared Kafka 3.x connection service for internal broker {kafka_brokers}.",
    )
    kafka_cs_id = kafka_cs["id"]
    print(f"Created Controller Service 'Kafka3-Clinic-Pharmacy-Broker' (id={kafka_cs_id})")

    clinic_ids = build_branch(
        client,
        pg_id,
        kafka_cs_id,
        domain="clinic",
        title_label=(
            "CLINIC REAL-TIME ETL BRANCH   |   "
            "clinic-events-raw  ->  Validate, Normalize & Enrich  ->  clinic-events-clean  (DLQ: clinic-events-dlq)"
        ),
        label_color="#dceeff",
        raw_topic="clinic-events-raw",
        clean_topic="clinic-events-clean",
        dlq_topic="clinic-events-dlq",
        consumer_group="nifi-clinic-etl",
        y_offset=40,
    )

    pharmacy_ids = build_branch(
        client,
        pg_id,
        kafka_cs_id,
        domain="pharmacy",
        title_label=(
            "PHARMACY REAL-TIME ETL BRANCH   |   "
            "pharmacy-events-raw  ->  Validate, Normalize & Enrich  ->  pharmacy-events-clean  (DLQ: pharmacy-events-dlq)"
        ),
        label_color="#dcf7e8",
        raw_topic="pharmacy-events-raw",
        clean_topic="pharmacy-events-clean",
        dlq_topic="pharmacy-events-dlq",
        consumer_group="nifi-pharmacy-etl",
        y_offset=560,
    )

    print("Enabling Kafka3ConnectionService...")
    client.enable_controller_services(pg_id)

    print("Validating all processors...")
    client.wait_processors_valid(pg_id)

    if start_flow:
        print(f"Starting all processors in '{PROCESS_GROUP_NAME}'...")
        client.start_process_group(pg_id)

    # Export Flow Definition JSON via NiFi 2.10.0 REST API
    flow_def = client.download_flow_definition(pg_id)
    export_path.parent.mkdir(parents=True, exist_ok=True)
    export_path.write_text(json.dumps(flow_def, indent=2) + "\n", encoding="utf-8")
    print(f"Exported Flow Definition JSON -> {export_path}")

    return {
        "process_group_id": pg_id,
        "kafka_connection_service_id": kafka_cs_id,
        "clinic": clinic_ids,
        "pharmacy": pharmacy_ids,
        "export_path": str(export_path),
    }


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Deploy the Project 17 Clinic & Pharmacy ETL flow to Apache NiFi 2.10.0",
    )
    parser.add_argument("--nifi-url", default=DEFAULT_NIFI_URL, help=f"NiFi base URL (default: {DEFAULT_NIFI_URL})")
    parser.add_argument("--username", default=DEFAULT_USERNAME, help="NiFi username (default: admin)")
    parser.add_argument("--password", default=DEFAULT_PASSWORD, help="NiFi password")
    parser.add_argument(
        "--kafka-brokers",
        default=DEFAULT_KAFKA_BROKERS,
        help=f"Internal Kafka bootstrap servers (default: {DEFAULT_KAFKA_BROKERS})",
    )
    parser.add_argument(
        "--export-path",
        type=Path,
        default=DEFAULT_EXPORT_PATH,
        help=f"Output path for Flow Definition JSON (default: {DEFAULT_EXPORT_PATH})",
    )
    parser.add_argument(
        "--no-start",
        action="store_true",
        help="Deploy and enable services without starting processors",
    )
    return parser.parse_args(argv)


def main(argv: Optional[list[str]] = None) -> int:
    args = parse_args(argv)
    try:
        result = deploy_flow(
            nifi_url=args.nifi_url,
            username=args.username,
            password=args.password,
            kafka_brokers=args.kafka_brokers,
            export_path=args.export_path,
            start_flow=not args.no_start,
        )
    except Exception as exc:
        print(f"[ERROR] NiFi deployment failed: {exc}", file=sys.stderr)
        return 1

    print("\nDeployment succeeded:")
    print(json.dumps(result, indent=2))
    print(f"\nView in NiFi UI: {args.nifi_url.rstrip('/')}/nifi/")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
