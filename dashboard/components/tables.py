"""Escaped clinical HTML table renderers for queues, alerts, and event logs."""

from __future__ import annotations

import html

import pandas as pd
import streamlit as st

from components.formatting import (
    _esc,
    _is_missing,
    badge_html,
    event_type_badge,
    fmt_seconds,
    fmt_utc_time,
    format_alert_metric,
    human_alert_type,
    priority_badge,
    status_badge,
)


def render_active_alerts_table(active_df: pd.DataFrame) -> None:
    """Render clean filterable Active SLA Alerts table."""
    if active_df.empty:
        st.markdown(
            '<div class="ehr-empty"><strong>No Active SLA Escalations</strong>'
            'All queues and patient wait times matching the selected filters are operating within SLA thresholds.</div>',
            unsafe_allow_html=True,
        )
        return

    rows_html: list[str] = []
    for row in active_df.itertuples(index=False):
        atype = str(row.alert_type or "")
        actual_txt = html.escape(format_alert_metric(atype, float(row.actual_value)))
        thresh_txt = html.escape(format_alert_metric(atype, float(row.threshold_value)))
        scope = (
            _esc(row.department)
            if not _is_missing(row.department)
            else _esc(getattr(row, "counter_id", None))
        )
        sev = str(row.severity or "WARNING").upper()
        val_cls = "timer-critical" if sev == "CRITICAL" else "timer-warning"
        trig = html.escape(fmt_utc_time(row.triggered_at))
        dur = html.escape(fmt_seconds(row.duration_seconds, decimals=0))

        rows_html.append(
            "<tr>"
            f"<td>{status_badge(sev)}</td>"
            f'<td>{badge_html(str(row.source_domain or ""), "active" if row.source_domain == "CLINIC" else "neutral")}</td>'
            f"<td>{html.escape(human_alert_type(atype))}</td>"
            f'<td class="mono id-link">{_esc(row.entity_id)}</td>'
            f"<td>{scope}</td>"
            f'<td class="tabular"><span class="{val_cls}">{actual_txt}</span> <span class="muted-cell">/ {thresh_txt}</span></td>'
            f'<td class="tabular muted-cell">{dur}</td>'
            f'<td class="mono muted-cell">{trig} UTC</td>'
            "</tr>"
        )

    st.markdown(
        '<div class="ehr-table-wrap">'
        '<table class="ehr-table">'
        "<thead><tr>"
        "<th>Severity</th><th>Domain</th><th>Alert Type</th><th>Entity</th>"
        "<th>Department / Counter</th><th>Elapsed vs SLA</th><th>Active Duration</th><th>Triggered</th>"
        "</tr></thead>"
        f'<tbody>{"".join(rows_html)}</tbody>'
        "</table></div>",
        unsafe_allow_html=True,
    )


def render_resolved_alerts_table(resolved_df: pd.DataFrame) -> None:
    """Render Auto-Resolved Alerts lifecycle audit table."""
    if resolved_df.empty:
        st.markdown(
            '<div class="ehr-empty"><strong>No Auto-Resolved Alerts Recorded Yet</strong>'
            'When a delayed visit starts consultation or a queue surge drains, Spark automatically resolves the alert with lifecycle timing.</div>',
            unsafe_allow_html=True,
        )
        return

    rows_html: list[str] = []
    for row in resolved_df.itertuples(index=False):
        atype = str(row.alert_type or "")
        actual_txt = html.escape(format_alert_metric(atype, float(row.actual_value)))
        thresh_txt = html.escape(format_alert_metric(atype, float(row.threshold_value)))
        trig = html.escape(fmt_utc_time(row.triggered_at))
        res = html.escape(fmt_utc_time(row.resolved_at))
        dur = fmt_seconds(row.duration_seconds, decimals=1)
        scope = (
            _esc(row.department)
            if not _is_missing(row.department)
            else _esc(getattr(row, "counter_id", None))
        )

        rows_html.append(
            "<tr>"
            f'<td>{status_badge("RESOLVED")}</td>'
            f"<td>{status_badge(row.severity)}</td>"
            f'<td class="mono id-link">{_esc(row.entity_id)}</td>'
            f"<td>{scope}</td>"
            f"<td>{html.escape(human_alert_type(atype))}</td>"
            f'<td class="tabular">{actual_txt} <span class="muted-cell">/ {thresh_txt}</span></td>'
            f'<td class="mono muted-cell">{trig} &rarr; {res} UTC</td>'
            f'<td class="tabular">{badge_html(dur, "healthy")}</td>'
            "</tr>"
        )

    st.markdown(
        '<div class="ehr-table-wrap" style="max-height:320px;">'
        '<table class="ehr-table">'
        "<thead><tr>"
        "<th>State</th><th>Peak Sev</th><th>Entity</th><th>Department / Counter</th>"
        "<th>Alert Type</th><th>Peak vs SLA</th><th>Lifecycle (UTC)</th><th>Resolution Duration</th>"
        "</tr></thead>"
        f'<tbody>{"".join(rows_html)}</tbody>'
        "</table></div>",
        unsafe_allow_html=True,
    )


def render_clinic_queue_table(
    queue_df: pd.DataFrame,
    wait_sla_seconds: float,
) -> None:
    if queue_df.empty:
        st.markdown(
            '<div class="ehr-empty"><strong>Clinic Queue Clear</strong>'
            'No patients match the selected queue filters.</div>',
            unsafe_allow_html=True,
        )
        return

    rows_html: list[str] = []
    for row in queue_df.itertuples(index=False):
        elapsed = row.elapsed_wait_seconds
        st_code = str(row.status or "WAITING").upper()
        is_stale = bool(getattr(row, "is_stale_consult", False))

        if not _is_missing(elapsed) and st_code == "WAITING":
            val = float(elapsed)
            if val >= wait_sla_seconds * 2.0:
                t_cls = "timer-critical"
            elif val >= wait_sla_seconds:
                t_cls = "timer-warning"
            else:
                t_cls = "timer-ok"
        else:
            t_cls = "timer-ok"

        room_doc = (
            f'<span class="mono">{_esc(row.room_id)}</span> <span class="muted-cell">({_esc(row.doctor_id)})</span>'
            if not _is_missing(row.room_id)
            else '<span class="muted-cell">Unassigned</span>'
        )
        status_cell = status_badge(st_code)
        if is_stale:
            status_cell += f' {badge_html("STALE", "neutral")}'

        wait_label = html.escape(fmt_seconds(elapsed))
        if st_code == "IN_CONSULT" and not _is_missing(elapsed):
            wait_label = f'{wait_label} <span class="muted-cell">(prior)</span>'

        rows_html.append(
            "<tr>"
            f'<td class="mono id-link">{_esc(row.visit_id)}</td>'
            f'<td class="mono">{_esc(row.patient_id)}</td>'
            f"<td>{_esc(row.department)}</td>"
            f"<td>{priority_badge(row.priority)}</td>"
            f"<td>{status_cell}</td>"
            f"<td>{room_doc}</td>"
            f'<td class="mono muted-cell">{html.escape(fmt_utc_time(row.check_in_time))} UTC</td>'
            f'<td class="{t_cls}">{wait_label}</td>'
            "</tr>"
        )

    st.markdown(
        '<div class="ehr-table-wrap">'
        '<table class="ehr-table">'
        "<thead><tr>"
        "<th>Visit ID</th><th>Patient ID</th><th>Department</th><th>Priority</th>"
        "<th>Status</th><th>Room / Doctor</th><th>Check-In</th><th>Elapsed Wait</th>"
        "</tr></thead>"
        f'<tbody>{"".join(rows_html)}</tbody>'
        "</table></div>",
        unsafe_allow_html=True,
    )


def render_pharmacy_queue_table(
    queue_df: pd.DataFrame,
    wait_sla_seconds: float,
) -> None:
    if queue_df.empty:
        st.markdown(
            '<div class="ehr-empty"><strong>Pharmacy Queue Clear</strong>'
            'No prescriptions match the selected queue filters.</div>',
            unsafe_allow_html=True,
        )
        return

    rows_html: list[str] = []
    for row in queue_df.itertuples(index=False):
        elapsed = row.elapsed_wait_seconds
        if not _is_missing(elapsed):
            val = float(elapsed)
            if val >= wait_sla_seconds * 2.0:
                t_cls = "timer-critical"
            elif val >= wait_sla_seconds:
                t_cls = "timer-warning"
            else:
                t_cls = "timer-ok"
        else:
            t_cls = "timer-ok"

        items_txt = f"{int(row.item_count)}" if not _is_missing(row.item_count) else "—"
        rows_html.append(
            "<tr>"
            f'<td class="mono id-link">{_esc(row.prescription_id)}</td>'
            f'<td class="mono">{_esc(row.patient_id)}</td>'
            f'<td class="mono">{_esc(row.counter_id)}</td>'
            f"<td>{_esc(row.department)}</td>"
            f"<td>{priority_badge(row.priority)}</td>"
            f'<td class="tabular">{items_txt}</td>'
            f"<td>{status_badge(row.status)}</td>"
            f'<td class="mono muted-cell">{html.escape(fmt_utc_time(row.rx_received_time))} UTC</td>'
            f'<td class="{t_cls}">{html.escape(fmt_seconds(elapsed))}</td>'
            "</tr>"
        )

    st.markdown(
        '<div class="ehr-table-wrap">'
        '<table class="ehr-table">'
        "<thead><tr>"
        "<th>Prescription ID</th><th>Patient ID</th><th>Counter</th><th>Department</th>"
        "<th>Priority</th><th>Items</th><th>Status</th><th>Rx Received</th><th>Elapsed Wait</th>"
        "</tr></thead>"
        f'<tbody>{"".join(rows_html)}</tbody>'
        "</table></div>",
        unsafe_allow_html=True,
    )


def render_clinic_events_table(events_df: pd.DataFrame) -> None:
    if events_df.empty:
        st.markdown(
            '<div class="ehr-empty"><strong>No Clinic Events Persisted Yet</strong>'
            'Waiting for cleaned events from <code>clinic-events-clean</code>.</div>',
            unsafe_allow_html=True,
        )
        return

    rows_html: list[str] = []
    for row in events_df.itertuples(index=False):
        entity = _esc(row.visit_id) if not _is_missing(row.visit_id) else _esc(row.room_id)
        if not _is_missing(row.status):
            detail = status_badge(row.status)
        elif not _is_missing(row.priority):
            detail = priority_badge(row.priority)
        elif not _is_missing(row.outcome):
            detail = badge_html(str(row.outcome), "healthy")
        else:
            detail = '<span class="muted-cell">—</span>'

        rows_html.append(
            "<tr>"
            f'<td class="mono muted-cell">{html.escape(fmt_utc_time(row.event_time))}</td>'
            f"<td>{event_type_badge(row.event_type)}</td>"
            f"<td>{_esc(row.department)}</td>"
            f'<td class="mono id-link">{entity}</td>'
            f"<td>{detail}</td>"
            f'<td class="mono muted-cell">{html.escape(fmt_utc_time(row.ingested_at))}</td>'
            "</tr>"
        )

    st.markdown(
        '<div class="ehr-table-wrap" style="max-height:500px;">'
        '<table class="ehr-table">'
        "<thead><tr>"
        "<th>Event (UTC)</th><th>Type</th><th>Department</th><th>Visit / Room</th><th>State / Priority</th><th>Ingested</th>"
        "</tr></thead>"
        f'<tbody>{"".join(rows_html)}</tbody>'
        "</table></div>",
        unsafe_allow_html=True,
    )


def render_pharmacy_events_table(events_df: pd.DataFrame) -> None:
    if events_df.empty:
        st.markdown(
            '<div class="ehr-empty"><strong>No Pharmacy Events Persisted Yet</strong>'
            'Waiting for cleaned events from <code>pharmacy-events-clean</code>.</div>',
            unsafe_allow_html=True,
        )
        return

    rows_html: list[str] = []
    for row in events_df.itertuples(index=False):
        if not _is_missing(row.priority):
            extra = priority_badge(row.priority)
        elif not _is_missing(row.item_count):
            extra = badge_html(f"{int(row.item_count)} items", "neutral")
        else:
            extra = f'<span class="mono muted-cell">{_esc(row.pharmacist_id)}</span>'

        rows_html.append(
            "<tr>"
            f'<td class="mono muted-cell">{html.escape(fmt_utc_time(row.event_time))}</td>'
            f"<td>{event_type_badge(row.event_type)}</td>"
            f'<td class="mono">{_esc(row.counter_id)}</td>'
            f'<td class="mono id-link">{_esc(row.prescription_id)}</td>'
            f"<td>{extra}</td>"
            f'<td class="mono muted-cell">{html.escape(fmt_utc_time(row.ingested_at))}</td>'
            "</tr>"
        )

    st.markdown(
        '<div class="ehr-table-wrap" style="max-height:500px;">'
        '<table class="ehr-table">'
        "<thead><tr>"
        "<th>Event (UTC)</th><th>Type</th><th>Counter</th><th>Prescription</th><th>Context</th><th>Ingested</th>"
        "</tr></thead>"
        f'<tbody>{"".join(rows_html)}</tbody>'
        "</table></div>",
        unsafe_allow_html=True,
    )
