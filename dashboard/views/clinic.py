"""Tab 2: Clinic Queue & Wait Times view."""

from __future__ import annotations

from typing import Any, Optional

import streamlit as st

import db
from components.charts import (
    build_clinic_consult_timeseries,
    build_clinic_wait_timeseries,
)
from components.formatting import badge_html, fmt_seconds, render_panel_header
from components.tables import render_clinic_queue_table
from components.theme import render_plotly


def render(
    *,
    dept_filter: Optional[str],
    counter_filter: Optional[str],
    thresholds: db.AlertThresholds,
    kpis: dict[str, Any],
) -> None:
    del counter_filter
    clinic_ts_df = db.get_clinic_metrics_timeseries(
        department=dept_filter, limit_windows=45
    )
    c_col1, c_col2 = st.columns(2, gap="medium")

    with c_col1:
        with st.container(border=True):
            c_1m_wait = fmt_seconds(kpis.get("avg_clinic_wait_seconds"))
            render_panel_header(
                "Clinic Avg Wait Time (1-Min Completed Window)",
                f"Visit-weighted transition wait by department (Latest 1m Avg: {c_1m_wait} · SLA: {thresholds.clinic_wait_alert_seconds:.0f}s)",
            )
            wait_fig = build_clinic_wait_timeseries(
                clinic_ts_df,
                wait_sla_seconds=thresholds.clinic_wait_alert_seconds,
            )
            if wait_fig is not None:
                render_plotly(wait_fig, key="clinic_wait_ts_chart")
            else:
                st.markdown(
                    '<div class="ehr-empty"><strong>Awaiting Windowed Clinic Wait Data</strong>'
                    'Completed wait averages populate once patients move from CHECK_IN to CONSULT_START.</div>',
                    unsafe_allow_html=True,
                )

    with c_col2:
        with st.container(border=True):
            c_1m_cons = fmt_seconds(kpis.get("avg_consult_seconds"))
            render_panel_header(
                "Avg Consultation Duration (1-Min Completed Window)",
                f"Completed consult duration by department (Latest 1m Avg: {c_1m_cons} · {int(kpis['window_completed_consults'])} done)",
            )
            consult_fig = build_clinic_consult_timeseries(clinic_ts_df)
            if consult_fig is not None:
                render_plotly(consult_fig, key="clinic_consult_ts_chart")
            else:
                st.markdown(
                    '<div class="ehr-empty"><strong>Awaiting Completed Consultations</strong>'
                    'Consultation duration trends populate once CONSULT_END events arrive.</div>',
                    unsafe_allow_html=True,
                )

    c_wait_badge = badge_html(f"{int(kpis['clinic_waiting_count'])} Waiting", "warning")
    c_room_badge = badge_html(f"{int(kpis['rooms_occupied'])} Rooms Occupied", "active")
    st.markdown(
        '<div class="ehr-sec-header">'
        '<div class="ehr-sec-title">Active Clinic Queue (WAITING &amp; IN_CONSULT)</div>'
        '<div class="ehr-sec-meta">'
        f'{c_wait_badge}{c_room_badge}'
        '<span>Live elapsed wait calculated directly from active WAITING check-in timestamps</span>'
        '</div>'
        '</div>',
        unsafe_allow_html=True,
    )

    stale_cnt = int(kpis.get("stale_in_consult_count", 0))
    if stale_cnt > 0:
        st.markdown(
            f'<div class="ehr-note">'
            f'<strong>Room Alignment Notice:</strong> {int(kpis["rooms_occupied"])} of {int(kpis["rooms_total"])} '
            f'rooms are currently occupied in <code>room_status</code>, while <code>active_clinic_queue</code> holds '
            f'{int(kpis["clinic_in_consult_count"])} <code>IN_CONSULT</code> rows ({stale_cnt} unclosed rows from an interrupted simulator run are tagged <strong>STALE</strong> below).'
            '</div>',
            unsafe_allow_html=True,
        )

    cq_f1, cq_f2, _cq_spacer = st.columns([1.2, 1.2, 2.6], gap="small")
    with cq_f1:
        clinic_status_sel = st.selectbox(
            "Queue Status",
            options=["All Active", "WAITING", "IN_CONSULT"],
            index=0,
            key="clinic_queue_status_filter",
        )
    with cq_f2:
        clinic_prio_sel = st.selectbox(
            "Triage Priority",
            options=["All Priorities", "CRITICAL", "URGENT", "NORMAL"],
            index=0,
            key="clinic_queue_priority_filter",
        )

    clinic_q_df = db.get_active_clinic_queue(
        department=dept_filter,
        status_filter=clinic_status_sel,
        priority_filter=clinic_prio_sel,
        limit=150,
    )
    render_clinic_queue_table(
        clinic_q_df, wait_sla_seconds=thresholds.clinic_wait_alert_seconds
    )
