"""Tab 3: Pharmacy Queue & Turnaround view."""

from __future__ import annotations

from typing import Any, Optional

import streamlit as st

import db
from components.cards import render_pharmacy_counter_cards
from components.charts import (
    build_pharmacy_timing_timeseries,
    build_pharmacy_volume_timeseries,
)
from components.formatting import _esc, badge_html, fmt_seconds, render_panel_header
from components.tables import render_pharmacy_queue_table
from components.theme import render_plotly


def render(
    *,
    dept_filter: Optional[str],
    counter_filter: Optional[str],
    thresholds: db.AlertThresholds,
    kpis: dict[str, Any],
) -> None:
    counter_snap_df = db.get_pharmacy_counter_snapshot(
        counter_id=counter_filter, department=dept_filter
    )
    render_pharmacy_counter_cards(
        counter_snap_df,
        counter_threshold=thresholds.pharmacy_counter_queue_alert_threshold,
    )

    if dept_filter:
        st.markdown(
            f'<div class="ehr-note">'
            f'<strong>Scope Notice:</strong> Counter cards and the active prescription queue below are filtered to '
            f'<strong>{_esc(dept_filter)}</strong>, while 1-minute windowed pharmacy charts show counter-scoped '
            f'rollups across <strong>All Departments</strong> (<code>pharmacy_metrics</code> is keyed by <code>counter_id</code>).'
            '</div>',
            unsafe_allow_html=True,
        )

    pharm_ts_df = db.get_pharmacy_metrics_timeseries(
        counter_id=counter_filter, limit_windows=45
    )
    base_scope = counter_filter if counter_filter else "All Counters"
    scope_label = f"{base_scope} (All Depts)" if dept_filter else f"{base_scope} Rollup"
    queue_sla = (
        thresholds.pharmacy_counter_queue_alert_threshold
        if counter_filter
        else thresholds.pharmacy_queue_alert_threshold
    )

    p_col1, p_col2 = st.columns(2, gap="medium")
    with p_col1:
        with st.container(border=True):
            rx_1m_turn = fmt_seconds(kpis.get("avg_rx_turnaround_seconds"))
            rx_1m_wait = fmt_seconds(kpis.get("avg_pharmacy_wait_seconds"))
            render_panel_header(
                f"Rx Wait & Turnaround (1-Min Completed Window) — {scope_label}",
                f"Latest 1m Turnaround: {rx_1m_turn} · 1m Completed Wait: {rx_1m_wait}",
            )
            timing_fig = build_pharmacy_timing_timeseries(
                pharm_ts_df,
                selected_counter=counter_filter,
                wait_sla_seconds=thresholds.pharmacy_wait_alert_seconds,
            )
            if timing_fig is not None:
                render_plotly(timing_fig, key="pharmacy_timing_ts_chart")
            else:
                st.markdown(
                    '<div class="ehr-empty"><strong>Awaiting Windowed Pharmacy Timing</strong>'
                    'Completed turnaround and wait series populate as prescriptions finish dispensing.</div>',
                    unsafe_allow_html=True,
                )

    with p_col2:
        with st.container(border=True):
            render_panel_header(
                f"Pharmacy Throughput & Queue Depth — {scope_label}",
                f"1-minute dispensed prescriptions vs point-in-time window-end queue depth (SLA limit: {queue_sla} Rx)",
            )
            vol_fig = build_pharmacy_volume_timeseries(
                pharm_ts_df,
                selected_counter=counter_filter,
                queue_threshold=queue_sla,
            )
            if vol_fig is not None:
                render_plotly(vol_fig, key="pharmacy_volume_ts_chart")
            else:
                st.markdown(
                    '<div class="ehr-empty"><strong>Awaiting Pharmacy Throughput Data</strong>'
                    'Dispensed volume and queue metrics populate once pharmacy events arrive.</div>',
                    unsafe_allow_html=True,
                )

    p_wait_badge = badge_html(f"{int(kpis['pharmacy_waiting_count'])} Waiting", "warning")
    p_disp_badge = badge_html(f"{int(kpis['pharmacy_dispensing_count'])} Dispensing", "active")
    st.markdown(
        '<div class="ehr-sec-header">'
        '<div class="ehr-sec-title">Active Pharmacy Queue (WAITING &amp; DISPENSING)</div>'
        '<div class="ehr-sec-meta">'
        f'{p_wait_badge}{p_disp_badge}'
        '<span>Ordered by status, priority, and Rx arrival time</span>'
        '</div>'
        '</div>',
        unsafe_allow_html=True,
    )

    pq_f1, pq_f2, _pq_spacer = st.columns([1.2, 1.2, 2.6], gap="small")
    with pq_f1:
        pharm_status_sel = st.selectbox(
            "Prescription Status",
            options=["All Active", "WAITING", "DISPENSING"],
            index=0,
            key="pharm_queue_status_filter",
        )
    with pq_f2:
        pharm_prio_sel = st.selectbox(
            "Rx Priority",
            options=["All Priorities", "CRITICAL", "URGENT", "NORMAL"],
            index=0,
            key="pharm_queue_priority_filter",
        )

    pharm_q_df = db.get_active_pharmacy_queue(
        counter_id=counter_filter,
        department=dept_filter,
        status_filter=pharm_status_sel,
        priority_filter=pharm_prio_sel,
        limit=150,
    )
    render_pharmacy_queue_table(
        pharm_q_df, wait_sla_seconds=thresholds.pharmacy_wait_alert_seconds
    )
