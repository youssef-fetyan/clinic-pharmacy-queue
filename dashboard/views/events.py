"""Tab 5: Live Cleaned Event Log view (runs exact COUNT(*) only when selected)."""

from __future__ import annotations

from typing import Any, Optional

import streamlit as st

import db
from components.formatting import badge_html, fmt_number
from components.tables import render_clinic_events_table, render_pharmacy_events_table


def render(
    *,
    dept_filter: Optional[str],
    counter_filter: Optional[str],
    thresholds: db.AlertThresholds,
    kpis: dict[str, Any],
) -> None:
    del thresholds, kpis
    st.markdown(
        '<div class="ehr-sec-header">'
        '<div class="ehr-sec-title">Live Cleaned Event Log (Latest 20 per Domain)</div>'
        '<div class="ehr-sec-meta"><span>Kafka Raw &rarr; Apache NiFi ETL &rarr; Kafka Clean &rarr; Spark Streaming &rarr; PostgreSQL</span></div>'
        '</div>',
        unsafe_allow_html=True,
    )

    clinic_ev_df = db.get_recent_clinic_events(department=dept_filter, limit=20)
    pharm_ev_df = db.get_recent_pharmacy_events(
        counter_id=counter_filter, department=dept_filter, limit=20
    )
    ev_counts = db.get_filtered_event_counts(
        department=dept_filter, counter_id=counter_filter
    )

    clinic_badge_text = (
        f"{fmt_number(ev_counts['clinic_filtered_total'])} in {dept_filter} "
        f"/ {fmt_number(ev_counts['clinic_exact_total'])} Total"
        if dept_filter
        else f"{fmt_number(ev_counts['clinic_exact_total'])} Total"
    )
    pharm_scope_parts = [p for p in (counter_filter, dept_filter) if p]
    pharm_badge_text = (
        f"{fmt_number(ev_counts['pharmacy_filtered_total'])} in {' · '.join(pharm_scope_parts)} "
        f"/ {fmt_number(ev_counts['pharmacy_exact_total'])} Total"
        if pharm_scope_parts
        else f"{fmt_number(ev_counts['pharmacy_exact_total'])} Total"
    )
    clinic_total_badge = badge_html(clinic_badge_text, "active")
    pharm_total_badge = badge_html(pharm_badge_text, "healthy")

    ev_col1, ev_col2 = st.columns(2, gap="medium")
    with ev_col1:
        st.markdown(
            '<div class="ehr-sec-header">'
            '<div class="ehr-sec-title">Clinic Cleaned Events (<code>clinic_events</code>)</div>'
            f'<div class="ehr-sec-meta">{clinic_total_badge}</div>'
            '</div>',
            unsafe_allow_html=True,
        )
        render_clinic_events_table(clinic_ev_df)

    with ev_col2:
        st.markdown(
            '<div class="ehr-sec-header">'
            '<div class="ehr-sec-title">Pharmacy Cleaned Events (<code>pharmacy_events</code>)</div>'
            f'<div class="ehr-sec-meta">{pharm_total_badge}</div>'
            '</div>',
            unsafe_allow_html=True,
        )
        render_pharmacy_events_table(pharm_ev_df)
