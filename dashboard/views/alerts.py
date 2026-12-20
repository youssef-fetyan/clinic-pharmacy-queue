"""Tab 4: SLA Alerts & Escalations audit view."""

from __future__ import annotations

import html
from typing import Any, Optional

import streamlit as st

import db
from components.cards import render_alerts_summary_strip
from components.formatting import ALERT_TYPE_LABELS, badge_html
from components.tables import render_active_alerts_table, render_resolved_alerts_table


def render(
    *,
    dept_filter: Optional[str],
    counter_filter: Optional[str],
    thresholds: db.AlertThresholds,
    kpis: dict[str, Any],
) -> None:
    del thresholds
    render_alerts_summary_strip(kpis)

    af1, af2, af3, _af_spacer = st.columns([1.1, 1.1, 1.5, 1.3], gap="small")
    with af1:
        alert_domain_sel = st.selectbox(
            "Domain",
            options=["All Domains", "CLINIC", "PHARMACY"],
            index=0,
            key="alert_domain_filter",
        )
    with af2:
        alert_sev_sel = st.selectbox(
            "Severity",
            options=["All Severities", "CRITICAL", "WARNING", "INFO"],
            index=0,
            key="alert_severity_filter",
        )
    with af3:
        alert_type_sel = st.selectbox(
            "Alert Category",
            options=list(ALERT_TYPE_LABELS.keys()),
            format_func=lambda k: ALERT_TYPE_LABELS.get(k, k),
            index=0,
            key="alert_type_filter",
        )

    active_alerts_df = db.get_operational_alerts(
        is_active=True,
        department=dept_filter,
        counter_id=counter_filter,
        source_domain=alert_domain_sel,
        severity=alert_sev_sel,
        alert_type=alert_type_sel,
        limit=200,
    )
    total_active_all = int(kpis["active_alerts_total"])
    showing_cnt = len(active_alerts_df)
    scope_meta = (
        f"Showing {showing_cnt:,} matching escalations ({total_active_all:,} total active)"
        if total_active_all > 0
        else "Zero active escalations"
    )
    st.markdown(
        '<div class="ehr-sec-header">'
        '<div class="ehr-sec-title">Active SLA Escalations</div>'
        f'<div class="ehr-sec-meta"><span>{html.escape(scope_meta)}</span></div>'
        '</div>',
        unsafe_allow_html=True,
    )
    render_active_alerts_table(active_alerts_df)

    resolved_alerts_df = db.get_operational_alerts(
        is_active=False,
        department=dept_filter,
        counter_id=counter_filter,
        source_domain=alert_domain_sel,
        severity=alert_sev_sel,
        alert_type=alert_type_sel,
        limit=50,
    )
    st.markdown(
        '<div class="ehr-sec-header">'
        '<div class="ehr-sec-title">Auto-Resolved Alerts Audit</div>'
        '<div class="ehr-sec-meta">'
        f'{badge_html(f"{len(resolved_alerts_df)} Shown", "healthy")}'
        '<span>Triggered &rarr; Resolved UTC lifecycle with exact resolution duration</span>'
        '</div>'
        '</div>',
        unsafe_allow_html=True,
    )
    render_resolved_alerts_table(resolved_alerts_df)
