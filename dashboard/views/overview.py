"""Tab 1: Floor & Overview view (room board + department & counter load charts)."""

from __future__ import annotations

from typing import Any, Optional

import streamlit as st

import db
from components.cards import render_room_grid
from components.charts import build_dept_queue_chart, build_pharmacy_load_chart
from components.formatting import render_panel_header
from components.theme import render_plotly


def render(
    *,
    dept_filter: Optional[str],
    counter_filter: Optional[str],
    thresholds: db.AlertThresholds,
    kpis: dict[str, Any],
) -> None:
    del kpis  # Unused in overview; queries only live floor snapshots
    room_df = db.get_room_status(department=dept_filter)
    render_room_grid(room_df)

    dept_snap_df = db.get_department_queue_snapshot(department=dept_filter)
    counter_snap_df = db.get_pharmacy_counter_snapshot(
        counter_id=counter_filter, department=dept_filter
    )

    col_left, col_right = st.columns(2, gap="medium")
    with col_left:
        with st.container(border=True):
            render_panel_header(
                "Department Waiting Queue",
                f"Live WAITING patients by department (SLA alert threshold: {thresholds.clinic_dept_queue_alert_threshold})",
            )
            dept_fig = build_dept_queue_chart(
                dept_snap_df,
                queue_threshold=thresholds.clinic_dept_queue_alert_threshold,
            )
            render_plotly(dept_fig, key="overview_dept_queue_chart")

    with col_right:
        with st.container(border=True):
            render_panel_header(
                "Pharmacy Counter Load",
                f"Live Waiting vs Dispensing split per counter (SLA limit: {thresholds.pharmacy_counter_queue_alert_threshold} active Rx)",
            )
            pharm_fig = build_pharmacy_load_chart(
                counter_snap_df,
                counter_threshold=thresholds.pharmacy_counter_queue_alert_threshold,
            )
            render_plotly(pharm_fig, key="overview_pharmacy_load_chart")
