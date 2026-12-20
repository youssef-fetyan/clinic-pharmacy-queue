"""Card, header, banner, room-board, and counter-tile HTML renderers."""

from __future__ import annotations

import html
from datetime import datetime, timezone
from typing import Any, Optional

import pandas as pd
import streamlit as st

from components.formatting import (
    _esc,
    badge_html,
    fmt_number,
    fmt_seconds,
    fmt_utc_time,
    priority_badge,
    status_badge,
)


def render_sidebar_brand() -> None:
    st.markdown(
        '<div class="sb-brand">'
        '<div class="sb-brand-icon">'
        '<svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round">'
        '<path d="M12 5v14M5 12h14"></path>'
        '</svg>'
        '</div>'
        '<div>'
        '<div class="sb-brand-title">Hospital Operations</div>'
        '<div class="sb-brand-sub">Outpatient &amp; Pharmacy Portal</div>'
        '</div>'
        '</div>',
        unsafe_allow_html=True,
    )


def render_sidebar_health(health: dict[str, Any], thresholds: Any) -> None:
    connected = bool(health.get("connected"))
    status_pill = status_badge("CONNECTED") if connected else status_badge("OFFLINE")
    clinic_ev = int(health.get("clinic_events_total", 0))
    pharm_ev = int(health.get("pharmacy_events_total", 0))
    total_events = clinic_ev + pharm_ev
    prefix = "~" if health.get("events_estimated") else ""
    tot_rooms = int(health.get("total_rooms", 0))
    occ_rooms = int(health.get("occupied_rooms", 0))
    latest_ts = html.escape(fmt_utc_time(health.get("latest_ingested_at"), default="Awaiting"))

    st.markdown(
        '<div class="sb-section-label">System Telemetry</div>'
        '<div class="sb-health-card">'
        f'<div class="sb-health-row"><span class="sb-health-key">PostgreSQL</span><span>{status_pill}</span></div>'
        f'<div class="sb-health-row"><span class="sb-health-key">Clinic Events</span><span class="health-val">{prefix}{fmt_number(clinic_ev)}</span></div>'
        f'<div class="sb-health-row"><span class="sb-health-key">Pharmacy Events</span><span class="health-val">{prefix}{fmt_number(pharm_ev)}</span></div>'
        f'<div class="sb-health-row"><span class="sb-health-key">Total Persisted</span><span class="health-val">{prefix}{fmt_number(total_events)}</span></div>'
        f'<div class="sb-health-row"><span class="sb-health-key">Rooms Occupied</span><span class="health-val">{occ_rooms} / {tot_rooms}</span></div>'
        f'<div class="sb-health-row"><span class="sb-health-key">Last Ingested</span><span class="health-val mono">{latest_ts}</span></div>'
        '</div>'
        '<div class="sb-section-label">SLA Thresholds</div>'
        '<div class="sb-sla-grid">'
        f'<div class="sb-sla-chip"><div class="sb-sla-k">Clinic Wait</div><div class="sb-sla-v">&ge; {float(thresholds.clinic_wait_alert_seconds):.0f}s</div></div>'
        f'<div class="sb-sla-chip"><div class="sb-sla-k">Dept Queue</div><div class="sb-sla-v">&ge; {int(thresholds.clinic_dept_queue_alert_threshold)} pts</div></div>'
        f'<div class="sb-sla-chip"><div class="sb-sla-k">Rx Wait</div><div class="sb-sla-v">&ge; {float(thresholds.pharmacy_wait_alert_seconds):.0f}s</div></div>'
        f'<div class="sb-sla-chip"><div class="sb-sla-k">Rx Queue</div><div class="sb-sla-v">&ge; {int(thresholds.pharmacy_queue_alert_threshold)} / {int(thresholds.pharmacy_counter_queue_alert_threshold)}</div></div>'
        '</div>',
        unsafe_allow_html=True,
    )


def render_command_header(
    connected: bool,
    server_time_utc: Optional[datetime],
    selected_dept: str,
    selected_counter: str,
    refresh_label: str,
) -> None:
    live_cls = "ehr-live-pill" if connected else "ehr-live-pill offline"
    live_text = "Live" if connected else "Offline"
    ts_display = html.escape(
        fmt_utc_time(server_time_utc or datetime.now(timezone.utc), include_date=True)
    )
    cadence = f"Auto {html.escape(refresh_label)}" if refresh_label != "Off" else "Manual"

    filter_tags: list[str] = []
    if selected_dept != "All Departments":
        filter_tags.append(f'<span class="ehr-filter-tag">Dept: {_esc(selected_dept)}</span>')
    if selected_counter != "All Counters":
        filter_tags.append(f'<span class="ehr-filter-tag">Counter: {_esc(selected_counter)}</span>')
    filters_html = "".join(filter_tags)

    st.markdown(
        '<div class="ehr-topbar">'
        '<div class="ehr-topbar-left">'
        '<div class="ehr-emblem">'
        '<svg width="19" height="19" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.1" stroke-linecap="round" stroke-linejoin="round">'
        '<path d="M12 4v16M4 12h16"></path>'
        '</svg>'
        '</div>'
        '<div>'
        '<div class="ehr-title">Outpatient Clinic &amp; Pharmacy Operations</div>'
        '<div class="ehr-subtitle">'
        '<span>Real-Time Patient Flow &amp; Queue Telemetry</span>'
        f'{filters_html}'
        '</div>'
        '</div>'
        '</div>'
        '<div class="ehr-topbar-right">'
        f'<span class="{live_cls}"><span class="ehr-live-dot"></span>{live_text}</span>'
        f'<span class="ehr-clock mono">Refreshed {ts_display} &middot; {cadence}</span>'
        '</div>'
        '</div>',
        unsafe_allow_html=True,
    )


def render_kpi_strip(
    kpis: dict[str, Any],
    thresholds: Any,
    *,
    selected_counter: Optional[str] = None,
    is_dept_filtered: bool = False,
) -> None:
    """Render 5 clean white KPI cards with clear alignment for active scope filters."""
    is_counter_filtered = selected_counter is not None

    # 1. Clinic Waiting Queue
    c_wait = int(kpis["clinic_waiting_count"])
    c_max_dept = int(kpis["clinic_max_dept_waiting"])
    rooms_occ = int(kpis.get("rooms_occupied", 0))
    rooms_tot = int(kpis.get("rooms_total", 0))
    stale_consults = int(kpis.get("stale_in_consult_count", 0))
    c_queue_breach = c_max_dept >= thresholds.clinic_dept_queue_alert_threshold

    room_part = f"{rooms_occ} / {rooms_tot} rooms occupied" if rooms_tot > 0 else "Awaiting room status"
    if stale_consults > 0:
        c_queue_sub = f"{room_part} &middot; {stale_consults} stale in-consult"
    else:
        c_queue_sub = f"{room_part} &middot; Peak dept {c_max_dept}/{int(thresholds.clinic_dept_queue_alert_threshold)}"

    # 2. Clinic Live Queue Wait
    c_avg_live = kpis.get("clinic_avg_live_wait_seconds")
    c_max_live = kpis.get("clinic_max_live_wait_seconds")
    avg_consult = kpis.get("avg_consult_seconds")
    c_wait_breach = (
        c_wait > 0
        and c_max_live is not None
        and float(c_max_live) >= thresholds.clinic_wait_alert_seconds
    )
    c_wait_val = (
        fmt_seconds(c_avg_live)
        if (c_wait > 0 and c_avg_live is not None)
        else "0.0s"
    )
    consult_1m_txt = (
        f"1m Completed Consult {fmt_seconds(avg_consult)}"
        if avg_consult is not None
        else "Awaiting 1m window"
    )
    if c_wait > 0 and c_max_live is not None:
        c_wait_sub = f"Oldest {fmt_seconds(c_max_live)} &middot; {consult_1m_txt}"
    else:
        c_wait_sub = f"No queue wait &middot; {consult_1m_txt}"

    # 3. Pharmacy Active Queue
    p_active = int(kpis["pharmacy_active_queue"])
    p_wait = int(kpis["pharmacy_waiting_count"])
    p_disp = int(kpis["pharmacy_dispensing_count"])
    p_max_counter = int(kpis.get("pharmacy_max_counter_active", 0))
    p_limit = int(
        thresholds.pharmacy_counter_queue_alert_threshold
        if is_counter_filtered
        else thresholds.pharmacy_queue_alert_threshold
    )
    p_queue_breach = p_active >= p_limit or (
        not is_counter_filtered
        and p_max_counter >= thresholds.pharmacy_counter_queue_alert_threshold
    )
    if (
        not is_counter_filtered
        and p_active < p_limit
        and p_max_counter >= thresholds.pharmacy_counter_queue_alert_threshold
    ):
        p_queue_sub = (
            f"{p_wait} waiting &middot; {p_disp} dispensing &middot; "
            f"Peak counter {p_max_counter}/{int(thresholds.pharmacy_counter_queue_alert_threshold)}"
        )
    else:
        p_queue_sub = f"{p_wait} waiting &middot; {p_disp} dispensing (SLA &lt; {p_limit})"

    # 4. Pharmacy Live Queue Wait (explicitly distinguishes global/counter-scoped 1m turnaround when dept-filtered)
    p_avg_live = kpis.get("pharmacy_avg_live_wait_seconds")
    p_max_live = kpis.get("pharmacy_max_live_wait_seconds")
    avg_rx_turn = kpis.get("avg_rx_turnaround_seconds")
    p_wait_breach = (
        p_active > 0
        and p_max_live is not None
        and float(p_max_live) >= thresholds.pharmacy_wait_alert_seconds
    )
    p_wait_val = (
        fmt_seconds(p_avg_live)
        if (p_active > 0 and p_avg_live is not None)
        else "0.0s"
    )
    if avg_rx_turn is not None:
        if is_dept_filtered and not is_counter_filtered:
            rx_1m_txt = f"1m Global Avg (All Counters) {fmt_seconds(avg_rx_turn)}"
        elif is_dept_filtered and is_counter_filtered:
            rx_1m_txt = f"1m {html.escape(str(selected_counter))} Avg (All Depts) {fmt_seconds(avg_rx_turn)}"
        else:
            rx_1m_txt = f"1m Completed Avg {fmt_seconds(avg_rx_turn)}"
    else:
        rx_1m_txt = "Awaiting 1m window"

    if p_active > 0 and p_max_live is not None:
        p_wait_sub = f"Oldest {fmt_seconds(p_max_live)} &middot; {rx_1m_txt}"
    else:
        p_wait_sub = f"No active Rx wait &middot; {rx_1m_txt}"

    # 5. Active SLA Escalations
    a_total = int(kpis["active_alerts_total"])
    a_crit = int(kpis["critical_alerts_count"])
    a_warn = int(kpis["warning_alerts_count"])
    a_resolved = int(kpis["resolved_alerts_count"])
    a_breach = a_total > 0
    if a_total > 0:
        a_sub = f"{a_crit} critical &middot; {a_warn} warning &middot; {a_resolved} resolved"
    else:
        a_sub = f"Within SLA limits &middot; {a_resolved} resolved"

    cards_html = (
        '<div class="kpi-grid">'
        '<div class="kpi-card">'
        '<div class="kpi-label">Clinic Waiting Queue</div>'
        f'<div class="kpi-value{" breach" if c_queue_breach else ""}">{fmt_number(c_wait)}</div>'
        f'<div class="kpi-sub">{c_queue_sub}</div>'
        '</div>'
        '<div class="kpi-card">'
        '<div class="kpi-label">Clinic Live Queue Wait</div>'
        f'<div class="kpi-value{" breach" if c_wait_breach else ""}">{html.escape(c_wait_val)}</div>'
        f'<div class="kpi-sub">{c_wait_sub}</div>'
        '</div>'
        '<div class="kpi-card">'
        '<div class="kpi-label">Pharmacy Active Queue</div>'
        f'<div class="kpi-value{" breach" if p_queue_breach else ""}">{fmt_number(p_active)}</div>'
        f'<div class="kpi-sub">{p_queue_sub}</div>'
        '</div>'
        '<div class="kpi-card">'
        '<div class="kpi-label">Pharmacy Live Queue Wait</div>'
        f'<div class="kpi-value{" breach" if p_wait_breach else ""}">{html.escape(p_wait_val)}</div>'
        f'<div class="kpi-sub">{p_wait_sub}</div>'
        '</div>'
        '<div class="kpi-card">'
        '<div class="kpi-label">Active SLA Escalations</div>'
        f'<div class="kpi-value{" breach" if a_breach else ""}">{fmt_number(a_total)}</div>'
        f'<div class="kpi-sub">{a_sub}</div>'
        '</div>'
        '</div>'
    )
    st.markdown(cards_html, unsafe_allow_html=True)


def render_sla_status_banner(
    kpis: dict[str, Any],
    is_filtered: bool = False,
) -> None:
    """Render a compact single-line SLA status bar above the navigation controls."""
    total_active = int(kpis.get("active_alerts_total", 0))
    scope_suffix = " (filtered view)" if is_filtered else ""
    if total_active == 0:
        st.markdown(
            '<div class="sla-banner healthy">'
            '<div class="sla-banner-left">'
            f'{badge_html("SLA HEALTHY", "healthy")}'
            f'<span>All Clinic &amp; Pharmacy queues operating within SLA thresholds{scope_suffix}</span>'
            '</div>'
            '</div>',
            unsafe_allow_html=True,
        )
        return

    parts: list[str] = []
    cw = int(kpis.get("alert_clinic_wait_count", 0))
    dq = int(kpis.get("alert_dept_queue_count", 0))
    rw = int(kpis.get("alert_rx_wait_count", 0))
    rq = int(kpis.get("alert_rx_queue_count", 0))
    other = int(kpis.get("alert_other_count", 0))

    if cw > 0:
        parts.append(f"{cw:,} Clinic Wait")
    if dq > 0:
        parts.append(f"{dq:,} Dept Queue")
    if rw > 0:
        parts.append(f"{rw:,} Rx Wait")
    if rq > 0:
        parts.append(f"{rq:,} Rx Queue")
    if other > 0:
        parts.append(f"{other:,} Other")

    summary_str = " &middot; ".join(parts) if parts else f"{total_active:,} Active"
    st.markdown(
        '<div class="sla-banner breach">'
        '<div class="sla-banner-left">'
        f'{badge_html("SLA BREACH", "critical")}'
        f'<span><strong>Active SLA Escalations:</strong> {summary_str}</span>'
        '</div>'
        '<span class="sla-banner-hint">View details in SLA Alerts &amp; Escalations</span>'
        '</div>',
        unsafe_allow_html=True,
    )


def render_room_grid(room_df: pd.DataFrame) -> None:
    """Render flat 5x2 outpatient consultation room board."""
    if room_df.empty:
        st.markdown(
            '<div class="ehr-empty"><strong>Awaiting Consultation Room Telemetry</strong>'
            'Start the simulator and Spark clinic streaming service to populate live 10-room floor status.</div>',
            unsafe_allow_html=True,
        )
        return

    counts = room_df["status"].value_counts().to_dict()
    avail_cnt = int(counts.get("AVAILABLE", 0))
    occ_cnt = int(counts.get("OCCUPIED", 0))
    clean_cnt = int(counts.get("CLEANING", 0))
    oos_cnt = int(counts.get("OUT_OF_SERVICE", 0))

    meta_pills = [
        badge_html(f"{occ_cnt} Occupied", "active"),
        badge_html(f"{avail_cnt} Available", "healthy"),
    ]
    if clean_cnt > 0:
        meta_pills.append(badge_html(f"{clean_cnt} Cleaning", "warning"))
    if oos_cnt > 0:
        meta_pills.append(badge_html(f"{oos_cnt} Out of Service", "critical"))

    st.markdown(
        '<div class="ehr-sec-header">'
        '<div class="ehr-sec-title">Outpatient Consultation Room Board</div>'
        f'<div class="ehr-sec-meta">{"".join(meta_pills)}</div>'
        '</div>',
        unsafe_allow_html=True,
    )

    tiles: list[str] = ['<div class="room-grid">']
    for row in room_df.itertuples(index=False):
        st_code = str(row.status or "AVAILABLE").upper()
        doc = _esc(row.doctor_id, default="Unassigned")
        visit = _esc(row.current_visit_id, default="")
        patient = _esc(row.active_patient_id, default="")
        prio = str(getattr(row, "active_priority", "") or "").upper()
        updated_txt = html.escape(fmt_utc_time(row.last_event_time))

        if st_code == "OCCUPIED":
            prio_html = priority_badge(prio) if prio in ("URGENT", "CRITICAL") else ""
            primary_line = (
                f'<span class="room-visit mono">{visit}</span>{prio_html}'
                if visit
                else '<span class="room-ready">Active consultation</span>'
            )
            secondary_left = (
                f'<span class="mono">{patient}</span>' if patient else "In progress"
            )
        elif st_code == "AVAILABLE":
            primary_line = '<span class="room-ready">Ready for next patient</span>'
            secondary_left = "Open bay"
        elif st_code == "CLEANING":
            primary_line = '<span style="color:#92400E;font-weight:500;">Sanitizing between visits</span>'
            secondary_left = "Turnover"
        else:
            primary_line = '<span style="color:#991B1B;font-weight:500;">Temporarily offline</span>'
            secondary_left = "Unavailable"

        tiles.append(
            '<div class="room-tile">'
            '<div class="room-top">'
            f'<span class="room-id mono">{_esc(row.room_id)}</span>'
            f'{status_badge(st_code)}'
            '</div>'
            '<div class="room-mid">'
            f'<span class="room-dept">{_esc(row.department)}</span>'
            f'<span class="room-doc mono">{doc}</span>'
            '</div>'
            '<div class="room-bottom">'
            f'<div class="room-patient-line">{primary_line}</div>'
            f'<div class="room-meta-row"><span>{secondary_left}</span><span class="room-time mono">{updated_txt} UTC</span></div>'
            '</div>'
            '</div>'
        )
    tiles.append("</div>")
    st.markdown("".join(tiles), unsafe_allow_html=True)


def render_pharmacy_counter_cards(
    counter_df: pd.DataFrame,
    counter_threshold: int,
) -> None:
    """Render 3 clean white pharmacy counter summary cards."""
    if counter_df.empty:
        st.markdown(
            '<div class="ehr-empty"><strong>No Pharmacy Counter Telemetry Yet</strong>'
            'Prescriptions arriving on <code>pharmacy-events-clean</code> will populate PHARM-C1..C3.</div>',
            unsafe_allow_html=True,
        )
        return

    st.markdown(
        '<div class="ehr-sec-header">'
        '<div class="ehr-sec-title">Dispensing Counter Status</div>'
        f'<div class="ehr-sec-meta"><span>Per-counter SLA threshold: <strong>{int(counter_threshold)} active Rx</strong></span></div>'
        '</div>',
        unsafe_allow_html=True,
    )

    cards: list[str] = ['<div class="counter-grid">']
    for row in counter_df.itertuples(index=False):
        cid = _esc(row.counter_id)
        wait_c = int(row.waiting_count)
        disp_c = int(row.dispensing_count)
        total_c = int(row.total_active)
        done_c = int(row.dispensed_total)
        pharm = _esc(row.active_pharmacist_id or row.last_pharmacist_id, default="Standby")
        raw_wait = row.max_live_wait_seconds if total_c > 0 else None
        oldest_wait = html.escape(fmt_seconds(raw_wait, default="0.0s"))

        if total_c >= counter_threshold * 2:
            bar_color, state_pill, val_cls = "#DC2626", status_badge("OVERLOADED"), " breach"
        elif total_c >= counter_threshold:
            bar_color, state_pill, val_cls = "#D97706", status_badge("HIGH_LOAD"), " breach"
        elif disp_c > 0 or wait_c > 0:
            bar_color, state_pill, val_cls = "#0284C7", status_badge("ACTIVE"), ""
        else:
            bar_color, state_pill, val_cls = "#16A34A", status_badge("CLEAR"), ""

        pct = min(100, int(round((total_c / max(counter_threshold, 1)) * 100)))
        cards.append(
            '<div class="counter-card">'
            '<div class="counter-head">'
            f'<div><div class="counter-title mono">{cid}</div><div class="counter-pharm">Pharmacist {pharm}</div></div>'
            f'<div>{state_pill}</div>'
            '</div>'
            '<div class="counter-stats">'
            f'<div class="counter-stat-col"><div class="counter-stat-k">Waiting</div><div class="counter-stat-val{val_cls}">{wait_c}</div></div>'
            f'<div class="counter-stat-col"><div class="counter-stat-k">Dispensing</div><div class="counter-stat-val">{disp_c}</div></div>'
            f'<div class="counter-stat-col"><div class="counter-stat-k">Dispensed</div><div class="counter-stat-val">{done_c}</div></div>'
            '</div>'
            f'<div class="counter-bar-track"><div class="counter-bar-fill" style="width:{pct}%;background:{bar_color};"></div></div>'
            f'<div class="counter-foot"><span>Active {total_c} / {int(counter_threshold)} SLA</span><span class="mono">Oldest wait {oldest_wait}</span></div>'
            '</div>'
        )
    cards.append("</div>")
    st.markdown("".join(cards), unsafe_allow_html=True)


def render_alerts_summary_strip(kpis: dict[str, Any]) -> None:
    """Render grouped SLA alert counts strip for the Alerts view."""
    cw = int(kpis.get("alert_clinic_wait_count", 0))
    dq = int(kpis.get("alert_dept_queue_count", 0))
    rw = int(kpis.get("alert_rx_wait_count", 0))
    rq = int(kpis.get("alert_rx_queue_count", 0))
    res = int(kpis.get("resolved_alerts_count", 0))

    st.markdown(
        '<div class="sla-sum-grid">'
        '<div class="sla-sum-card"><div class="sla-sum-k">Clinic Wait SLA</div>'
        f'<div class="sla-sum-val{" breach" if cw > 0 else ""}">{cw:,}</div></div>'
        '<div class="sla-sum-card"><div class="sla-sum-k">Dept Queue SLA</div>'
        f'<div class="sla-sum-val{" breach" if dq > 0 else ""}">{dq:,}</div></div>'
        '<div class="sla-sum-card"><div class="sla-sum-k">Rx Wait SLA</div>'
        f'<div class="sla-sum-val{" breach" if rw > 0 else ""}">{rw:,}</div></div>'
        '<div class="sla-sum-card"><div class="sla-sum-k">Rx Queue SLA</div>'
        f'<div class="sla-sum-val{" breach" if rq > 0 else ""}">{rq:,}</div></div>'
        '<div class="sla-sum-card"><div class="sla-sum-k">Auto-Resolved</div>'
        f'<div class="sla-sum-val healthy">{res:,}</div></div>'
        '</div>',
        unsafe_allow_html=True,
    )
