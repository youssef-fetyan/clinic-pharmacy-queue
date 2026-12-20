"""Project 17: Real-Time Outpatient Clinic & Pharmacy Operations Dashboard.

Run from the repository root:
    streamlit run dashboard/app.py
"""

from __future__ import annotations

import sys
from datetime import timedelta
from pathlib import Path
from typing import Callable, Optional

import streamlit as st

# Ensure local modules resolve whether launched from repo root or dashboard/
_DASHBOARD_DIR = Path(__file__).resolve().parent
if str(_DASHBOARD_DIR) not in sys.path:
    sys.path.insert(0, str(_DASHBOARD_DIR))

import db  # noqa: E402
from components.cards import (  # noqa: E402
    render_command_header,
    render_kpi_strip,
    render_sidebar_brand,
    render_sidebar_health,
    render_sla_status_banner,
)
from components.formatting import _esc  # noqa: E402
from components.theme import (  # noqa: E402
    inject_custom_css,
    render_full_width_button,
)
from views import alerts, clinic, events, overview, pharmacy  # noqa: E402

# ---------------------------------------------------------------------------
# Page Configuration & Clinical Theme Injection
# ---------------------------------------------------------------------------

st.set_page_config(
    page_title="Outpatient Clinic & Pharmacy Operations",
    page_icon="🏥",
    layout="wide",
    initial_sidebar_state="expanded",
)

inject_custom_css()

REFRESH_OPTIONS: dict[str, Optional[timedelta]] = {
    "3s": timedelta(seconds=3),
    "5s": timedelta(seconds=5),
    "10s": timedelta(seconds=10),
    "Off": None,
}

VIEW_RENDERERS: dict[str, Callable[..., None]] = {
    "Floor & Overview": overview.render,
    "Clinic Queue & Wait Times": clinic.render,
    "Pharmacy Queue & Turnaround": pharmacy.render,
    "SLA Alerts & Escalations": alerts.render,
    "Live Event Log": events.render,
}
VIEW_NAMES: list[str] = list(VIEW_RENDERERS.keys())


def _health_cache_ttl(refresh_delta: Optional[timedelta]) -> float:
    """Share one lightweight health snapshot across sidebar and main fragments per tick."""
    if refresh_delta is None:
        return 1.5
    return max(1.0, min(refresh_delta.total_seconds() * 0.75, 4.0))


def _guard_segmented_view_selection() -> None:
    """Keep the active view selected if the user clicks the already-active pill."""
    current = st.session_state.get("ops_view_segmented")
    if current in VIEW_NAMES:
        st.session_state["_active_view"] = current
    else:
        active = st.session_state.get("_active_view", VIEW_NAMES[0])
        if active not in VIEW_NAMES:
            active = VIEW_NAMES[0]
        st.session_state["_active_view"] = active
        st.session_state["ops_view_segmented"] = active


def _render_lazy_view_switcher() -> str:
    """Render a lazy view selector so only the active view executes SQL queries."""
    st.markdown('<div class="ehr-nav-wrap">', unsafe_allow_html=True)
    active_view = st.session_state.get("_active_view", VIEW_NAMES[0])
    if active_view not in VIEW_NAMES:
        active_view = VIEW_NAMES[0]
        st.session_state["_active_view"] = active_view

    if hasattr(st, "segmented_control"):
        if st.session_state.get("ops_view_segmented") not in VIEW_NAMES:
            st.session_state["ops_view_segmented"] = active_view
        selected = st.segmented_control(
            "Operations View",
            options=VIEW_NAMES,
            selection_mode="single",
            label_visibility="collapsed",
            key="ops_view_segmented",
            on_change=_guard_segmented_view_selection,
        )
        if selected not in VIEW_NAMES:
            selected = active_view
        else:
            st.session_state["_active_view"] = selected
    else:
        selected = st.radio(
            "Operations View",
            options=VIEW_NAMES,
            index=VIEW_NAMES.index(active_view),
            horizontal=True,
            label_visibility="collapsed",
            key="ops_view_radio",
        )
        st.session_state["_active_view"] = selected
    st.markdown("</div>", unsafe_allow_html=True)
    return str(selected)


def _render_demo_controls() -> None:
    """Render Administration / Demo Controls (locked down to read-only by default)."""
    st.markdown('<div class="sb-section-label">Administration</div>', unsafe_allow_html=True)
    if st.session_state.pop("_clear_demo_reset_confirm", False):
        st.session_state["confirm_demo_reset"] = False

    with st.expander("Demo Controls", expanded=False):
        if not db.is_dashboard_db_reset_enabled():
            st.info(
                "Read-only telemetry mode is enforced by default to prevent "
                "desynchronizing Spark checkpoints, Kafka offsets, and NiFi queues."
            )
            st.caption("For a clean synchronized pipeline reset, run from the repository root:")
            st.code(r".\demo.ps1 reset", language="powershell")
            st.caption(
                "To opt in to Postgres-only table truncation from this UI, start Streamlit "
                "with `ENABLE_DASHBOARD_DB_RESET=true`."
            )
            return

        st.warning(
            "Postgres-only reset enabled (`ENABLE_DASHBOARD_DB_RESET=true`). "
            "This truncates PostgreSQL tables without clearing Kafka, NiFi, or Spark checkpoints. "
            "Prefer `.\\demo.ps1 reset` for full synchronization."
        )
        confirm_reset = st.checkbox(
            "Confirm clearing all 8 tables",
            key="confirm_demo_reset",
        )
        if render_full_width_button(
            "Reset Demo Tables",
            key="reset_demo_tables_btn",
            disabled=not confirm_reset,
        ):
            reset_result = db.reset_demo_tables()
            if reset_result["ok"]:
                st.session_state["_clear_demo_reset_confirm"] = True
                st.session_state["demo_reset_notice"] = (
                    "success",
                    "All 8 operational tables cleared cleanly.",
                )
                st.rerun()
            else:
                st.session_state["demo_reset_notice"] = (
                    "error",
                    f"Reset failed: {reset_result['error']}",
                )

        notice = st.session_state.pop("demo_reset_notice", None)
        if notice is not None:
            level, msg = notice
            if level == "success":
                st.success(msg)
            else:
                st.error(msg)


# ---------------------------------------------------------------------------
# Sidebar Controls & Live Telemetry
# ---------------------------------------------------------------------------

thresholds = db.load_alert_thresholds()
filter_opts = db.get_filter_options()

with st.sidebar:
    render_sidebar_brand()

    st.markdown('<div class="sb-section-label">Live Refresh</div>', unsafe_allow_html=True)
    refresh_label = st.selectbox(
        "Auto-refresh interval",
        options=list(REFRESH_OPTIONS.keys()),
        index=1,  # Default: 5s
        label_visibility="collapsed",
        key="refresh_interval_select",
    )
    refresh_delta = REFRESH_OPTIONS[refresh_label]
    health_ttl = _health_cache_ttl(refresh_delta)

    if render_full_width_button("Refresh Now", key="manual_refresh_btn"):
        db.clear_health_cache()
        st.rerun()

    st.markdown('<div class="sb-section-label">Operational Filters</div>', unsafe_allow_html=True)
    selected_dept = st.selectbox(
        "Clinic Department",
        options=["All Departments"] + filter_opts["departments"],
        index=0,
        key="dept_filter_select",
    )
    selected_counter = st.selectbox(
        "Pharmacy Counter",
        options=["All Counters"] + filter_opts["counters"],
        index=0,
        key="counter_filter_select",
    )

    def _render_sidebar_telemetry_block() -> None:
        try:
            health = db.check_db_health(cache_ttl_seconds=health_ttl)
            render_sidebar_health(health, thresholds)
        except Exception as exc:
            st.warning(f"Telemetry temporarily unavailable: {exc}")

    if hasattr(st, "fragment"):
        st.fragment(run_every=refresh_delta)(_render_sidebar_telemetry_block)()
    else:
        _render_sidebar_telemetry_block()

    _render_demo_controls()


# ---------------------------------------------------------------------------
# Main Live Operations Body (Single Shared Health Check + Lazy View Dispatch)
# ---------------------------------------------------------------------------


def render_live_operations_view() -> None:
    dept_filter = None if selected_dept == "All Departments" else selected_dept
    counter_filter = None if selected_counter == "All Counters" else selected_counter

    health = db.check_db_health(cache_ttl_seconds=health_ttl)
    render_command_header(
        connected=bool(health["connected"]),
        server_time_utc=health["server_time_utc"],
        selected_dept=selected_dept,
        selected_counter=selected_counter,
        refresh_label=refresh_label,
    )

    if not health["connected"]:
        host_esc = _esc(health["host"])
        err_esc = _esc(health["error"])
        st.markdown(
            '<div class="sla-banner breach" style="display:block;padding:14px 16px;">'
            '<strong>Cannot Connect to PostgreSQL Operational Store</strong><br>'
            f'Target: <code>{host_esc}</code> &middot; Error: {err_esc}<br>'
            'Verify Docker Compose is running: <code>docker compose -f infra/docker-compose.yml up -d</code>'
            '</div>',
            unsafe_allow_html=True,
        )
        return

    try:
        kpis = db.get_kpi_summary(department=dept_filter, counter_id=counter_filter)
        render_kpi_strip(
            kpis=kpis,
            thresholds=thresholds,
            selected_counter=counter_filter,
            is_dept_filtered=dept_filter is not None,
        )
        render_sla_status_banner(
            kpis,
            is_filtered=(dept_filter is not None or counter_filter is not None),
        )

        active_view = _render_lazy_view_switcher()
        view_fn = VIEW_RENDERERS[active_view]
        view_fn(
            dept_filter=dept_filter,
            counter_filter=counter_filter,
            thresholds=thresholds,
            kpis=kpis,
        )
    except Exception as exc:
        err_esc = _esc(str(exc))
        st.markdown(
            '<div class="sla-banner breach" style="display:block;padding:14px 16px;">'
            '<strong>Temporary Database Query Interruption</strong><br>'
            f'Error: {err_esc}<br>'
            'The dashboard will automatically reconnect on the next refresh cycle.'
            '</div>',
            unsafe_allow_html=True,
        )


if hasattr(st, "fragment"):
    st.fragment(run_every=refresh_delta)(render_live_operations_view)()
else:
    render_live_operations_view()
