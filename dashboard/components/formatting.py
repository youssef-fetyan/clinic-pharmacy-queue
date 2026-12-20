"""Palette tokens, safe HTML escaping, badges, and tabular formatters."""

from __future__ import annotations

import html
from datetime import datetime, timezone
from typing import Any

import pandas as pd
import streamlit as st

PALETTE: dict[str, str] = {
    "bg_app": "#F8FAFC",
    "bg_surface": "#FFFFFF",
    "bg_sidebar": "#F1F5F9",
    "border": "#E2E8F0",
    "border_strong": "#CBD5E1",
    "text_primary": "#0F172A",
    "text_secondary": "#475569",
    "text_muted": "#64748B",
    "primary": "#0369A1",
    "bar_blue": "#0284C7",
    "bar_muted": "#CBD5E1",
    "amber": "#F59E0B",
    "amber_dark": "#B45309",
    "red_bar": "#DC2626",
    "red_metric": "#B91C1C",
    "teal": "#0D9488",
    "emerald": "#16A34A",
    "emerald_dark": "#166534",
    "indigo": "#4F46E5",
}

DEPARTMENT_COLORS: dict[str, str] = {
    "General Medicine": "#0284C7",
    "Cardiology": "#DC2626",
    "Pediatrics": "#0D9488",
    "Orthopedics": "#D97706",
    "Dermatology": "#6366F1",
}

ALERT_TYPE_LABELS: dict[str, str] = {
    "All Types": "All Alert Types",
    "CLINIC_PATIENT_WAIT_DELAY": "Clinic Wait SLA",
    "CLINIC_DEPT_QUEUE_HIGH": "Dept Queue Overload",
    "PHARMACY_RX_WAIT_DELAY": "Rx Wait SLA",
    "PHARMACY_QUEUE_HIGH": "Rx Queue Overload",
}


def _esc(val: Any, default: str = "—") -> str:
    if val is None:
        return default
    try:
        if pd.isna(val):
            return default
    except (TypeError, ValueError):
        pass
    text = str(val).strip()
    return html.escape(text) if text else default


def _is_missing(val: Any) -> bool:
    if val is None:
        return True
    try:
        return bool(pd.isna(val))
    except (TypeError, ValueError):
        return False


def fmt_seconds(val: Any, decimals: int = 1, default: str = "—") -> str:
    """Format durations cleanly (4.2s, 14m 22s, or 2h 42m) for tabular display."""
    if _is_missing(val):
        return default
    sec = max(0.0, float(val))
    if sec >= 3600.0:
        hrs = int(sec // 3600)
        mins = int((sec % 3600) // 60)
        return f"{hrs}h {mins:02d}m"
    if sec >= 60.0:
        mins = int(sec // 60)
        rem = int(sec % 60)
        return f"{mins}m {rem:02d}s"
    return f"{sec:.{decimals}f}s"


def fmt_utc_time(val: Any, include_date: bool = False, default: str = "—") -> str:
    """Format a datetime/Timestamp consistently in UTC."""
    if _is_missing(val):
        return default
    if isinstance(val, pd.Timestamp):
        dt = val.to_pydatetime()
    elif isinstance(val, datetime):
        dt = val
    else:
        return _esc(val, default)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    if include_date:
        return dt.strftime("%Y-%m-%d %H:%M:%S UTC")
    return dt.strftime("%H:%M:%S")


def fmt_number(val: Any, default: str = "0") -> str:
    if _is_missing(val):
        return default
    return f"{int(val):,}"


def badge_html(label: str, variant: str) -> str:
    safe_variant = variant if variant in ("healthy", "active", "warning", "critical", "neutral") else "neutral"
    return f'<span class="ehr-pill ehr-pill-{safe_variant}">{html.escape(str(label))}</span>'


def priority_badge(priority: Any) -> str:
    p = str(priority or "NORMAL").upper()
    variant = {
        "CRITICAL": "critical",
        "URGENT": "warning",
        "NORMAL": "neutral",
    }.get(p, "neutral")
    return badge_html(p, variant)


def status_badge(status: Any) -> str:
    s = str(status or "UNKNOWN").upper()
    mapping = {
        "AVAILABLE": ("AVAILABLE", "healthy"),
        "CONNECTED": ("CONNECTED", "healthy"),
        "RESOLVED": ("RESOLVED", "healthy"),
        "COMPLETED": ("COMPLETED", "healthy"),
        "DISPENSED": ("DISPENSED", "healthy"),
        "CLEAR": ("CLEAR", "healthy"),
        "OCCUPIED": ("OCCUPIED", "active"),
        "IN_CONSULT": ("IN CONSULT", "active"),
        "DISPENSING": ("DISPENSING", "active"),
        "ACTIVE": ("ACTIVE", "active"),
        "INFO": ("INFO", "active"),
        "CLEANING": ("CLEANING", "warning"),
        "URGENT": ("URGENT", "warning"),
        "WARNING": ("WARNING", "warning"),
        "WAITING": ("WAITING", "warning"),
        "HIGH_LOAD": ("HIGH LOAD", "warning"),
        "OUT_OF_SERVICE": ("OUT OF SERVICE", "critical"),
        "CRITICAL": ("CRITICAL", "critical"),
        "SLA_BREACH": ("SLA BREACH", "critical"),
        "OFFLINE": ("OFFLINE", "critical"),
        "OVERLOADED": ("OVERLOADED", "critical"),
        "NORMAL": ("NORMAL", "neutral"),
        "IDLE": ("IDLE", "neutral"),
    }
    label, variant = mapping.get(s, (s.replace("_", " ").upper(), "neutral"))
    return badge_html(label, variant)


def event_type_badge(event_type: Any) -> str:
    et = str(event_type or "UNKNOWN").upper()
    variant = {
        "CHECK_IN": "warning",
        "CONSULT_START": "active",
        "CONSULT_END": "healthy",
        "ROOM_STATUS": "neutral",
        "RX_RECEIVED": "warning",
        "DISPENSE_START": "active",
        "DISPENSED": "healthy",
    }.get(et, "neutral")
    return badge_html(et, variant)


def format_alert_metric(alert_type: str, value: float) -> str:
    if "WAIT" in alert_type or "DELAY" in alert_type:
        return fmt_seconds(value, decimals=1)
    return f"{int(round(value))} pts" if "CLINIC" in alert_type else f"{int(round(value))} Rx"


def human_alert_type(alert_type: str) -> str:
    labels = {
        "CLINIC_PATIENT_WAIT_DELAY": "Clinic Wait SLA",
        "CLINIC_DEPT_QUEUE_HIGH": "Dept Queue Overload",
        "PHARMACY_RX_WAIT_DELAY": "Rx Wait SLA",
        "PHARMACY_QUEUE_HIGH": "Rx Queue Overload",
    }
    return labels.get(alert_type, alert_type.replace("_", " ").title())


def render_panel_header(title: str, subtitle: str) -> None:
    """Render an escaped white-card title and subtitle header."""
    st.markdown(
        f'<div class="ehr-panel-title">{html.escape(title)}</div>'
        f'<div class="ehr-panel-sub">{html.escape(subtitle)}</div>',
        unsafe_allow_html=True,
    )
