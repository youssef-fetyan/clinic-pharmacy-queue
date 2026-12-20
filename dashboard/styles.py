"""Thin compatibility facade re-exporting modular dashboard UI components.

CSS lives in ``dashboard/static/theme.css`` and components live under
``dashboard/components/``.
"""

from __future__ import annotations

from components.cards import (
    render_alerts_summary_strip,
    render_command_header,
    render_kpi_strip,
    render_pharmacy_counter_cards,
    render_room_grid,
    render_sidebar_brand,
    render_sidebar_health,
    render_sla_status_banner,
)
from components.formatting import (
    ALERT_TYPE_LABELS,
    DEPARTMENT_COLORS,
    PALETTE,
    _esc,
    badge_html,
    event_type_badge,
    fmt_number,
    fmt_seconds,
    fmt_utc_time,
    format_alert_metric,
    human_alert_type,
    priority_badge,
    render_panel_header,
    status_badge,
)
from components.tables import (
    render_active_alerts_table,
    render_clinic_events_table,
    render_clinic_queue_table,
    render_pharmacy_events_table,
    render_pharmacy_queue_table,
    render_resolved_alerts_table,
)
from components.theme import (
    add_sla_threshold_line,
    apply_plotly_theme,
    inject_custom_css,
    load_theme_css,
    render_full_width_button,
    render_plotly,
)

__all__ = [
    "ALERT_TYPE_LABELS",
    "DEPARTMENT_COLORS",
    "PALETTE",
    "_esc",
    "add_sla_threshold_line",
    "apply_plotly_theme",
    "badge_html",
    "event_type_badge",
    "fmt_number",
    "fmt_seconds",
    "fmt_utc_time",
    "format_alert_metric",
    "human_alert_type",
    "inject_custom_css",
    "load_theme_css",
    "priority_badge",
    "render_active_alerts_table",
    "render_alerts_summary_strip",
    "render_clinic_events_table",
    "render_clinic_queue_table",
    "render_command_header",
    "render_full_width_button",
    "render_kpi_strip",
    "render_panel_header",
    "render_pharmacy_counter_cards",
    "render_pharmacy_events_table",
    "render_pharmacy_queue_table",
    "render_plotly",
    "render_resolved_alerts_table",
    "render_room_grid",
    "render_sidebar_brand",
    "render_sidebar_health",
    "render_sla_status_banner",
    "status_badge",
]
