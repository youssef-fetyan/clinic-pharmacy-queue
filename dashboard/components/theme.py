"""CSS theme loader, Streamlit widget wrappers, and Plotly light-mode styling."""

from __future__ import annotations

import inspect
from functools import lru_cache
from pathlib import Path
from typing import Any, Optional

import plotly.graph_objects as go
import streamlit as st

_THEME_CSS_PATH = Path(__file__).resolve().parent.parent / "static" / "theme.css"
_SYSTEM_SANS_FONT = "Segoe UI, system-ui, -apple-system, BlinkMacSystemFont, sans-serif"

_PLOTLY_CONFIG: dict[str, Any] = {
    "displayModeBar": False,
    "responsive": True,
}

_PLOTLY_SUPPORTS_WIDTH = "width" in inspect.signature(st.plotly_chart).parameters
_BUTTON_SUPPORTS_WIDTH = "width" in inspect.signature(st.button).parameters


@lru_cache(maxsize=1)
def load_theme_css() -> str:
    """Load the static clinical light-mode stylesheet from disk once per process."""
    return _THEME_CSS_PATH.read_text(encoding="utf-8")


def inject_custom_css() -> None:
    """Inject the clinical light-mode stylesheet into the Streamlit page."""
    st.markdown(f"<style>\n{load_theme_css()}\n</style>", unsafe_allow_html=True)


def render_plotly(fig: go.Figure, key: str) -> None:
    if _PLOTLY_SUPPORTS_WIDTH:
        st.plotly_chart(fig, key=key, width="stretch", config=_PLOTLY_CONFIG)
    else:
        st.plotly_chart(fig, key=key, use_container_width=True, config=_PLOTLY_CONFIG)


def render_full_width_button(
    label: str,
    key: str,
    disabled: bool = False,
) -> bool:
    if _BUTTON_SUPPORTS_WIDTH:
        return st.button(label, key=key, width="stretch", disabled=disabled)
    return st.button(label, key=key, use_container_width=True, disabled=disabled)


def apply_plotly_theme(
    fig: go.Figure,
    *,
    y_title: str = "",
    x_title: str = "",
    height: int = 310,
    show_legend: bool = True,
    barmode: Optional[str] = None,
    y_max: Optional[float] = None,
    right_margin: int = 24,
) -> go.Figure:
    """Apply crisp white-card clinical styling to Plotly figures."""
    layout_kwargs: dict[str, Any] = {
        "height": height,
        "paper_bgcolor": "#FFFFFF",
        "plot_bgcolor": "#FFFFFF",
        "font": {
            "family": _SYSTEM_SANS_FONT,
            "color": "#334155",
            "size": 12,
        },
        "margin": {"l": 12, "r": right_margin, "t": 26, "b": 16},
        "hovermode": "x unified",
        "hoverlabel": {
            "bgcolor": "#FFFFFF",
            "bordercolor": "#CBD5E1",
            "font": {"color": "#0F172A", "size": 12},
        },
        "showlegend": show_legend,
        "legend": {
            "orientation": "h",
            "yanchor": "bottom",
            "y": 1.03,
            "xanchor": "left",
            "x": 0.0,
            "bgcolor": "rgba(255,255,255,0)",
            "font": {"size": 11, "color": "#475569"},
        },
        "xaxis": {
            "title": x_title or None,
            "showgrid": False,
            "zeroline": False,
            "linecolor": "#CBD5E1",
            "tickfont": {"color": "#475569", "size": 11},
        },
        "yaxis": {
            "title": y_title or None,
            "title_font": {"color": "#475569", "size": 11},
            "showgrid": True,
            "gridcolor": "#E2E8F0",
            "gridwidth": 1,
            "zeroline": True,
            "zerolinecolor": "#CBD5E1",
            "rangemode": "tozero",
            "tickfont": {"color": "#475569", "size": 11},
        },
    }
    if barmode:
        layout_kwargs["barmode"] = barmode
    if y_max is not None and y_max > 0:
        layout_kwargs["yaxis"]["range"] = [0, y_max]

    fig.update_layout(**layout_kwargs)
    return fig


def add_sla_threshold_line(
    fig: go.Figure,
    y_value: float,
    label: str,
    color: str = "#DC2626",
    right_margin: int = 126,
) -> go.Figure:
    """Draw a dashed SLA line behind traces/labels with its badge cleanly outside the right plot area."""
    fig.add_hline(
        y=y_value,
        line_dash="dash",
        line_width=1.4,
        line_color=color,
        layer="below",
    )
    fig.add_annotation(
        x=1.015,
        xref="paper",
        y=y_value,
        yref="y",
        xanchor="left",
        yanchor="middle",
        text=label,
        showarrow=False,
        font={
            "color": color,
            "size": 11,
            "family": _SYSTEM_SANS_FONT,
        },
        bgcolor="#FFFFFF",
        bordercolor=color,
        borderwidth=1,
        borderpad=3,
    )
    current_r = 0
    if fig.layout.margin and fig.layout.margin.r is not None:
        current_r = int(fig.layout.margin.r)
    if current_r < right_margin:
        fig.update_layout(margin={"r": right_margin})
    return fig
