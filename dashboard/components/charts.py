"""Plotly chart builders for Clinic & Pharmacy operational telemetry."""

from __future__ import annotations

import html
from typing import Optional

import pandas as pd
import plotly.graph_objects as go

from components.formatting import DEPARTMENT_COLORS, PALETTE, fmt_seconds
from components.theme import _SYSTEM_SANS_FONT, add_sla_threshold_line, apply_plotly_theme


def _to_utc_series(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, utc=True, errors="coerce")


def _wrap_axis_label(label: str) -> str:
    """Wrap multi-word department labels onto two lines to prevent x-axis collisions."""
    if len(label) > 12 and " " in label:
        parts = label.split(" ", 1)
        return f"{parts[0]}<br>{parts[1]}"
    return label


def _add_clean_bar_labels(
    fig: go.Figure,
    x_values: list[str],
    y_values: list[int],
) -> None:
    """Render crisp haloed value labels above bars so background SLA lines never strike through."""
    for x_val, y_val in zip(x_values, y_values):
        fig.add_annotation(
            x=x_val,
            y=y_val,
            yref="y",
            text=str(y_val),
            showarrow=False,
            yanchor="bottom",
            yshift=4,
            font={
                "color": PALETTE["text_primary"],
                "size": 12,
                "family": _SYSTEM_SANS_FONT,
            },
            bgcolor="rgba(255, 255, 255, 0.96)",
            borderpad=2,
        )


def _configure_minute_xaxis(fig: go.Figure, window_starts: pd.Series) -> None:
    """Prevent duplicate HH:MM tick labels on short 1-minute tumbling-window series."""
    unique_windows = int(window_starts.dropna().nunique())
    if unique_windows <= 10:
        fig.update_xaxes(tickformat="%H:%M", dtick=60000)
    else:
        fig.update_xaxes(tickformat="%H:%M")


def build_dept_queue_chart(
    dept_df: pd.DataFrame,
    queue_threshold: int,
) -> go.Figure:
    fig = go.Figure()
    if dept_df.empty:
        return fig

    waiting = dept_df["waiting_count"].astype(int).tolist()
    in_consult = dept_df["in_consult_count"].astype(int).tolist()
    depts = dept_df["department"].tolist()
    tick_labels = [_wrap_axis_label(d) for d in depts]
    max_waits = [fmt_seconds(v, default="0.0s") for v in dept_df["max_live_wait_seconds"]]

    bar_colors = []
    for w in waiting:
        if w >= queue_threshold:
            bar_colors.append(PALETTE["red_bar"])
        elif w > 0:
            bar_colors.append(PALETTE["bar_blue"])
        else:
            bar_colors.append(PALETTE["bar_muted"])

    fig.add_trace(
        go.Bar(
            x=depts,
            y=waiting,
            name="Waiting Patients",
            marker={
                "color": bar_colors,
                "cornerradius": 4,
            },
            cliponaxis=False,
            customdata=list(zip(in_consult, max_waits)),
            hovertemplate=(
                "<b>%{x}</b><br>"
                "Waiting: <b>%{y}</b><br>"
                "In Consult Rows: %{customdata[0]}<br>"
                "Oldest Live Wait: %{customdata[1]}"
                "<extra></extra>"
            ),
        )
    )

    y_top = max([max(waiting, default=0) * 1.28, queue_threshold * 1.40, 7.0])
    apply_plotly_theme(
        fig,
        y_title="Waiting Patients",
        height=315,
        show_legend=False,
        y_max=y_top,
    )
    fig.update_xaxes(
        tickmode="array",
        tickvals=depts,
        ticktext=tick_labels,
        tickangle=0,
        automargin=True,
    )
    fig.update_layout(margin={"b": 38})
    add_sla_threshold_line(
        fig,
        y_value=float(queue_threshold),
        label=f"SLA: {queue_threshold} waiting",
        color=PALETTE["red_bar"],
        right_margin=118,
    )
    _add_clean_bar_labels(fig, depts, waiting)
    return fig


def build_pharmacy_load_chart(
    counter_df: pd.DataFrame,
    counter_threshold: int,
) -> go.Figure:
    fig = go.Figure()
    if counter_df.empty:
        return fig

    counters = counter_df["counter_id"].tolist()
    waiting = counter_df["waiting_count"].astype(int).tolist()
    dispensing = counter_df["dispensing_count"].astype(int).tolist()
    totals = counter_df["total_active"].astype(int).tolist()

    fig.add_trace(
        go.Bar(
            x=counters,
            y=dispensing,
            name="Dispensing",
            marker={
                "color": PALETTE["bar_blue"],
                "cornerradius": 4,
            },
            cliponaxis=False,
            hovertemplate="<b>%{x}</b><br>Dispensing: <b>%{y}</b><extra></extra>",
        )
    )
    fig.add_trace(
        go.Bar(
            x=counters,
            y=waiting,
            name="Waiting",
            marker={
                "color": PALETTE["amber"],
                "cornerradius": 4,
            },
            cliponaxis=False,
            hovertemplate="<b>%{x}</b><br>Waiting: <b>%{y}</b><extra></extra>",
        )
    )

    y_top = max([max(totals, default=0) * 1.28, counter_threshold * 1.42, 7.0])
    apply_plotly_theme(
        fig,
        y_title="Active Prescriptions",
        height=315,
        show_legend=True,
        barmode="stack",
        y_max=y_top,
    )
    fig.update_xaxes(automargin=True)
    fig.update_layout(margin={"b": 38})
    add_sla_threshold_line(
        fig,
        y_value=float(counter_threshold),
        label=f"SLA: {counter_threshold} active Rx",
        color=PALETTE["red_bar"],
        right_margin=128,
    )
    _add_clean_bar_labels(fig, counters, totals)
    return fig


def build_clinic_wait_timeseries(
    metrics_df: pd.DataFrame,
    wait_sla_seconds: float,
) -> Optional[go.Figure]:
    plot_df = metrics_df.dropna(subset=["avg_wait_seconds"]).copy()
    if plot_df.empty:
        return None

    plot_df["window_start"] = _to_utc_series(plot_df["window_start"])
    fig = go.Figure()
    for dept, grp in plot_df.groupby("department", sort=True):
        grp = grp.sort_values("window_start")
        color = DEPARTMENT_COLORS.get(str(dept), PALETTE["bar_blue"])
        fig.add_trace(
            go.Scatter(
                x=grp["window_start"],
                y=grp["avg_wait_seconds"].astype(float),
                mode="lines+markers",
                name=str(dept),
                line={"color": color, "width": 2.1},
                marker={"size": 5, "color": color},
                cliponaxis=False,
                hovertemplate=f"<b>{html.escape(str(dept))}</b>: %{{y:.1f}}s<extra></extra>",
            )
        )

    max_y = float(plot_df["avg_wait_seconds"].max())
    y_top = max(max_y * 1.22, wait_sla_seconds * 1.22)
    apply_plotly_theme(
        fig,
        y_title="Avg Wait (seconds)",
        height=315,
        show_legend=True,
        y_max=y_top,
    )
    _configure_minute_xaxis(fig, plot_df["window_start"])
    add_sla_threshold_line(
        fig,
        y_value=wait_sla_seconds,
        label=f"SLA: {wait_sla_seconds:.0f}s wait",
        color=PALETTE["red_bar"],
        right_margin=108,
    )
    return fig


def build_clinic_consult_timeseries(metrics_df: pd.DataFrame) -> Optional[go.Figure]:
    plot_df = metrics_df.dropna(subset=["avg_consult_seconds"]).copy()
    if plot_df.empty:
        return None

    plot_df["window_start"] = _to_utc_series(plot_df["window_start"])
    fig = go.Figure()
    for dept, grp in plot_df.groupby("department", sort=True):
        grp = grp.sort_values("window_start")
        color = DEPARTMENT_COLORS.get(str(dept), PALETTE["teal"])
        fig.add_trace(
            go.Scatter(
                x=grp["window_start"],
                y=grp["avg_consult_seconds"].astype(float),
                mode="lines+markers",
                name=str(dept),
                line={"color": color, "width": 2.1},
                marker={"size": 5, "color": color},
                cliponaxis=False,
                customdata=grp["completed_consults"].astype(int),
                hovertemplate=(
                    f"<b>{html.escape(str(dept))}</b>: %{{y:.1f}}s "
                    "(%{customdata} completed)<extra></extra>"
                ),
            )
        )

    max_y = float(plot_df["avg_consult_seconds"].max())
    apply_plotly_theme(
        fig,
        y_title="Avg Consult Duration (s)",
        height=315,
        show_legend=True,
        y_max=max(max_y * 1.24, 5.0),
    )
    _configure_minute_xaxis(fig, plot_df["window_start"])
    return fig


def build_pharmacy_timing_timeseries(
    metrics_df: pd.DataFrame,
    selected_counter: Optional[str],
    wait_sla_seconds: float,
) -> Optional[go.Figure]:
    target_key = selected_counter if selected_counter else "ALL"
    sub = metrics_df[metrics_df["counter_id"] == target_key].copy()
    if sub.empty:
        return None

    sub["window_start"] = _to_utc_series(sub["window_start"])
    sub = sub.sort_values("window_start")
    has_wait = sub["avg_wait_seconds"].notna().any()
    has_turn = sub["avg_turnaround_seconds"].notna().any()
    if not has_wait and not has_turn:
        return None

    fig = go.Figure()
    y_vals: list[float] = []

    if has_turn:
        turn_df = sub.dropna(subset=["avg_turnaround_seconds"])
        y_vals.extend(turn_df["avg_turnaround_seconds"].astype(float).tolist())
        fig.add_trace(
            go.Scatter(
                x=turn_df["window_start"],
                y=turn_df["avg_turnaround_seconds"].astype(float),
                mode="lines+markers",
                name="1m Avg Turnaround (s)",
                line={"color": PALETTE["teal"], "width": 2.2},
                marker={"size": 5, "color": PALETTE["teal"]},
                fill="tozeroy",
                fillcolor="rgba(13, 148, 136, 0.08)",
                cliponaxis=False,
                hovertemplate="<b>Turnaround</b>: %{y:.1f}s<extra></extra>",
            )
        )

    if has_wait:
        wait_df = sub.dropna(subset=["avg_wait_seconds"])
        y_vals.extend(wait_df["avg_wait_seconds"].astype(float).tolist())
        fig.add_trace(
            go.Scatter(
                x=wait_df["window_start"],
                y=wait_df["avg_wait_seconds"].astype(float),
                mode="lines+markers",
                name="1m Avg Wait (s)",
                line={"color": PALETTE["bar_blue"], "width": 2.1},
                marker={"size": 5, "color": PALETTE["bar_blue"]},
                cliponaxis=False,
                hovertemplate="<b>Completed Wait</b>: %{y:.1f}s<extra></extra>",
            )
        )

    y_top = max([max(y_vals, default=0.0) * 1.24, wait_sla_seconds * 1.22])
    apply_plotly_theme(
        fig,
        y_title="Duration (seconds)",
        height=315,
        show_legend=True,
        y_max=y_top,
    )
    _configure_minute_xaxis(fig, sub["window_start"])
    add_sla_threshold_line(
        fig,
        y_value=wait_sla_seconds,
        label=f"SLA: {wait_sla_seconds:.0f}s wait",
        color=PALETTE["red_bar"],
        right_margin=108,
    )
    return fig


def build_pharmacy_volume_timeseries(
    metrics_df: pd.DataFrame,
    selected_counter: Optional[str],
    queue_threshold: int,
) -> Optional[go.Figure]:
    target_key = selected_counter if selected_counter else "ALL"
    sub = metrics_df[metrics_df["counter_id"] == target_key].copy()
    if sub.empty:
        return None

    sub["window_start"] = _to_utc_series(sub["window_start"])
    sub = sub.sort_values("window_start")

    fig = go.Figure()
    fig.add_trace(
        go.Bar(
            x=sub["window_start"],
            y=sub["dispensed_count"].astype(int),
            name="Dispensed / min",
            marker={
                "color": "rgba(2, 132, 199, 0.25)",
                "line": {"color": PALETTE["bar_blue"], "width": 1},
                "cornerradius": 3,
            },
            cliponaxis=False,
            hovertemplate="<b>Dispensed</b>: %{y}<extra></extra>",
        )
    )
    fig.add_trace(
        go.Scatter(
            x=sub["window_start"],
            y=sub["current_queue_length"].astype(int),
            mode="lines+markers",
            name="Window-End Queue Depth",
            line={"color": PALETTE["amber"], "width": 2.2},
            marker={"size": 5, "color": PALETTE["amber"]},
            cliponaxis=False,
            hovertemplate="<b>Queue Depth</b>: %{y}<extra></extra>",
        )
    )

    max_y = max(
        float(sub["dispensed_count"].max()),
        float(sub["current_queue_length"].max()),
        float(queue_threshold),
    )
    apply_plotly_theme(
        fig,
        y_title="Prescriptions",
        height=315,
        show_legend=True,
        y_max=max(max_y * 1.25, float(queue_threshold) * 1.25),
    )
    _configure_minute_xaxis(fig, sub["window_start"])
    add_sla_threshold_line(
        fig,
        y_value=float(queue_threshold),
        label=f"SLA: {queue_threshold} Rx",
        color=PALETTE["red_bar"],
        right_margin=104,
    )
    return fig
