"""Static SVG charts for the README (light and dark variants, no dependencies).

Hand-built SVG keeps the marks exact: 20px bars with a 4px rounded data end and
a square baseline, 2px lines, ringed markers, hairline grid, text in text inks.
GitHub serves each variant through ``<picture>`` + ``prefers-color-scheme``.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from html import escape
from pathlib import Path

from rastro.domain import format_duration_us
from rastro.evaluate import EvaluationReport

FONT = "system-ui, -apple-system, 'Segoe UI', sans-serif"


@dataclass(frozen=True, slots=True)
class Theme:
    name: str
    surface: str
    ink: str
    ink2: str
    grid: str
    axis: str
    accent: str
    muted: str


LIGHT = Theme("light", "#ffffff", "#191919", "#666666", "#e7e7e7", "#c2c2c2", "#257de0", "#c2c2c2")
DARK = Theme("dark", "#191919", "#efefef", "#9c9c9c", "#303030", "#474747", "#338ced", "#5a5a5a")


def _text(
    x: float,
    y: float,
    s: str,
    *,
    fill: str,
    size: int = 13,
    weight: int = 400,
    anchor: str = "start",
) -> str:
    return (
        f'<text x="{x:.1f}" y="{y:.1f}" fill="{fill}" font-size="{size}" font-weight="{weight}" '
        f'text-anchor="{anchor}" font-family="{FONT}">{escape(s)}</text>'
    )


def _frame(
    width: int, height: int, theme: Theme, body: list[str], title: str, subtitle: str
) -> str:
    head = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}" role="img" aria-label="{escape(title)}">',
        f'<rect width="{width}" height="{height}" rx="12" fill="{theme.surface}"/>',
        _text(24, 34, title, fill=theme.ink, size=16, weight=600),
        _text(24, 56, subtitle, fill=theme.ink2, size=13),
    ]
    return "\n".join([*head, *body, "</svg>\n"])


def _hbar(
    x0: float, y: float, length: float, thickness: float, fill: str, radius: float = 4
) -> str:
    """Horizontal bar, square at the baseline, rounded at the data end."""
    r = min(radius, length / 2, thickness / 2)
    x1 = x0 + length
    return (
        f'<path d="M{x0:.1f},{y:.1f} H{x1 - r:.1f} Q{x1:.1f},{y:.1f} {x1:.1f},{y + r:.1f} '
        f"V{y + thickness - r:.1f} Q{x1:.1f},{y + thickness:.1f} {x1 - r:.1f},{y + thickness:.1f} "
        f'H{x0:.1f} Z" fill="{fill}"/>'
    )


def strategy_chart(report: EvaluationReport, theme: Theme) -> str:
    """Recovered share per strategy; the default rule is the only coloured bar."""
    outcomes = [
        report.strategies[0],
        *sorted(report.strategies[1:], key=lambda o: -o.recovery_rate),
    ]
    width, label_w, right_pad = 760, 220, 250
    top, row, bar = 84, 40, 20
    plot_w = width - label_w - right_pad
    height = top + row * len(outcomes) + 44
    vmax = 0.75
    body: list[str] = []
    for tick in (0.0, 0.25, 0.5, 0.75):
        x = label_w + plot_w * tick / vmax
        body.append(
            f'<line x1="{x:.1f}" y1="{top - 8}" x2="{x:.1f}" y2="{top + row * len(outcomes)}" '
            f'stroke="{theme.grid if tick else theme.axis}" stroke-width="1"/>'
        )
        body.append(
            _text(
                x,
                top + row * len(outcomes) + 20,
                f"{tick:.0%}",
                fill=theme.ink2,
                size=12,
                anchor="middle",
            )
        )
    default = f"MED 2.0 + {report.default_rule.value}"
    for i, o in enumerate(outcomes):
        y = top + i * row
        is_default = o.strategy == default
        name = o.strategy.replace("MED 2.0 + ", "MED 2.0 · ").replace(
            " (first account only)", " · first account only"
        )
        body.append(
            _text(
                label_w - 12,
                y + 15,
                name,
                fill=theme.ink,
                size=13,
                weight=600 if is_default else 400,
                anchor="end",
            )
        )
        length = plot_w * min(o.recovery_rate, vmax) / vmax
        body.append(_hbar(label_w, y + 1, length, bar, theme.accent if is_default else theme.muted))
        note = f"{o.recovery_rate:.1%}"
        if o.collateral_rate >= 1:
            note += f"  · freezes {o.collateral_rate:.1f}× the claim in innocent money"
        elif o.collateral_rate > 0:
            note += f"  · {o.collateral_rate:.1%} innocent money frozen"
        body.append(
            _text(
                label_w + length + 8,
                y + 15,
                note,
                fill=theme.ink if is_default else theme.ink2,
                size=12,
            )
        )
    return _frame(
        width,
        height,
        theme,
        body,
        "Following the money past the first mule triples recoveries",
        "Share of the claimed amount blocked on fraud-controlled accounts · "
        f"{report.strategies[0].claims} synthetic MED claims",
    )


def freshness_chart(report: EvaluationReport, theme: Theme) -> str:
    points = [(us, o.recovery_rate) for _, us, o in report.freshness]
    baseline = report.strategies[0].recovery_rate
    width, height = 760, 330
    left, right, top, bottom = 64, 40, 84, 56
    plot_w, plot_h = width - left - right, height - top - bottom
    lo, hi = math.log10(points[0][0]), math.log10(points[-1][0])
    vmax = 0.6

    def x(us: int) -> float:
        return left + plot_w * (math.log10(us) - lo) / (hi - lo)

    def y(v: float) -> float:
        return top + plot_h * (1 - v / vmax)

    body: list[str] = []
    for tick in (0.0, 0.2, 0.4, 0.6):
        body.append(
            f'<line x1="{left}" y1="{y(tick):.1f}" x2="{width - right}" y2="{y(tick):.1f}" '
            f'stroke="{theme.axis if tick == 0 else theme.grid}" stroke-width="1"/>'
        )
        body.append(
            _text(left - 10, y(tick) + 4, f"{tick:.0%}", fill=theme.ink2, size=12, anchor="end")
        )
    for us, _ in points:
        body.append(
            _text(
                x(us),
                height - bottom + 22,
                format_duration_us(us),
                fill=theme.ink2,
                size=12,
                anchor="middle",
            )
        )
    body.append(
        _text(
            left + plot_w / 2,
            height - 12,
            "pipeline latency (log scale)",
            fill=theme.ink2,
            size=12,
            anchor="middle",
        )
    )
    # MED 1.0 reference: a solid hairline in secondary ink, labelled at the left.
    body.append(
        f'<line x1="{left}" y1="{y(baseline):.1f}" x2="{width - right}" y2="{y(baseline):.1f}" '
        f'stroke="{theme.ink2}" stroke-width="1" opacity="0.6"/>'
    )
    body.append(
        _text(
            left + 6,
            y(baseline) - 7,
            f"MED 1.0 baseline · {baseline:.1%}",
            fill=theme.ink2,
            size=12,
        )
    )
    path = " ".join(
        f"{'M' if i == 0 else 'L'}{x(us):.1f},{y(v):.1f}" for i, (us, v) in enumerate(points)
    )
    body.append(
        f'<path d="{path}" fill="none" stroke="{theme.accent}" stroke-width="2" '
        'stroke-linejoin="round" stroke-linecap="round"/>'
    )
    for us, v in points:
        body.append(
            f'<circle cx="{x(us):.1f}" cy="{y(v):.1f}" r="5" fill="{theme.accent}" '
            f'stroke="{theme.surface}" stroke-width="2"/>'
        )
    labelled = {0: "start", 2: "middle", len(points) - 1: "end"}
    for i, anchor in labelled.items():
        us, v = points[i]
        dx = {"start": 10, "middle": 0, "end": -10}[anchor]
        body.append(
            _text(
                x(us) + dx,
                y(v) - 12,
                f"{v:.1%}",
                fill=theme.ink,
                size=13,
                weight=600,
                anchor=anchor,
            )
        )
    return _frame(
        width,
        height,
        theme,
        body,
        "A daily-batch MED 2.0 recovers no more than MED 1.0",
        "Share of the claimed amount recovered when the ledger the tracer sees lags behind · "
        f"rule {report.default_rule.value}",
    )


def write_charts(report: EvaluationReport, out_dir: Path) -> list[Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    written = []
    for theme in (LIGHT, DARK):
        for name, render in (("strategies", strategy_chart), ("freshness", freshness_chart)):
            path = out_dir / f"{name}-{theme.name}.svg"
            path.write_text(render(report, theme), encoding="utf-8")
            written.append(path)
    return written
