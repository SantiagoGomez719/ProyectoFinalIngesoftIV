"""Render comparison JSON reports as a dependency-free SVG chart."""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from html import escape
from pathlib import Path


COLORS = {"monolith": "#2563eb", "distributed": "#059669"}
LABELS = {"monolith": "Monolítica", "distributed": "Distribuida"}


def _mean(runs: list[dict], key: str, nested: str | None = None) -> float | None:
    values = []
    for run in runs:
        value = run
        if nested:
            value = run.get(nested, {})
        value = value.get(key)
        if isinstance(value, (int, float)):
            values.append(float(value))
    return sum(values) / len(values) if values else None


def _annual_runs(report: dict) -> dict[str, list[dict]]:
    runs = report.get("runs", [])
    grouped = {implementation: [] for implementation in LABELS}
    if isinstance(runs, list):
        for run in runs:
            if run.get("implementation") in grouped:
                grouped[run["implementation"]].append(run)
    return grouped


def metrics_for_report(report: dict) -> list[tuple[str, str, dict[str, float]]]:
    summary = report.get("summary", {})
    if "monolith" not in summary or "distributed" not in summary:
        raise ValueError("El reporte debe incluir un summary para ambas implementaciones")

    metrics = []
    if "throughput_success_per_second_mean" in summary["monolith"]:
        definitions = (
            ("Throughput exitoso", "datagramas/s", "throughput_success_per_second_mean"),
            ("Latencia promedio", "ms", "latency_mean_ms_mean"),
            ("Latencia p95", "ms", "latency_p95_ms_mean"),
            ("Éxito HTTP", "%", "http_success_rate_pct_mean"),
            ("Persistencia en PostgreSQL", "%", "database_persistence_rate_pct_mean"),
            ("CPU promedio agregado", "% CPU", "cpu_mean_pct_sum_mean"),
            ("Memoria promedio agregada", "MiB", "memory_mean_bytes_sum_mean"),
            ("CPU pico agregado", "% CPU", "cpu_peak_pct_sum_max"),
            ("Memoria pico agregada", "MiB", "memory_peak_bytes_sum_max"),
        )
        for title, unit, key in definitions:
            values = {
                implementation: float(summary[implementation][key])
                for implementation in LABELS
                if key in summary[implementation]
            }
            if values:
                if "Memoria" in title:
                    values = {name: value / (1024**2) for name, value in values.items()}
                metrics.append((title, unit, values))
        return metrics

    grouped = _annual_runs(report)
    definitions = (
        ("Tiempo de pared", "s", "wall_seconds_mean", "wall_seconds", None),
        ("Tiempo informado por la API", "ms", "elapsed_ms_reported_mean", "elapsed_ms_reported", None),
        ("CPU promedio agregado", "% CPU", "cpu_mean_pct_sum_mean", "cpu_mean_pct_sum", "resource_usage"),
        ("CPU pico agregado", "% CPU", "cpu_peak_pct_sum_max", "cpu_peak_pct_sum", "resource_usage"),
        ("Memoria promedio agregada", "MiB", "memory_mean_bytes_sum_mean", "memory_mean_bytes_sum", "resource_usage"),
        ("Memoria pico agregada", "MiB", "memory_peak_bytes_sum_max", "memory_peak_bytes_sum", "resource_usage"),
    )
    for title, unit, summary_key, run_key, nested in definitions:
        values = {}
        for implementation in LABELS:
            if summary_key in summary.get(implementation, {}):
                values[implementation] = float(summary[implementation][summary_key])
            else:
                value = _mean(grouped[implementation], run_key, nested)
                if value is not None:
                    values[implementation] = value
        if values:
            if "Memoria" in title:
                values = {name: value / (1024**2) for name, value in values.items()}
            metrics.append((title, unit, values))

    validation = {}
    for implementation, runs in grouped.items():
        compared = sum(run.get("reference_rows_compared", 0) for run in runs)
        matched = sum(run.get("reference_rows_matched", 0) for run in runs)
        if compared:
            validation[implementation] = 100 * matched / compared
    if validation:
        metrics.append(("Coincidencia con la referencia", "%", validation))
    if not metrics:
        raise ValueError("El reporte no contiene métricas graficables")
    return metrics


def _format_value(value: float, unit: str) -> str:
    if unit == "%":
        return f"{value:.2f}%"
    if unit == "MiB":
        return f"{value:.1f} MiB"
    if unit == "datagramas/s":
        return f"{value:.2f} datagramas/s"
    if unit == "ms":
        return f"{value:.2f} ms"
    if unit == "s":
        return f"{value:.2f} s"
    return f"{value:.2f} {unit}"


def render_svg(report_path: Path, metrics: list[tuple[str, str, dict[str, float]]]) -> str:
    width = 1120
    panel_height = 154
    height = 112 + len(metrics) * panel_height
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}" role="img">',
        f"<title>Comparación experimental: {escape(report_path.name)}</title>",
        '<desc>Gráficas separadas por métrica para las implementaciones monolítica y distribuida.</desc>',
        '<rect width="100%" height="100%" fill="#f8fafc"/>',
        '<style>text{font-family:Segoe UI,Arial,sans-serif;fill:#172033}.muted{fill:#5b6577;font-size:13px}.title{font-size:24px;font-weight:700}.metric{font-size:17px;font-weight:650}.label{font-size:14px}.value{font-size:13px;font-weight:600}</style>',
        f'<text x="40" y="42" class="title">Comparación experimental</text>',
        f'<text x="40" y="68" class="muted">Fuente: {escape(report_path.name)} · generado {datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")}</text>',
        '<circle cx="810" cy="44" r="7" fill="#2563eb"/><text x="824" y="49" class="label">Monolítica</text>',
        '<circle cx="948" cy="44" r="7" fill="#059669"/><text x="962" y="49" class="label">Distribuida</text>',
    ]
    chart_x = 330
    chart_width = 650
    for index, (title, unit, values) in enumerate(metrics):
        top = 92 + index * panel_height
        maximum = max(max(values.values(), default=0), 1e-9)
        parts.extend([
            f'<rect x="24" y="{top}" width="1072" height="138" rx="10" fill="white" stroke="#e2e8f0"/>',
            f'<text x="44" y="{top + 29}" class="metric">{escape(title)}</text>',
            f'<text x="44" y="{top + 49}" class="muted">Unidad: {escape(unit)}</text>',
        ])
        for tick in range(5):
            x = chart_x + chart_width * tick / 4
            parts.append(f'<line x1="{x:.1f}" y1="{top + 52}" x2="{x:.1f}" y2="{top + 128}" stroke="#e8edf4"/>')
            axis_value = maximum * tick / 4
            axis_label = f"{axis_value:.0f}%" if unit == "%" else f"{axis_value:.1f}"
            parts.append(f'<text x="{x:.1f}" y="{top + 140}" text-anchor="middle" class="muted">{axis_label}</text>')
        for row, implementation in enumerate(LABELS):
            if implementation not in values:
                continue
            value = values[implementation]
            y = top + 64 + row * 35
            bar_width = chart_width * max(value, 0) / maximum
            parts.extend([
                f'<text x="{chart_x - 12}" y="{y + 17}" text-anchor="end" class="label">{LABELS[implementation]}</text>',
                f'<rect x="{chart_x}" y="{y}" width="{max(bar_width, 1):.1f}" height="22" rx="5" fill="{COLORS[implementation]}"/>',
                f'<text x="{chart_x + max(bar_width, 1) + 9:.1f}" y="{y + 16}" class="value">{escape(_format_value(value, unit))}</text>',
            ])
    parts.append("</svg>")
    return "\n".join(parts) + "\n"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Genera un SVG comparativo desde un reporte JSON")
    parser.add_argument("input", type=Path, help="JSON de comparar_implementaciones.py o comparar_analitica.py")
    parser.add_argument("--output", type=Path, help="SVG de salida; por defecto usa el mismo nombre del JSON")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    report_path = args.input.expanduser()
    report = json.loads(report_path.read_text(encoding="utf-8"))
    metrics = metrics_for_report(report)
    output_path = args.output.expanduser() if args.output else report_path.with_suffix(".svg")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("x", encoding="utf-8") as output:
        output.write(render_svg(report_path, metrics))
    print(json.dumps({"graph_file": str(output_path), "metrics": [item[0] for item in metrics]}, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
