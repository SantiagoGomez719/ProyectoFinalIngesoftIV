"""Compares annual balance runtime and resource use on the shared server."""

from __future__ import annotations

import argparse
import json
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from comparar_implementaciones import ROOT, ResourceSampler


def get_json(url: str, timeout: float) -> dict:
    try:
        with urlopen(url, timeout=timeout) as response:
            return json.loads(response.read())
    except (HTTPError, URLError, TimeoutError) as exc:
        detail = exc.read().decode("utf-8", errors="replace") if isinstance(exc, HTTPError) else str(exc)
        raise RuntimeError(f"Solicitud a {url} falló: {detail}") from exc


def post_json(url: str) -> dict:
    request = Request(url, data=b"{}", headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urlopen(request, timeout=30) as response:
            return json.loads(response.read())
    except (HTTPError, URLError, TimeoutError) as exc:
        detail = exc.read().decode("utf-8", errors="replace") if isinstance(exc, HTTPError) else str(exc)
        raise RuntimeError(f"Solicitud a {url} falló: {detail}") from exc


def run_monolith(timeout: int) -> dict:
    started = time.monotonic()
    with ResourceSampler("historical_monolith") as sampler:
        result = get_json("http://127.0.0.1:18000/analytics/monthly-balance", timeout)
    return {
        "implementation": "monolith",
        "wall_seconds": round(time.monotonic() - started, 3),
        "elapsed_ms_reported": result["elapsed_ms"],
        "rows_returned": result["rows_returned"],
        "reference_rows_compared": result["reference_rows_compared"],
        "reference_rows_matched": result["reference_rows_matched"],
        "reference_validation_passed": (
            result["rows_returned"] == 960
            and result["reference_rows_compared"] == 960
            and result["reference_rows_matched"] == 960
        ),
        "resource_usage": sampler.summary(),
    }


def run_distributed(timeout: int, poll_seconds: int) -> dict:
    started = time.monotonic()
    with ResourceSampler("historical_distributed") as sampler:
        submitted = post_json("http://127.0.0.1:18001/analytics/monthly-balance/jobs")
        status_url = f"http://127.0.0.1:18001{submitted['status_url']}"
        deadline = time.monotonic() + timeout
        while True:
            result = get_json(status_url, timeout=30)
            if result["status"] in ("COMPLETED", "FAILED"):
                break
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"El job {result['job_id']} no terminó en {timeout} segundos; "
                    f"estado={result['status']}, meses={result['months_completed']}/{result['months_total']}"
                )
            time.sleep(poll_seconds)

    if result["status"] != "COMPLETED":
        raise RuntimeError(
            f"El análisis distribuido falló: job={result['job_id']}, "
            f"error={result.get('error_message')}"
        )
    return {
        "implementation": "distributed",
        "job_id": result["job_id"],
        "status": result["status"],
        "months_completed": result["months_completed"],
        "wall_seconds": round(time.monotonic() - started, 3),
        "elapsed_ms_reported": result["elapsed_ms"],
        "rows_returned": result["rows_returned"],
        "reference_rows_compared": result["reference_rows_compared"],
        "reference_rows_matched": result["reference_rows_matched"],
        "reference_validation_passed": (
            result["rows_returned"] == 960
            and result["reference_rows_compared"] == 960
            and result["reference_rows_matched"] == 960
        ),
        "resource_usage": sampler.summary(),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Compara el balance anual monolítico y distribuido, incluyendo recursos"
    )
    parser.add_argument("--timeout-seconds", type=int, default=7200)
    parser.add_argument("--poll-seconds", type=int, default=5)
    parser.add_argument("--repetitions", type=int, default=1)
    parser.add_argument("--output-dir", type=Path, default=ROOT / "ami_validation")
    args = parser.parse_args()
    if args.timeout_seconds < 1 or args.poll_seconds < 1 or args.repetitions < 1:
        parser.error("timeout-seconds, poll-seconds y repetitions deben ser positivos")
    return args


def persist_progress(path: Path, configuration: dict, runs: list[dict], error: str | None = None) -> None:
    progress = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "complete": False,
        "configuration": configuration,
        "runs_completed": len(runs),
        "runs": runs,
        "error": error,
    }
    path.write_text(json.dumps(progress, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def main() -> None:
    args = parse_args()
    results = []
    configuration = {
        "historical_year": 2025,
        "repetitions": args.repetitions,
        "order": "alternating per repetition",
        "timeout_seconds_per_run": args.timeout_seconds,
    }
    args.output_dir.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    output_path = args.output_dir / f"annual_balance_comparison_{timestamp}.json"
    output_path.touch(exist_ok=False)
    try:
        for repetition in range(1, args.repetitions + 1):
            order = ("monolith", "distributed") if repetition % 2 else ("distributed", "monolith")
            for implementation in order:
                print(
                    f"Ejecutando balance {implementation}, repetición "
                    f"{repetition}/{args.repetitions}. No iniciar otra carga anual.",
                    flush=True,
                )
                run = (
                    run_monolith(args.timeout_seconds)
                    if implementation == "monolith"
                    else run_distributed(args.timeout_seconds, args.poll_seconds)
                )
                run["repetition"] = repetition
                results.append(run)
                persist_progress(output_path, configuration, results)
    except BaseException as exc:
        persist_progress(output_path, configuration, results, error=str(exc))
        raise

    grouped = {
        implementation: [item for item in results if item["implementation"] == implementation]
        for implementation in ("monolith", "distributed")
    }
    report = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "complete": True,
        "comparison_validation_passed": all(
            run["reference_validation_passed"] for run in results
        ),
        "configuration": configuration,
        "summary": {
            implementation: {
                "runs": len(runs),
                "wall_seconds_mean": round(statistics.fmean(run["wall_seconds"] for run in runs), 3),
                "elapsed_ms_reported_mean": round(
                    statistics.fmean(run["elapsed_ms_reported"] for run in runs), 2
                ),
                "rows_returned_each_run": [run["rows_returned"] for run in runs],
                "references_compared_each_run": [run["reference_rows_compared"] for run in runs],
                "references_matched_each_run": [run["reference_rows_matched"] for run in runs],
                "reference_validation_passed_each_run": [
                    run["reference_validation_passed"] for run in runs
                ],
                "cpu_mean_pct_sum_mean": round(
                    statistics.fmean(run["resource_usage"]["cpu_mean_pct_sum"] for run in runs), 2
                ),
                "cpu_peak_pct_sum_max": max(
                    run["resource_usage"]["cpu_peak_pct_sum"] for run in runs
                ),
                "memory_mean_bytes_sum_mean": round(
                    statistics.fmean(run["resource_usage"]["memory_mean_bytes_sum"] for run in runs)
                ),
                "memory_peak_bytes_sum_max": max(
                    run["resource_usage"]["memory_peak_bytes_sum"] for run in runs
                ),
            }
            for implementation, runs in grouped.items()
        },
        "runs": results,
    }
    output_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"summary": report["summary"], "output_file": str(output_path)}, indent=2))
    if not report["comparison_validation_passed"]:
        raise SystemExit(
            "La comparación terminó, pero una implementación no coincidió con las 960 referencias. "
            f"Revisa {output_path}."
        )


if __name__ == "__main__":
    main()
