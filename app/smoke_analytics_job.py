"""End-to-end check for asynchronous monthly analytics; scans the full year."""

import json
import os
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


API_URL = os.getenv("SMOKE_DISTRIBUTED_API", "http://ami_distributed_api:8001")
WAIT_SECONDS = int(os.getenv("ANALYTICS_JOB_WAIT_SECONDS", "3600"))


def request_json(url: str, method: str = "GET") -> dict:
    request = Request(url, method=method)
    try:
        with urlopen(request, timeout=30) as response:
            return json.loads(response.read())
    except (HTTPError, URLError, TimeoutError) as exc:
        detail = exc.read().decode("utf-8", errors="replace") if isinstance(exc, HTTPError) else str(exc)
        raise RuntimeError(f"Solicitud a {url} falló: {detail}") from exc


def main() -> None:
    submitted = request_json(f"{API_URL}/analytics/monthly-balance/jobs", method="POST")
    status_url = f"{API_URL}{submitted['status_url']}"
    deadline = time.monotonic() + WAIT_SECONDS
    last_progress = None
    result = submitted

    while time.monotonic() < deadline:
        result = request_json(status_url)
        progress = (result["status"], result["months_completed"])
        if progress != last_progress:
            print(
                f"trabajo={result['job_id']} estado={progress[0]} "
                f"meses={progress[1]}/{result['months_total']}",
                flush=True,
            )
            last_progress = progress
        if result["status"] in ("COMPLETED", "FAILED"):
            break
        time.sleep(5)

    if result["status"] != "COMPLETED":
        raise RuntimeError(
            f"El trabajo no terminó correctamente: estado={result['status']}, "
            f"error={result.get('error_message')}"
        )
    if result["rows_returned"] != 960 or result["reference_rows_matched"] != 960:
        raise RuntimeError(
            "El cálculo terminó, pero no coincide con el esperado: "
            f"filas={result['rows_returned']}, "
            f"referencias={result['reference_rows_compared']}, "
            f"coincidentes={result['reference_rows_matched']}"
        )

    print(json.dumps({
        "result": "passed",
        "job_id": result["job_id"],
        "months_completed": result["months_completed"],
        "rows_returned": result["rows_returned"],
        "reference_rows_matched": result["reference_rows_matched"],
        "elapsed_ms": result["elapsed_ms"],
    }, indent=2))


if __name__ == "__main__":
    main()
