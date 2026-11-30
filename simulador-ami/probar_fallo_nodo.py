"""Mide ingesta y recuperación al fallar un contenedor del prototipo."""

from __future__ import annotations

import argparse
import json
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SIMULATOR_CONTAINER = "ami_distributed_api"
SIMULATOR_PATH = "/app/simulador-ami/simulador_medidores.py"
TARGETS = {
    "monolith": ("ami_monolith", "http://ami_monolith:8000/telemetry"),
    "distributed": ("ami_distributed_worker", "http://127.0.0.1:8001/telemetry"),
}


def run(command: list[str], *, timeout: float = 30) -> str:
    completed = subprocess.run(
        command,
        check=True,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    return completed.stdout.strip()


def target_container(compose_file: Path, service: str) -> str:
    containers = run(
        ["docker", "compose", "-f", str(compose_file), "ps", "-q", service]
    ).splitlines()
    if not containers:
        raise RuntimeError(f"El servicio {service} no tiene contenedores activos")
    return containers[0]


def container_state(container_id: str) -> tuple[int, bool]:
    output = run(
        ["docker", "inspect", "--format", "{{.RestartCount}} {{.State.Running}}", container_id]
    )
    restarts, running = output.split()
    return int(restarts), running.lower() == "true"


def wait_for_restart(container_id: str, restart_count: int, timeout: float) -> float:
    started = time.monotonic()
    deadline = started + timeout
    while time.monotonic() < deadline:
        try:
            current_restarts, running = container_state(container_id)
            if running and current_restarts > restart_count:
                return time.monotonic() - started
        except subprocess.SubprocessError:
            pass
        time.sleep(1)
    raise TimeoutError(f"El contenedor {container_id[:12]} no reinició en {timeout:.0f}s")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Induce el fallo de un nodo y mide recuperación y persistencia"
    )
    parser.add_argument("--target", choices=tuple(TARGETS), required=True)
    parser.add_argument("--compose-file", type=Path, default=ROOT / "compose.205m05.yaml")
    parser.add_argument("--messages", type=int, default=10000)
    parser.add_argument("--rate", type=float, default=100.0)
    parser.add_argument("--concurrency", type=int, default=50)
    parser.add_argument("--event-rate", type=float, default=0.02)
    parser.add_argument("--device-type", choices=("all", "smart", "macro", "terminal"), default="all")
    parser.add_argument("--failure-delay-seconds", type=float, default=5.0)
    parser.add_argument("--restart-timeout-seconds", type=float, default=60.0)
    parser.add_argument("--persistence-wait-seconds", type=float, default=60.0)
    parser.add_argument("--output-dir", type=Path, default=ROOT / "ami_validation")
    args = parser.parse_args()
    if args.messages < 1 or args.rate <= 0 or args.concurrency < 1:
        parser.error("messages y concurrency deben ser positivos y rate debe ser mayor que cero")
    if args.messages / args.rate <= args.failure_delay_seconds:
        parser.error("La simulación debe durar más que failure-delay-seconds")
    if not 0 <= args.event_rate <= 1:
        parser.error("event-rate debe estar entre 0 y 1")
    if args.failure_delay_seconds < 0 or args.restart_timeout_seconds <= 0 or args.persistence_wait_seconds < 0:
        parser.error("Los tiempos deben ser válidos y el timeout de reinicio debe ser positivo")
    return args


def main() -> None:
    args = parse_args()
    compose_file = args.compose_file.resolve()
    if not compose_file.is_file():
        raise FileNotFoundError(f"No existe el Compose: {compose_file}")

    service, url = TARGETS[args.target]
    container_id = target_container(compose_file, service)
    restart_count, running = container_state(container_id)
    if not running:
        raise RuntimeError(f"El contenedor {container_id[:12]} no está activo")

    simulator_command = [
        "docker", "exec", SIMULATOR_CONTAINER, "python", SIMULATOR_PATH,
        "--url", url,
        "--messages", str(args.messages),
        "--rate", str(args.rate),
        "--concurrency", str(args.concurrency),
        "--event-rate", str(args.event_rate),
        "--device-type", args.device_type,
        "--persistence-wait-seconds", str(args.persistence_wait_seconds),
    ]
    simulator = subprocess.Popen(
        simulator_command,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    wall_started = time.monotonic()
    time.sleep(args.failure_delay_seconds)
    if simulator.poll() is not None:
        stdout, stderr = simulator.communicate()
        raise RuntimeError(
            "La simulación terminó antes del fallo inducido. "
            f"stdout={stdout[-1000:]} stderr={stderr[-1000:]}"
        )

    # Kill PID 1 inside the container so its restart policy handles recovery.
    subprocess.run(
        ["docker", "exec", container_id, "sh", "-c", "kill -9 1"],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    restart_seconds = None
    restart_error = None
    try:
        restart_seconds = wait_for_restart(
            container_id, restart_count, args.restart_timeout_seconds
        )
    except (TimeoutError, subprocess.SubprocessError, OSError) as exc:
        restart_error = str(exc)
    elapsed_until_restart = time.monotonic() - wall_started
    simulation_timeout = max(
        300.0,
        2 * args.messages / args.rate
        + args.persistence_wait_seconds
        + args.restart_timeout_seconds
        + 120,
    )
    stdout, stderr = simulator.communicate(timeout=simulation_timeout)
    if simulator.returncode != 0:
        raise RuntimeError(f"Falló la simulación: {stderr[-4000:]}")
    metrics = json.loads(stdout)

    report = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "experiment": "induced_node_failure",
        "target": args.target,
        "failed_service": service,
        "container_id": container_id[:12],
        "recovered": restart_seconds is not None,
        "restart_seconds": round(restart_seconds, 3) if restart_seconds is not None else None,
        "restart_error": restart_error,
        "elapsed_until_restart_seconds": round(elapsed_until_restart, 3),
        "configuration": {
            "messages": args.messages,
            "rate_per_second": args.rate,
            "concurrency": args.concurrency,
            "event_rate": args.event_rate,
            "device_type": args.device_type,
        },
        "ingestion_metrics": metrics,
    }
    args.output_dir.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    output_path = args.output_dir / f"node_failure_{args.target}_{timestamp}.json"
    with output_path.open("x", encoding="utf-8") as output:
        json.dump(report, output, ensure_ascii=False, indent=2)
        output.write("\n")
    print(json.dumps({"report": str(output_path), "recovered": report["recovered"],
                      "restart_seconds": report["restart_seconds"],
                      "success_rate_pct": metrics["success_rate_pct"],
                      "database_persistence_rate_pct": metrics["database_persistence_rate_pct"]},
                     ensure_ascii=False, indent=2))
    if restart_error:
        raise RuntimeError(
            f"Se guardó el resultado, pero el servicio no confirmó su reinicio: {restart_error}"
        )


if __name__ == "__main__":
    main()
