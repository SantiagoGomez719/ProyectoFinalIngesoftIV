"""Runs a balanced monolith/distributed ingestion comparison on 205m05."""

from __future__ import annotations

import argparse
import json
import statistics
import subprocess
import threading
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SIMULATOR_IN_CONTAINER = "/app/simulador-ami/simulador_medidores.py"
CONTAINERS = {
    "monolith": ("ami_monolith", "ami_pg", "ami_relational"),
    "distributed": (
        "ami_distributed_api",
        "ami_distributed_worker",
        "ami_rabbitmq",
        "ami_distributed_analytics_scheduler",
        "ami_distributed_analytics_dispatcher",
        "ami_distributed_analytics_worker",
        "ami_monitoring",
        "ami_pg",
        "ami_relational",
    ),
    "historical_monolith": ("ami_monolith", "ami_pg", "ami_relational"),
    "historical_distributed": (
        "ami_distributed_api",
        "ami_distributed_analytics_scheduler",
        "ami_distributed_analytics_dispatcher",
        "ami_distributed_analytics_worker",
        "ami_monitoring",
        "ami_rabbitmq",
        "ami_pg",
        "ami_relational",
    ),
}


def parse_bytes(value: str) -> int:
    number, unit = value.strip().split(maxsplit=1) if " " in value.strip() else ("", "")
    if not number:
        split_at = next((i for i, char in enumerate(value) if not (char.isdigit() or char == ".")), len(value))
        number, unit = value[:split_at], value[split_at:]
    scales = {
        "B": 1,
        "kB": 1000,
        "KB": 1000,
        "KiB": 1024,
        "MB": 1000**2,
        "MiB": 1024**2,
        "GB": 1000**3,
        "GiB": 1024**3,
        "TB": 1000**4,
        "TiB": 1024**4,
    }
    unit = unit.strip()
    if unit not in scales:
        raise ValueError(f"Unidad de memoria de docker stats no reconocida: {value}")
    return int(float(number) * scales[unit])


def docker_stats() -> dict[str, tuple[float, int]]:
    completed = subprocess.run(
        [
            "docker",
            "stats",
            "--no-stream",
            "--format",
            "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}",
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
    )
    values = {}
    for line in completed.stdout.splitlines():
        parts = line.split("\t")
        if len(parts) != 3:
            continue
        name, cpu, memory = parts
        used_memory = memory.split("/", maxsplit=1)[0].strip()
        values[name] = (float(cpu.rstrip("%")), parse_bytes(used_memory))
    return values


class ResourceSampler:
    def __init__(self, implementation: str) -> None:
        self.containers = CONTAINERS[implementation]
        self.samples: list[tuple[float, int]] = []
        self.sampled_containers: set[str] = set()
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._sample, daemon=True)

    def _sample(self) -> None:
        while not self.stop_event.is_set():
            try:
                stats = docker_stats()
                names = {
                    name
                    for name in stats
                    if any(
                        name == container
                        or f"-{container}-" in name
                        or name.startswith(f"{container}-")
                        for container in self.containers
                    )
                }
                present = [stats[name] for name in names]
                if present:
                    self.sampled_containers.update(names)
                    self.samples.append(
                        (sum(item[0] for item in present), sum(item[1] for item in present))
                    )
            except (OSError, subprocess.SubprocessError, ValueError):
                pass
            self.stop_event.wait(1)

    def __enter__(self) -> "ResourceSampler":
        self.thread.start()
        return self

    def __exit__(self, *_exc) -> None:
        self.stop_event.set()
        self.thread.join(timeout=12)

    def summary(self) -> dict:
        if not self.samples:
            raise RuntimeError("No se pudieron obtener muestras de docker stats")
        cpu = [sample[0] for sample in self.samples]
        memory = [sample[1] for sample in self.samples]
        return {
            "containers": sorted(self.sampled_containers),
            "samples": len(self.samples),
            "cpu_mean_pct_sum": round(statistics.fmean(cpu), 2),
            "cpu_peak_pct_sum": round(max(cpu), 2),
            "memory_mean_bytes_sum": round(statistics.fmean(memory)),
            "memory_peak_bytes_sum": max(memory),
        }


def run_simulation(args: argparse.Namespace, implementation: str, repetition: int) -> dict:
    url = (
        "http://127.0.0.1:8000/telemetry"
        if implementation == "monolith"
        else "http://ami_distributed_api:8001/telemetry"
    )
    command = [
        "docker",
        "exec",
        "ami_monolith",
        "python",
        SIMULATOR_IN_CONTAINER,
        "--url",
        url,
        "--messages",
        str(args.messages),
        "--rate",
        str(args.rate),
        "--concurrency",
        str(args.concurrency),
        "--event-rate",
        str(args.event_rate),
        "--device-type",
        args.device_type,
        "--persistence-wait-seconds",
        str(args.persistence_wait_seconds),
        "--seed",
        str(args.seed),
    ]
    with ResourceSampler(implementation) as sampler:
        completed = subprocess.run(
            command,
            check=False,
            stdout=subprocess.PIPE,
            text=True,
        )
    if completed.returncode:
        raise RuntimeError(
            f"Falló {implementation} en repetición {repetition} "
            f"con código {completed.returncode}; revisa el error mostrado arriba."
        )
    result = json.loads(completed.stdout)
    result["repetition"] = repetition
    result["resource_usage"] = sampler.summary()
    return result


def mean(results: list[dict], key: str) -> float:
    return round(statistics.fmean(item[key] for item in results), 3)


def summarize(results: list[dict]) -> dict:
    return {
        "runs": len(results),
        "http_success_rate_pct_mean": mean(results, "success_rate_pct"),
        "database_persistence_rate_pct_mean": mean(results, "database_persistence_rate_pct"),
        "throughput_success_per_second_mean": mean(results, "throughput_success_per_second"),
        "latency_mean_ms_mean": mean(results, "latency_mean_ms"),
        "latency_p95_ms_mean": mean(results, "latency_p95_ms"),
        "cpu_mean_pct_sum_mean": round(
            statistics.fmean(item["resource_usage"]["cpu_mean_pct_sum"] for item in results), 2
        ),
        "cpu_peak_pct_sum_max": max(
            item["resource_usage"]["cpu_peak_pct_sum"] for item in results
        ),
        "memory_mean_bytes_sum_mean": round(
            statistics.fmean(item["resource_usage"]["memory_mean_bytes_sum"] for item in results)
        ),
        "memory_peak_bytes_sum_max": max(
            item["resource_usage"]["memory_peak_bytes_sum"] for item in results
        ),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Compara la ingesta AMI con igual carga y mide recursos de Docker"
    )
    parser.add_argument("--messages", type=int, default=10000)
    parser.add_argument("--rate", type=float, default=100.0)
    parser.add_argument("--concurrency", type=int, default=50)
    parser.add_argument("--event-rate", type=float, default=0.02)
    parser.add_argument("--device-type", choices=("all", "smart", "macro", "terminal"), default="all")
    parser.add_argument("--persistence-wait-seconds", type=float, default=60.0)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output-dir", type=Path, default=ROOT / "ami_validation")
    args = parser.parse_args()
    if args.messages < 1 or args.concurrency < 1 or args.repetitions < 1:
        parser.error("messages, concurrency y repetitions deben ser positivos")
    if args.rate < 0 or args.persistence_wait_seconds < 0:
        parser.error("rate y persistence-wait-seconds no pueden ser negativos")
    if not 0 <= args.event_rate <= 1:
        parser.error("event-rate debe estar entre 0 y 1")
    return args


def main() -> None:
    args = parse_args()
    # Alternate order per round to reduce first-run/cache bias.
    outcomes = {"monolith": [], "distributed": []}
    for repetition in range(1, args.repetitions + 1):
        order = ("monolith", "distributed") if repetition % 2 else ("distributed", "monolith")
        for implementation in order:
            print(
                f"Ejecutando {implementation}, repetición {repetition}/{args.repetitions}",
                flush=True,
            )
            outcomes[implementation].append(run_simulation(args, implementation, repetition))

    report = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "configuration": {
            "messages": args.messages,
            "rate_per_second": args.rate,
            "concurrency": args.concurrency,
            "event_rate": args.event_rate,
            "device_type": args.device_type,
            "persistence_wait_seconds": args.persistence_wait_seconds,
            "repetitions": args.repetitions,
            "seed": args.seed,
            "order": "alternating per repetition",
        },
        "summary": {name: summarize(results) for name, results in outcomes.items()},
        "runs": outcomes,
    }
    args.output_dir.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    output_path = args.output_dir / f"ingestion_comparison_{timestamp}.json"
    with output_path.open("x", encoding="utf-8") as output:
        json.dump(report, output, ensure_ascii=False, indent=2)
        output.write("\n")
    report["output_file"] = str(output_path)
    print(json.dumps({"summary": report["summary"], "output_file": str(output_path)}, indent=2))


if __name__ == "__main__":
    main()
