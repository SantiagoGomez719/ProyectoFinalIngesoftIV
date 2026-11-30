from datetime import date
from decimal import Decimal, ROUND_HALF_UP
from time import perf_counter

import psycopg
from psycopg.rows import dict_row

from app.settings import (
    CRITICAL_LOSS_PERCENT,
    CRITICAL_PERSISTENCE_MONTHS,
    HISTORICAL_YEAR,
    RELATIONAL_DATABASE_URL,
    TIMESERIES_DATABASE_URL,
)


MONTHLY_ENERGY_SQL = """
SELECT date_trunc('month', ts)::date AS mes_inicio,
       transformer_id, meter_id,
       -- Samples are 30 seconds apart: kW * 30 / 3600 gives kWh.
       SUM(potencia_activa_kw::numeric) / 120 AS energia_kwh
FROM lecturas
GROUP BY date_trunc('month', ts)::date, transformer_id, meter_id
ORDER BY mes_inicio, transformer_id, meter_id
"""

SINGLE_MONTH_ENERGY_SQL = """
SELECT date_trunc('month', ts)::date AS mes_inicio,
       transformer_id, meter_id,
       -- Samples are 30 seconds apart: kW * 30 / 3600 gives kWh.
       SUM(potencia_activa_kw::numeric) / 120 AS energia_kwh
FROM lecturas
WHERE ts >= %s AND ts < %s
GROUP BY date_trunc('month', ts)::date, transformer_id, meter_id
ORDER BY mes_inicio, transformer_id, meter_id
"""


def _rounded(value):
    if value is None:
        return None
    return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _month_bounds(month_start: date) -> tuple[date, date]:
    if month_start.day != 1:
        raise ValueError("month_start debe ser el primer día del mes")
    if month_start.year != HISTORICAL_YEAR:
        raise ValueError(f"El conjunto histórico configurado corresponde a {HISTORICAL_YEAR}")
    if month_start.month == 12:
        next_month = date(month_start.year + 1, 1, 1)
    else:
        next_month = date(month_start.year, month_start.month + 1, 1)
    return month_start, next_month


def _fetch_catalog_data():
    with psycopg.connect(RELATIONAL_DATABASE_URL, row_factory=dict_row) as connection:
        transformers = connection.execute(
            "SELECT transformer_id, circuit_id, macromedidor_id FROM transformadores"
        ).fetchall()
        meters = connection.execute(
            "SELECT meter_id, transformer_id FROM medidores"
        ).fetchall()
        references = connection.execute(
            """SELECT mes, circuit_id, transformer_id, energia_inyectada_kwh,
                      energia_registrada_medidores_kwh, perdidas_totales_kwh,
                      porcentaje_perdidas, clasificacion_analitica
               FROM balance_referencia"""
        ).fetchall()
    return transformers, meters, references


def _build_balance_rows(energy_rows, transformers, meters, references) -> list[dict]:
    transformer_by_id = {row["transformer_id"]: row for row in transformers}
    meters_by_transformer = {}
    for meter in meters:
        meters_by_transformer.setdefault(meter["transformer_id"], set()).add(meter["meter_id"])
    energy_by_month_transformer = {}
    for row in energy_rows:
        month_key = (row["mes_inicio"], row["transformer_id"])
        energy_by_month_transformer.setdefault(month_key, {})[row["meter_id"]] = row["energia_kwh"]

    reference_by_key = {
        (row["mes"], row["transformer_id"]): row for row in references
    }
    results = []
    for (month, transformer_id), device_energy in sorted(energy_by_month_transformer.items()):
        transformer = transformer_by_id.get(transformer_id)
        if transformer is None:
            continue
        injected = device_energy.get(transformer["macromedidor_id"])
        if injected is None:
            continue
        registered = sum(
            (device_energy.get(meter_id) or 0)
            for meter_id in meters_by_transformer.get(transformer_id, ())
        )
        losses = injected - registered
        percentage = (100 * losses / injected) if injected > 0 else None
        rounded_injected = _rounded(injected)
        rounded_registered = _rounded(registered)
        rounded_losses = _rounded(losses)
        rounded_percentage = _rounded(percentage)
        reference = reference_by_key.get((month.month, transformer_id))
        matches = None
        if reference is not None:
            comparisons = (
                (rounded_injected, reference["energia_inyectada_kwh"]),
                (rounded_registered, reference["energia_registrada_medidores_kwh"]),
                (rounded_losses, reference["perdidas_totales_kwh"]),
                (rounded_percentage, reference["porcentaje_perdidas"]),
            )
            matches = all(
                value is not None and expected is not None
                and abs(Decimal(str(value)) - Decimal(expected)) <= Decimal("0.01")
                for value, expected in comparisons
            )
        results.append({
            "mes_inicio": month,
            "circuit_id": transformer["circuit_id"],
            "transformer_id": transformer_id,
            "energia_inyectada_kwh": rounded_injected,
            "energia_registrada_medidores_kwh": rounded_registered,
            "perdidas_totales_kwh": rounded_losses,
            "porcentaje_perdidas": rounded_percentage,
            "clasificacion_referencia": reference["clasificacion_analitica"] if reference else None,
            "coincide_con_referencia": matches,
        })
    return results


def _build_response(implementation: str, rows: list[dict], started_at: float) -> dict:
    elapsed_ms = round((perf_counter() - started_at) * 1000, 2)
    compared_rows = [row for row in rows if row["coincide_con_referencia"] is not None]
    matched_rows = sum(row["coincide_con_referencia"] is True for row in compared_rows)
    return {
        "implementation": implementation,
        "rows_returned": len(rows),
        "reference_rows_compared": len(compared_rows),
        "reference_rows_missing": len(rows) - len(compared_rows),
        "reference_rows_matched": matched_rows,
        "elapsed_ms": elapsed_ms,
        "results": rows,
    }


def _as_date(value) -> date:
    return value if isinstance(value, date) else date.fromisoformat(str(value)[:10])


def classify_balance_results(rows: list[dict]) -> dict:
    """Flag monthly loss threshold crossings and sustained transformer/circuit loss."""
    threshold = Decimal(str(CRITICAL_LOSS_PERCENT))
    persistence_months = CRITICAL_PERSISTENCE_MONTHS
    if threshold <= 0 or threshold > 100:
        raise ValueError("CRITICAL_LOSS_PERCENT debe estar entre 0 y 100")
    if persistence_months < 1 or persistence_months > 12:
        raise ValueError("CRITICAL_PERSISTENCE_MONTHS debe estar entre 1 y 12")

    classified_rows = [dict(row) for row in rows]
    by_transformer: dict[str, dict[int, dict]] = {}
    circuit_months: dict[tuple[int, str], dict[str, Decimal]] = {}

    for row in classified_rows:
        month = _as_date(row["mes_inicio"])
        transformer_id = row["transformer_id"]
        by_transformer.setdefault(transformer_id, {})[month.month] = row
        injected = row.get("energia_inyectada_kwh")
        registered = row.get("energia_registrada_medidores_kwh")
        if injected is None or registered is None:
            continue
        key = (month.month, row["circuit_id"])
        totals = circuit_months.setdefault(
            key,
            {"energia_inyectada_kwh": Decimal(0), "energia_registrada_medidores_kwh": Decimal(0)},
        )
        totals["energia_inyectada_kwh"] += Decimal(str(injected))
        totals["energia_registrada_medidores_kwh"] += Decimal(str(registered))

    for month_rows in by_transformer.values():
        consecutive = 0
        for month_number in range(1, 13):
            row = month_rows.get(month_number)
            if row is None:
                consecutive = 0
                continue
            percentage = row.get("porcentaje_perdidas")
            exceeds = percentage is not None and Decimal(str(percentage)) >= threshold
            consecutive = consecutive + 1 if exceeds else 0
            row["supera_umbral_mensual"] = bool(exceeds)
            row["meses_consecutivos_sobre_umbral"] = consecutive
            row["es_critico_continuo"] = consecutive >= persistence_months

    circuit_results = []
    by_circuit: dict[str, dict[int, dict]] = {}
    for (month_number, circuit_id), totals in sorted(circuit_months.items()):
        injected = totals["energia_inyectada_kwh"]
        registered = totals["energia_registrada_medidores_kwh"]
        losses = injected - registered
        percentage = (losses * 100 / injected) if injected > 0 else None
        month_start = date(HISTORICAL_YEAR, month_number, 1)
        circuit_row = {
            "mes_inicio": month_start,
            "circuit_id": circuit_id,
            "energia_inyectada_kwh": _rounded(injected),
            "energia_registrada_medidores_kwh": _rounded(registered),
            "perdidas_totales_kwh": _rounded(losses),
            "porcentaje_perdidas": _rounded(percentage),
        }
        by_circuit.setdefault(circuit_id, {})[month_number] = circuit_row
        circuit_results.append(circuit_row)

    for month_rows in by_circuit.values():
        consecutive = 0
        for month_number in range(1, 13):
            row = month_rows.get(month_number)
            if row is None:
                consecutive = 0
                continue
            percentage = row["porcentaje_perdidas"]
            exceeds = percentage is not None and percentage >= threshold
            consecutive = consecutive + 1 if exceeds else 0
            row["supera_umbral_mensual"] = bool(exceeds)
            row["meses_consecutivos_sobre_umbral"] = consecutive
            row["es_critico_continuo"] = consecutive >= persistence_months

    critical_transformers = [
        {
            "transformer_id": row["transformer_id"],
            "circuit_id": row["circuit_id"],
            "mes_inicio": row["mes_inicio"],
            "porcentaje_perdidas": row["porcentaje_perdidas"],
            "meses_consecutivos_sobre_umbral": row["meses_consecutivos_sobre_umbral"],
        }
        for row in classified_rows
        if row["es_critico_continuo"]
    ]
    critical_circuits = [row for row in circuit_results if row["es_critico_continuo"]]
    return {
        "results": classified_rows,
        "circuit_results": circuit_results,
        "critical_transformers": critical_transformers,
        "critical_circuits": critical_circuits,
        "critical_loss_percent_threshold": threshold,
        "critical_persistence_months": persistence_months,
    }


def _build_classified_response(implementation: str, rows: list[dict], started_at: float) -> dict:
    classification = classify_balance_results(rows)
    response = _build_response(implementation, classification["results"], started_at)
    response.update({key: value for key, value in classification.items() if key != "results"})
    return response


def calculate_monthly_balance(implementation: str) -> dict:
    """Synchronous full-year balance used by the monolithic baseline."""
    started_at = perf_counter()
    with psycopg.connect(TIMESERIES_DATABASE_URL, row_factory=dict_row) as connection:
        energy_rows = connection.execute(MONTHLY_ENERGY_SQL).fetchall()
    transformers, meters, references = _fetch_catalog_data()
    rows = _build_balance_rows(energy_rows, transformers, meters, references)
    return _build_classified_response(implementation, rows, started_at)


def calculate_month_balance(month_start: date) -> dict:
    """Calculate one partition-bounded month for a distributed analytics task."""
    started_at = perf_counter()
    month_start, next_month = _month_bounds(month_start)
    with psycopg.connect(TIMESERIES_DATABASE_URL, row_factory=dict_row) as connection:
        energy_rows = connection.execute(
            SINGLE_MONTH_ENERGY_SQL, (month_start, next_month)
        ).fetchall()
    transformers, meters, references = _fetch_catalog_data()
    rows = _build_balance_rows(energy_rows, transformers, meters, references)
    return _build_classified_response("distributed", rows, started_at)
