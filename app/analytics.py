from decimal import Decimal, ROUND_HALF_UP
from time import perf_counter

import psycopg
from psycopg.rows import dict_row

from app.settings import RELATIONAL_DATABASE_URL, TIMESERIES_DATABASE_URL


MONTHLY_ENERGY_SQL = """
SELECT date_trunc('month', ts)::date AS mes_inicio,
       transformer_id, meter_id,
       -- Samples are 30 seconds apart: kW * 30 / 3600 gives kWh.
       SUM(potencia_activa_kw::numeric) / 120 AS energia_kwh
FROM lecturas
GROUP BY date_trunc('month', ts)::date, transformer_id, meter_id
ORDER BY mes_inicio, transformer_id, meter_id
"""


def _rounded(value):
    if value is None:
        return None
    return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def calculate_monthly_balance(implementation: str) -> dict:
    """Integrate 30-second active-power samples and join relational catalog data."""
    started_at = perf_counter()
    with psycopg.connect(TIMESERIES_DATABASE_URL, row_factory=dict_row) as connection:
        energy_rows = connection.execute(MONTHLY_ENERGY_SQL).fetchall()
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

    transformer_by_id = {row["transformer_id"]: row for row in transformers}
    meters_by_transformer = {}
    for meter in meters:
        meters_by_transformer.setdefault(meter["transformer_id"], set()).add(meter["meter_id"])
    energy_by_device = {
        (row["mes_inicio"], row["transformer_id"], row["meter_id"]): row["energia_kwh"]
        for row in energy_rows
    }
    energy_by_month_transformer = {}
    for (month, transformer_id, meter_id), energy in energy_by_device.items():
        energy_by_month_transformer.setdefault((month, transformer_id), {})[meter_id] = energy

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

    elapsed_ms = round((perf_counter() - started_at) * 1000, 2)
    compared_rows = [row for row in results if row["coincide_con_referencia"] is not None]
    matched_rows = sum(row["coincide_con_referencia"] is True for row in compared_rows)
    return {
        "implementation": implementation,
        "rows_returned": len(results),
        "reference_rows_compared": len(compared_rows),
        "reference_rows_missing": len(results) - len(compared_rows),
        "reference_rows_matched": matched_rows,
        "elapsed_ms": elapsed_ms,
        "results": results,
    }
