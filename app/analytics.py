from time import perf_counter

import psycopg
from psycopg.rows import dict_row

from app.settings import DATABASE_URL


MONTHLY_BALANCE_SQL = """
WITH energia_dispositivo_mes AS (
    SELECT
        date_trunc('month', ts)::date AS mes_inicio,
        transformer_id,
        meter_id,
        MAX(energia_acumulada_kwh) - MIN(energia_acumulada_kwh) AS energia_kwh
    FROM lecturas
    GROUP BY date_trunc('month', ts)::date, transformer_id, meter_id
),
macros_mensuales AS (
    SELECT
        energia.mes_inicio,
        transformador.circuit_id,
        transformador.transformer_id,
        energia.energia_kwh AS energia_inyectada_kwh
    FROM transformadores AS transformador
    JOIN energia_dispositivo_mes AS energia
      ON energia.transformer_id = transformador.transformer_id
     AND energia.meter_id = transformador.macromedidor_id
),
medidores_mensuales AS (
    SELECT
        energia.mes_inicio,
        medidor.transformer_id,
        SUM(energia.energia_kwh) AS energia_registrada_medidores_kwh
    FROM medidores AS medidor
    JOIN energia_dispositivo_mes AS energia
      ON energia.meter_id = medidor.meter_id
     AND energia.transformer_id = medidor.transformer_id
    GROUP BY energia.mes_inicio, medidor.transformer_id
),
balance AS (
    SELECT
        macro.mes_inicio,
        macro.circuit_id,
        macro.transformer_id,
        macro.energia_inyectada_kwh,
        COALESCE(medidores.energia_registrada_medidores_kwh, 0)
            AS energia_registrada_medidores_kwh,
        macro.energia_inyectada_kwh
            - COALESCE(medidores.energia_registrada_medidores_kwh, 0)
            AS perdidas_totales_kwh,
        CASE
            WHEN macro.energia_inyectada_kwh > 0 THEN
                100 * (
                    macro.energia_inyectada_kwh
                    - COALESCE(medidores.energia_registrada_medidores_kwh, 0)
                ) / macro.energia_inyectada_kwh
            ELSE NULL
        END AS porcentaje_perdidas
    FROM macros_mensuales AS macro
    LEFT JOIN medidores_mensuales AS medidores
      ON medidores.mes_inicio = macro.mes_inicio
     AND medidores.transformer_id = macro.transformer_id
)
SELECT
    balance.mes_inicio,
    balance.circuit_id,
    balance.transformer_id,
    ROUND(balance.energia_inyectada_kwh::numeric, 2) AS energia_inyectada_kwh,
    ROUND(balance.energia_registrada_medidores_kwh::numeric, 2)
        AS energia_registrada_medidores_kwh,
    ROUND(balance.perdidas_totales_kwh::numeric, 2) AS perdidas_totales_kwh,
    ROUND(balance.porcentaje_perdidas::numeric, 2) AS porcentaje_perdidas,
    referencia.clasificacion_analitica AS clasificacion_referencia,
    CASE
        WHEN referencia.transformer_id IS NULL THEN NULL
        ELSE
            ABS(balance.energia_inyectada_kwh::numeric
                - referencia.energia_inyectada_kwh) <= 0.01
            AND ABS(balance.energia_registrada_medidores_kwh::numeric
                    - referencia.energia_registrada_medidores_kwh) <= 0.01
            AND ABS(balance.perdidas_totales_kwh::numeric
                    - referencia.perdidas_totales_kwh) <= 0.01
            AND ABS(balance.porcentaje_perdidas::numeric
                    - referencia.porcentaje_perdidas) <= 0.01
    END AS coincide_con_referencia
FROM balance
LEFT JOIN balance_referencia AS referencia
  ON referencia.mes = EXTRACT(MONTH FROM balance.mes_inicio)::integer
 AND referencia.circuit_id = balance.circuit_id
 AND referencia.transformer_id = balance.transformer_id
ORDER BY balance.mes_inicio, balance.circuit_id, balance.transformer_id
"""


def calculate_monthly_balance(implementation: str) -> dict:
    started_at = perf_counter()
    with psycopg.connect(DATABASE_URL, row_factory=dict_row) as connection:
        rows = connection.execute(MONTHLY_BALANCE_SQL).fetchall()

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
