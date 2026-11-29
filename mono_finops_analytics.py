# -*- coding: utf-8 -*-
"""mono-finops-analytics

Original file is located at
    https://colab.research.google.com/embedded/projects/mono-finops-bq/locations/southamerica-east1/repositories/fe6c2c64-0e55-48c0-909c-f986b85c8d4c
"""

# @title 1. Parâmetros do TCC, Autenticação Nativa (BigQuery Studio) e Catálogo de Projetos
import os
import re
import math
import json
import numpy as np
import pandas as pd
import google.auth
from google.cloud import bigquery

# ==============================================================================
# 1. Parâmetros de Execução
# ==============================================================================
BILLING_PROJECT_ID = "mono-finops-bq"
BQ_REGION = "region-us"
DAYS_INTERVAL = 90
TIMEZONE = "America/Sao_Paulo"

# Deixe "" se quiser usar apenas tabelas temporárias de sessão (_SESSION)
OUTPUT_BQ_DATASET = "tb_finops_resultados" #tb_finops_resultados

PRICE_ONDEMAND_PER_TIB = 6.25
PRICE_ENTERPRISE_AUTOSCALE_SLOT_HOUR = 0.06
PRICE_ENTERPRISE_COMMIT_1YR_SLOT_HOUR = 0.048
PRICE_ENTERPRISE_COMMIT_3YR_SLOT_HOUR = 0.036
USD_TO_BRL = 6.1018

# ==============================================================================
# 2. Autenticação Nativa do BigQuery Studio (Application Default Credentials)
# ==============================================================================
creds, default_project = google.auth.default()
EXEC_PROJECT_ID = BILLING_PROJECT_ID.strip() or default_project
bq_client = bigquery.Client(project=EXEC_PROJECT_ID, credentials=creds)

print(f"Autenticado nativamente no BigQuery Studio!")
print(f"Projeto Executor (FinOps): {EXEC_PROJECT_ID}")
print(f"Região: {BQ_REGION} | Janela: {DAYS_INTERVAL} dias | Fuso: {TIMEZONE}")

# ==============================================================================
# 3. Catálogo dos Projetos do Experimento TCC
# ==============================================================================
TCC_PROJECTS_LIST = [
    "mono-finops-adhoc",
    "mono-finops-etl",
    "mono-finops-enterprise",
    "mono-finops-bq",
]

def classify_workload_profile(project_id: str) -> str:
    pid = str(project_id).lower().strip()
    if "adhoc" in pid:
        return "1_Adhoc_Exploratorio"
    if any(k in pid for k in ["etl", "misto", "mix"]):
        return "2_Misto_ETL"
    if any(k in pid for k in ["enterprise", "estavel", "prd"]):
        return "3_Enterprise_Continuo"
    if "finops" in pid:
        return "4_Governanca_FinOps"
    return "5_Outros"

df_projects = pd.DataFrame([
    {"project_id": pid, "status": "Ativo", "perfil_workload": classify_workload_profile(pid)}
    for pid in TCC_PROJECTS_LIST
])

print(f"\nCatálogo carregado com {len(df_projects)} projetos:")
display(df_projects)

# @title 2. Motor Analítico Server-Side
from dataclasses import dataclass
from typing import List, Dict, Optional, Tuple

@dataclass
class PricingConfig:
    region: str = "region-us"
    ondemand_price_per_tib: float = PRICE_ONDEMAND_PER_TIB
    enterprise_autoscaling_slot_hour: float = PRICE_ENTERPRISE_AUTOSCALE_SLOT_HOUR
    enterprise_commit_1yr_slot_hour: float = PRICE_ENTERPRISE_COMMIT_1YR_SLOT_HOUR
    enterprise_commit_3yr_slot_hour: float = PRICE_ENTERPRISE_COMMIT_3YR_SLOT_HOUR

def get_jobs_extraction_sql(project_id: str, days_interval: int = 90, region: str = "region-us") -> str:
    return f"""
    SELECT
      '{project_id}' AS project_id,
      job_id,
      start_time,
      end_time,
      COALESCE(total_bytes_billed, 0) AS total_bytes_billed,
      COALESCE(total_slot_ms, 0) AS total_slot_ms,
      SAFE_DIVIDE(
        COALESCE(total_slot_ms, 0),
        GREATEST(TIMESTAMP_DIFF(end_time, start_time, MILLISECOND), 1000)
      ) AS req_slots
    FROM `{project_id}`.`{region}`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
    WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {int(days_interval)} DAY)
      AND job_type = 'QUERY'
      AND state = 'DONE'
      AND end_time IS NOT NULL
      AND COALESCE(total_slot_ms, 0) >= 0
    """

def build_staging_jobs_union_sql(accessible_projects: List[str], days_interval: int = 90, region: str = "region-us") -> str:
    return "\nUNION ALL\n".join(
        get_jobs_extraction_sql(pid, days_interval=days_interval, region=region)
        for pid in sorted(set(accessible_projects))
    )

def build_step1_financial_comparison_sql(staging_table_fqn: str, pricing: PricingConfig = PricingConfig()) -> str:
    return f"""
    WITH
    project_raw_totals AS (
      SELECT
        project_id,
        COUNT(1) AS total_queries,
        SUM(total_bytes_billed) / POW(1024, 4) AS tib_faturados,
        (SUM(total_bytes_billed) / POW(1024, 4)) * {pricing.ondemand_price_per_tib} AS custo_ondemand_usd,
        SUM(total_slot_ms) / 3600000.0 AS slot_horas_consumidas,
        (SUM(total_slot_ms) / 3600000.0) * {pricing.enterprise_autoscaling_slot_hour} AS custo_autoscaling_exato_usd
      FROM {staging_table_fqn}
      GROUP BY project_id
    ),
    raw_events AS (
      SELECT project_id, TIMESTAMP_TRUNC(start_time, SECOND) AS ts, SUM(req_slots) AS delta_slots
      FROM {staging_table_fqn} WHERE req_slots > 0 GROUP BY project_id, ts
      UNION ALL
      SELECT project_id, TIMESTAMP_TRUNC(end_time, SECOND) AS ts, -SUM(req_slots) AS delta_slots
      FROM {staging_table_fqn} WHERE req_slots > 0 GROUP BY project_id, ts
    ),
    agg_events AS (
      SELECT project_id, ts, SUM(delta_slots) AS net_delta FROM raw_events GROUP BY project_id, ts
    ),
    concurrency_curve AS (
      SELECT
        project_id, ts,
        GREATEST(0.0, SUM(net_delta) OVER (PARTITION BY project_id ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)) AS concurrent_slots,
        COALESCE(TIMESTAMP_DIFF(LEAD(ts) OVER (PARTITION BY project_id ORDER BY ts), ts, SECOND), 0) AS duration_sec
      FROM agg_events
    ),
    active_intervals AS (
      SELECT
        project_id,
        concurrent_slots,
        duration_sec,
        CEIL(concurrent_slots / 50.0) * 50.0 AS autoscale_step50_slots
      FROM concurrency_curve
      WHERE duration_sec > 0 AND duration_sec <= 86400 AND concurrent_slots > 0
    ),
    autoscaling_curve_cost AS (
      SELECT
        project_id,
        SUM(autoscale_step50_slots * duration_sec) / 3600.0 AS slot_horas_autoscaling_step50,
        (SUM(autoscale_step50_slots * duration_sec) / 3600.0) * {pricing.enterprise_autoscaling_slot_hour} AS custo_autoscaling_step50_usd
      FROM active_intervals GROUP BY project_id
    ),
    baseline_candidates AS (
      SELECT baseline_slots
      FROM UNNEST([50, 100, 150, 200, 250, 300, 400, 500, 600, 800, 1000, 1500, 2000, 3000, 4000, 5000]) AS baseline_slots
    ),
    hybrid_eval AS (
      SELECT
        a.project_id, b.baseline_slots,
        SUM(LEAST(a.concurrent_slots, CAST(b.baseline_slots AS FLOAT64)) * a.duration_sec) / 3600.0 AS base_covered_slot_hours,
        SUM(GREATEST(0.0, a.concurrent_slots - CAST(b.baseline_slots AS FLOAT64)) * a.duration_sec) / 3600.0 AS burst_slot_hours
      FROM active_intervals a CROSS JOIN baseline_candidates b GROUP BY a.project_id, b.baseline_slots
    ),
    hybrid_scored AS (
      SELECT
        h.project_id, h.baseline_slots, h.burst_slot_hours,
        SAFE_DIVIDE(h.base_covered_slot_hours, h.base_covered_slot_hours + h.burst_slot_hours) AS base_ratio,
        SAFE_DIVIDE(h.burst_slot_hours, h.base_covered_slot_hours + h.burst_slot_hours) AS burst_ratio
      FROM hybrid_eval h
    ),
    best_hybrid_per_project AS (
      SELECT
        s.project_id,
        s.baseline_slots AS baseline_otimo_slots,
        s.burst_slot_hours AS burst_slot_hours_acima_baseline,
        p.slot_horas_consumidas * (COALESCE(s.base_ratio, 0.80) * {pricing.enterprise_commit_1yr_slot_hour} + COALESCE(s.burst_ratio, 0.20) * {pricing.enterprise_autoscaling_slot_hour}) AS custo_baseline_autoscaling_1yr_usd,
        p.slot_horas_consumidas * (COALESCE(s.base_ratio, 0.80) * {pricing.enterprise_commit_3yr_slot_hour} + COALESCE(s.burst_ratio, 0.20) * {pricing.enterprise_autoscaling_slot_hour}) AS custo_baseline_autoscaling_3yr_usd,
        ROW_NUMBER() OVER (
          PARTITION BY s.project_id
          ORDER BY ABS(COALESCE(s.base_ratio, 0.0) - 0.80) ASC, s.baseline_slots ASC
        ) AS rn
      FROM hybrid_scored s JOIN project_raw_totals p ON p.project_id = s.project_id
    )
    SELECT
      p.project_id,
      p.total_queries,
      ROUND(p.tib_faturados, 4) AS tib_faturados,
      ROUND(p.custo_ondemand_usd, 2) AS custo_ondemand_usd,
      ROUND(p.slot_horas_consumidas, 2) AS slot_horas_consumidas,
      ROUND(p.custo_autoscaling_exato_usd, 2) AS custo_apenas_autoscaling_usd,
      ROUND(COALESCE(ac.custo_autoscaling_step50_usd, p.custo_autoscaling_exato_usd), 2) AS custo_autoscaling_degrau50_usd,
      COALESCE(bh.baseline_otimo_slots, 50) AS baseline_otimo_slots,
      ROUND(COALESCE(bh.burst_slot_hours_acima_baseline, 0.0), 2) AS burst_slot_hours_acima_baseline,
      ROUND(COALESCE(bh.custo_baseline_autoscaling_1yr_usd, p.custo_autoscaling_exato_usd * 0.80), 2) AS custo_baseline_autoscaling_1yr_usd,
      ROUND(COALESCE(bh.custo_baseline_autoscaling_3yr_usd, p.custo_autoscaling_exato_usd * 0.60), 2) AS custo_baseline_autoscaling_3yr_usd,
      ROUND(p.custo_ondemand_usd - p.custo_autoscaling_exato_usd, 2) AS economia_apenas_autoscaling_usd,
      ROUND(p.custo_ondemand_usd - LEAST(p.custo_autoscaling_exato_usd, COALESCE(bh.custo_baseline_autoscaling_1yr_usd, p.custo_autoscaling_exato_usd * 0.80)), 2) AS economia_maxima_slots_usd,
      CASE
        WHEN p.custo_ondemand_usd > 0 AND LEAST(p.custo_autoscaling_exato_usd, COALESCE(bh.custo_baseline_autoscaling_1yr_usd, p.custo_autoscaling_exato_usd)) < p.custo_ondemand_usd
        THEN TRUE ELSE FALSE
      END AS vale_a_pena_slots,
      CASE
        WHEN p.custo_ondemand_usd = 0 AND p.slot_horas_consumidas = 0 THEN 'SEM_CONSUMO'
        WHEN p.custo_autoscaling_exato_usd < p.custo_ondemand_usd THEN 'MIGRAR_SLOTS (Viavel em Autoscaling Puro e Baseline)'
        WHEN COALESCE(bh.custo_baseline_autoscaling_1yr_usd, p.custo_autoscaling_exato_usd) < p.custo_ondemand_usd THEN 'MIGRAR_SLOTS (Viavel com Baseline + Autoscaling)'
        ELSE 'MANTER_ONDEMAND (Custo por TiB menor que Slots)'
      END AS recomendacao_modelo
    FROM project_raw_totals p
    LEFT JOIN autoscaling_curve_cost ac ON ac.project_id = p.project_id
    LEFT JOIN best_hybrid_per_project bh ON bh.project_id = p.project_id AND bh.rn = 1
    ORDER BY custo_ondemand_usd DESC
    """

def build_step2_project_slots_sla_sql(staging_table_fqn: str, target_projects: Optional[List[str]] = None, timezone: str = "America/Sao_Paulo") -> str:
    filter_clause = ""
    if target_projects:
        quoted = ", ".join(f"'{p}'" for p in sorted(set(target_projects)))
        filter_clause = f"AND project_id IN ({quoted})"
    return f"""
    WITH
    raw_events AS (
      SELECT project_id, TIMESTAMP_TRUNC(start_time, SECOND) AS ts, SUM(req_slots) AS delta_slots
      FROM {staging_table_fqn} WHERE req_slots > 0 {filter_clause} GROUP BY project_id, ts
      UNION ALL
      SELECT project_id, TIMESTAMP_TRUNC(end_time, SECOND) AS ts, -SUM(req_slots) AS delta_slots
      FROM {staging_table_fqn} WHERE req_slots > 0 {filter_clause} GROUP BY project_id, ts
    ),
    agg_events AS (
      SELECT project_id, ts, SUM(delta_slots) AS net_delta FROM raw_events GROUP BY project_id, ts
    ),
    concurrency_curve AS (
      SELECT
        project_id, ts,
        GREATEST(0.0, SUM(net_delta) OVER (PARTITION BY project_id ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)) AS concurrent_slots,
        COALESCE(TIMESTAMP_DIFF(LEAD(ts) OVER (PARTITION BY project_id ORDER BY ts), ts, SECOND), 0) AS duration_sec
      FROM agg_events
    ),
    window_classified AS (
      SELECT
        project_id, concurrent_slots, duration_sec,
        CASE
          WHEN EXTRACT(DAYOFWEEK FROM ts AT TIME ZONE '{timezone}') IN (1, 7) THEN 'weekend'
          WHEN EXTRACT(HOUR FROM ts AT TIME ZONE '{timezone}') >= 8 AND EXTRACT(HOUR FROM ts AT TIME ZONE '{timezone}') < 19 THEN 'weekday_peak'
          ELSE 'weekday_offpeak'
        END AS time_window
      FROM concurrency_curve WHERE duration_sec > 0 AND duration_sec <= 86400 AND concurrent_slots > 0
    ),
    ordered_weights AS (
      SELECT
        project_id, time_window, concurrent_slots, duration_sec,
        SUM(duration_sec) OVER (PARTITION BY project_id, time_window ORDER BY concurrent_slots ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cum_duration,
        SUM(duration_sec) OVER (PARTITION BY project_id, time_window) AS total_window_duration
      FROM window_classified
    ),
    window_quantiles AS (
      SELECT
        project_id, time_window,
        CEIL(MAX(concurrent_slots)) AS sla_100_exact,
        CEIL(MIN(IF(cum_duration >= 0.99 * total_window_duration, concurrent_slots, NULL))) AS sla_99_exact,
        CEIL(MIN(IF(cum_duration >= 0.95 * total_window_duration, concurrent_slots, NULL))) AS sla_95_exact,
        CEIL(MIN(IF(cum_duration >= 0.80 * total_window_duration, concurrent_slots, NULL))) AS sla_80_exact
      FROM ordered_weights GROUP BY project_id, time_window
    ),
    pivoted AS (
      SELECT
        project_id,
        COALESCE(MAX(IF(time_window = 'weekday_peak', sla_100_exact, NULL)), 0) AS seg_sex_08_19h_sla100_exato,
        COALESCE(MAX(IF(time_window = 'weekday_peak', sla_99_exact, NULL)), 0) AS seg_sex_08_19h_sla99_exato,
        COALESCE(MAX(IF(time_window = 'weekday_peak', sla_95_exact, NULL)), 0) AS seg_sex_08_19h_sla95_exato,
        COALESCE(MAX(IF(time_window = 'weekday_peak', sla_80_exact, NULL)), 0) AS seg_sex_08_19h_sla80_exato,
        COALESCE(MAX(IF(time_window = 'weekday_offpeak', sla_100_exact, NULL)), 0) AS seg_sex_fora_08_19h_sla100_exato,
        COALESCE(MAX(IF(time_window = 'weekday_offpeak', sla_99_exact, NULL)), 0) AS seg_sex_fora_08_19h_sla99_exato,
        COALESCE(MAX(IF(time_window = 'weekday_offpeak', sla_95_exact, NULL)), 0) AS seg_sex_fora_08_19h_sla95_exato,
        COALESCE(MAX(IF(time_window = 'weekday_offpeak', sla_80_exact, NULL)), 0) AS seg_sex_fora_08_19h_sla80_exato,
        COALESCE(MAX(IF(time_window = 'weekend', sla_100_exact, NULL)), 0) AS fim_de_semana_sla100_exato,
        COALESCE(MAX(IF(time_window = 'weekend', sla_99_exact, NULL)), 0) AS fim_de_semana_sla99_exato,
        COALESCE(MAX(IF(time_window = 'weekend', sla_95_exact, NULL)), 0) AS fim_de_semana_sla95_exato,
        COALESCE(MAX(IF(time_window = 'weekend', sla_80_exact, NULL)), 0) AS fim_de_semana_sla80_exato
      FROM window_quantiles GROUP BY project_id
    )
    SELECT
      project_id,
      CAST(seg_sex_08_19h_sla100_exato AS INT64) AS sla100_seg_sex_08_19h_exato,
      CAST(CEIL(seg_sex_08_19h_sla100_exato / 50.0) * 50 AS INT64) AS sla100_seg_sex_08_19h_slots,
      CAST(seg_sex_fora_08_19h_sla100_exato AS INT64) AS sla100_seg_sex_fora_08_19h_exato,
      CAST(CEIL(seg_sex_fora_08_19h_sla100_exato / 50.0) * 50 AS INT64) AS sla100_seg_sex_fora_08_19h_slots,
      CAST(fim_de_semana_sla100_exato AS INT64) AS sla100_fim_de_semana_exato,
      CAST(CEIL(fim_de_semana_sla100_exato / 50.0) * 50 AS INT64) AS sla100_fim_de_semana_slots,
      CAST(seg_sex_08_19h_sla99_exato AS INT64) AS sla99_seg_sex_08_19h_exato,
      CAST(CEIL(seg_sex_08_19h_sla99_exato / 50.0) * 50 AS INT64) AS sla99_seg_sex_08_19h_slots,
      CAST(seg_sex_fora_08_19h_sla99_exato AS INT64) AS sla99_seg_sex_fora_08_19h_exato,
      CAST(CEIL(seg_sex_fora_08_19h_sla99_exato / 50.0) * 50 AS INT64) AS sla99_seg_sex_fora_08_19h_slots,
      CAST(fim_de_semana_sla99_exato AS INT64) AS sla99_fim_de_semana_exato,
      CAST(CEIL(fim_de_semana_sla99_exato / 50.0) * 50 AS INT64) AS sla99_fim_de_semana_slots,
      CAST(seg_sex_08_19h_sla95_exato AS INT64) AS sla95_seg_sex_08_19h_exato,
      CAST(CEIL(seg_sex_08_19h_sla95_exato / 50.0) * 50 AS INT64) AS sla95_seg_sex_08_19h_slots,
      CAST(seg_sex_fora_08_19h_sla95_exato AS INT64) AS sla95_seg_sex_fora_08_19h_exato,
      CAST(CEIL(seg_sex_fora_08_19h_sla95_exato / 50.0) * 50 AS INT64) AS sla95_seg_sex_fora_08_19h_slots,
      CAST(fim_de_semana_sla95_exato AS INT64) AS sla95_fim_de_semana_exato,
      CAST(CEIL(fim_de_semana_sla95_exato / 50.0) * 50 AS INT64) AS sla95_fim_de_semana_slots,
      CAST(seg_sex_08_19h_sla80_exato AS INT64) AS sla80_seg_sex_08_19h_exato,
      CAST(CEIL(seg_sex_08_19h_sla80_exato / 50.0) * 50 AS INT64) AS sla80_seg_sex_08_19h_slots,
      CAST(seg_sex_fora_08_19h_sla80_exato AS INT64) AS sla80_seg_sex_fora_08_19h_exato,
      CAST(CEIL(seg_sex_fora_08_19h_sla80_exato / 50.0) * 50 AS INT64) AS sla80_seg_sex_fora_08_19h_slots,
      CAST(fim_de_semana_sla80_exato AS INT64) AS sla80_fim_de_semana_exato,
      CAST(CEIL(fim_de_semana_sla80_exato / 50.0) * 50 AS INT64) AS sla80_fim_de_semana_slots
    FROM pivoted ORDER BY sla100_seg_sex_08_19h_slots DESC
    """

def build_step3_group_slots_sla_sql(staging_table_fqn: str, project_to_group: Dict[str, str], timezone: str = "America/Sao_Paulo") -> str:
    mapping_structs = ",\n      ".join(
        f"STRUCT('{pid}' AS project_id, '{grp}' AS grupo_reserva)"
        for pid, grp in sorted(project_to_group.items())
    )
    return f"""
    WITH
    group_map AS (SELECT * FROM UNNEST([{mapping_structs}])),
    group_meta AS (
      SELECT grupo_reserva, COUNT(DISTINCT project_id) AS qtd_projetos, STRING_AGG(project_id, ', ' ORDER BY project_id) AS lista_projetos
      FROM group_map GROUP BY grupo_reserva
    ),
    raw_events AS (
      SELECT m.grupo_reserva, TIMESTAMP_TRUNC(j.start_time, SECOND) AS ts, SUM(j.req_slots) AS delta_slots
      FROM {staging_table_fqn} j INNER JOIN group_map m ON m.project_id = j.project_id
      WHERE j.req_slots > 0 GROUP BY m.grupo_reserva, ts
      UNION ALL
      SELECT m.grupo_reserva, TIMESTAMP_TRUNC(j.end_time, SECOND) AS ts, -SUM(j.req_slots) AS delta_slots
      FROM {staging_table_fqn} j INNER JOIN group_map m ON m.project_id = j.project_id
      WHERE j.req_slots > 0 GROUP BY m.grupo_reserva, ts
    ),
    agg_events AS (SELECT grupo_reserva, ts, SUM(delta_slots) AS net_delta FROM raw_events GROUP BY grupo_reserva, ts),
    concurrency_curve AS (
      SELECT
        grupo_reserva, ts,
        GREATEST(0.0, SUM(net_delta) OVER (PARTITION BY grupo_reserva ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)) AS concurrent_slots,
        COALESCE(TIMESTAMP_DIFF(LEAD(ts) OVER (PARTITION BY grupo_reserva ORDER BY ts), ts, SECOND), 0) AS duration_sec
      FROM agg_events
    ),
    window_classified AS (
      SELECT
        grupo_reserva, concurrent_slots, duration_sec,
        CASE
          WHEN EXTRACT(DAYOFWEEK FROM ts AT TIME ZONE '{timezone}') IN (1, 7) THEN 'weekend'
          WHEN EXTRACT(HOUR FROM ts AT TIME ZONE '{timezone}') >= 8 AND EXTRACT(HOUR FROM ts AT TIME ZONE '{timezone}') < 19 THEN 'weekday_peak'
          ELSE 'weekday_offpeak'
        END AS time_window
      FROM concurrency_curve WHERE duration_sec > 0 AND duration_sec <= 86400 AND concurrent_slots > 0
    ),
    ordered_weights AS (
      SELECT
        grupo_reserva, time_window, concurrent_slots, duration_sec,
        SUM(duration_sec) OVER (PARTITION BY grupo_reserva, time_window ORDER BY concurrent_slots ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cum_duration,
        SUM(duration_sec) OVER (PARTITION BY grupo_reserva, time_window) AS total_window_duration
      FROM window_classified
    ),
    window_quantiles AS (
      SELECT
        grupo_reserva, time_window,
        CEIL(MAX(concurrent_slots)) AS sla_100_exact,
        CEIL(MIN(IF(cum_duration >= 0.99 * total_window_duration, concurrent_slots, NULL))) AS sla_99_exact,
        CEIL(MIN(IF(cum_duration >= 0.95 * total_window_duration, concurrent_slots, NULL))) AS sla_95_exact,
        CEIL(MIN(IF(cum_duration >= 0.80 * total_window_duration, concurrent_slots, NULL))) AS sla_80_exact
      FROM ordered_weights GROUP BY grupo_reserva, time_window
    ),
    pivoted AS (
      SELECT
        grupo_reserva,
        COALESCE(MAX(IF(time_window = 'weekday_peak', sla_100_exact, NULL)), 0) AS seg_sex_08_19h_sla100_exato,
        COALESCE(MAX(IF(time_window = 'weekday_peak', sla_99_exact, NULL)), 0) AS seg_sex_08_19h_sla99_exato,
        COALESCE(MAX(IF(time_window = 'weekday_peak', sla_95_exact, NULL)), 0) AS seg_sex_08_19h_sla95_exato,
        COALESCE(MAX(IF(time_window = 'weekday_peak', sla_80_exact, NULL)), 0) AS seg_sex_08_19h_sla80_exato,
        COALESCE(MAX(IF(time_window = 'weekday_offpeak', sla_100_exact, NULL)), 0) AS seg_sex_fora_08_19h_sla100_exato,
        COALESCE(MAX(IF(time_window = 'weekday_offpeak', sla_99_exact, NULL)), 0) AS seg_sex_fora_08_19h_sla99_exato,
        COALESCE(MAX(IF(time_window = 'weekday_offpeak', sla_95_exact, NULL)), 0) AS seg_sex_fora_08_19h_sla95_exato,
        COALESCE(MAX(IF(time_window = 'weekday_offpeak', sla_80_exact, NULL)), 0) AS seg_sex_fora_08_19h_sla80_exato,
        COALESCE(MAX(IF(time_window = 'weekend', sla_100_exact, NULL)), 0) AS fim_de_semana_sla100_exato,
        COALESCE(MAX(IF(time_window = 'weekend', sla_99_exact, NULL)), 0) AS fim_de_semana_sla99_exato,
        COALESCE(MAX(IF(time_window = 'weekend', sla_95_exact, NULL)), 0) AS fim_de_semana_sla95_exato,
        COALESCE(MAX(IF(time_window = 'weekend', sla_80_exact, NULL)), 0) AS fim_de_semana_sla80_exato
      FROM window_quantiles GROUP BY grupo_reserva
    )
    SELECT
      gm.grupo_reserva, gm.qtd_projetos, gm.lista_projetos,
      CAST(COALESCE(p.seg_sex_08_19h_sla100_exato, 0) AS INT64) AS sla100_seg_sex_08_19h_exato,
      CAST(CEIL(COALESCE(p.seg_sex_08_19h_sla100_exato, 0) / 50.0) * 50 AS INT64) AS sla100_seg_sex_08_19h_slots,
      CAST(COALESCE(p.seg_sex_fora_08_19h_sla100_exato, 0) AS INT64) AS sla100_seg_sex_fora_08_19h_exato,
      CAST(CEIL(COALESCE(p.seg_sex_fora_08_19h_sla100_exato, 0) / 50.0) * 50 AS INT64) AS sla100_seg_sex_fora_08_19h_slots,
      CAST(COALESCE(p.fim_de_semana_sla100_exato, 0) AS INT64) AS sla100_fim_de_semana_exato,
      CAST(CEIL(COALESCE(p.fim_de_semana_sla100_exato, 0) / 50.0) * 50 AS INT64) AS sla100_fim_de_semana_slots,
      CAST(COALESCE(p.seg_sex_08_19h_sla99_exato, 0) AS INT64) AS sla99_seg_sex_08_19h_exato,
      CAST(CEIL(COALESCE(p.seg_sex_08_19h_sla99_exato, 0) / 50.0) * 50 AS INT64) AS sla99_seg_sex_08_19h_slots,
      CAST(COALESCE(p.seg_sex_fora_08_19h_sla99_exato, 0) AS INT64) AS sla99_seg_sex_fora_08_19h_exato,
      CAST(CEIL(COALESCE(p.seg_sex_fora_08_19h_sla99_exato, 0) / 50.0) * 50 AS INT64) AS sla99_seg_sex_fora_08_19h_slots,
      CAST(COALESCE(p.fim_de_semana_sla99_exato, 0) AS INT64) AS sla99_fim_de_semana_exato,
      CAST(CEIL(COALESCE(p.fim_de_semana_sla99_exato, 0) / 50.0) * 50 AS INT64) AS sla99_fim_de_semana_slots,
      CAST(COALESCE(p.seg_sex_08_19h_sla95_exato, 0) AS INT64) AS sla95_seg_sex_08_19h_exato,
      CAST(CEIL(COALESCE(p.seg_sex_08_19h_sla95_exato, 0) / 50.0) * 50 AS INT64) AS sla95_seg_sex_08_19h_slots,
      CAST(COALESCE(p.seg_sex_fora_08_19h_sla95_exato, 0) AS INT64) AS sla95_seg_sex_fora_08_19h_exato,
      CAST(CEIL(COALESCE(p.seg_sex_fora_08_19h_sla95_exato, 0) / 50.0) * 50 AS INT64) AS sla95_seg_sex_fora_08_19h_slots,
      CAST(COALESCE(p.fim_de_semana_sla95_exato, 0) AS INT64) AS sla95_fim_de_semana_exato,
      CAST(CEIL(COALESCE(p.fim_de_semana_sla95_exato, 0) / 50.0) * 50 AS INT64) AS sla95_fim_de_semana_slots,
      CAST(COALESCE(p.seg_sex_08_19h_sla80_exato, 0) AS INT64) AS sla80_seg_sex_08_19h_exato,
      CAST(CEIL(COALESCE(p.seg_sex_08_19h_sla80_exato, 0) / 50.0) * 50 AS INT64) AS sla80_seg_sex_08_19h_slots,
      CAST(COALESCE(p.seg_sex_fora_08_19h_sla80_exato, 0) AS INT64) AS sla80_seg_sex_fora_08_19h_exato,
      CAST(CEIL(COALESCE(p.seg_sex_fora_08_19h_sla80_exato, 0) / 50.0) * 50 AS INT64) AS sla80_seg_sex_fora_08_19h_slots,
      CAST(COALESCE(p.fim_de_semana_sla80_exato, 0) AS INT64) AS sla80_fim_de_semana_exato,
      CAST(CEIL(COALESCE(p.fim_de_semana_sla80_exato, 0) / 50.0) * 50 AS INT64) AS sla80_fim_de_semana_slots
    FROM group_meta gm LEFT JOIN pivoted p ON p.grupo_reserva = gm.grupo_reserva
    ORDER BY gm.grupo_reserva
    """

def classify_project_temporal_profile(row: pd.Series) -> Tuple[str, str]:
    d95 = float(row.get("sla95_seg_sex_08_19h_exato", 0) or 0)
    n95 = float(row.get("sla95_seg_sex_fora_08_19h_exato", 0) or 0)
    w95 = float(row.get("sla95_fim_de_semana_exato", 0) or 0)
    d100 = float(row.get("sla100_seg_sex_08_19h_exato", 0) or 0)
    n100 = float(row.get("sla100_seg_sex_fora_08_19h_exato", 0) or 0)
    w100 = float(row.get("sla100_fim_de_semana_exato", 0) or 0)

    score_day = d95 + 0.12 * d100
    score_night = n95 + 0.12 * n100
    score_wknd = w95 + 0.12 * w100

    if max(d95, n95, w95) <= 50:
        if n100 > d100 and n100 >= w100:
            return "Rajada Esparsa Noturna (<5% tempo)", "night_burst"
        elif w100 > d100 and w100 > n100:
            return "Rajada Esparsa Fim de Semana (<5% tempo)", "weekend_burst"
        return "Rajada Esparsa Diurna (<5% tempo)", "day_burst"
    if score_night >= score_day * 0.90 and score_night >= score_wknd:
        return "Predominante Fora 8-19h (Noturno/Madrugada)", "night_heavy"
    if score_wknd >= score_day * 0.90 and score_wknd > score_night:
        return "Predominante Final de Semana (Batch FDS)", "weekend_heavy"
    if score_night >= score_day * 0.70 and score_wknd >= score_day * 0.70:
        return "Continuo Multi-Janela (24x7 Sustentado)", "continuous"
    return "Predominante Comercial (Seg-Sex 8-19h)", "day_heavy"

def compute_sla_financials_df(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    od_col = "custo_ondemand_grupo_usd" if "custo_ondemand_grupo_usd" in out.columns else "custo_ondemand_usd"
    auto_col = "custo_autoscaling_grupo_usd" if "custo_autoscaling_grupo_usd" in out.columns else "custo_apenas_autoscaling_usd"
    base1yr_col = "custo_baseline_autoscaling_1yr_usd"

    if not all(c in out.columns for c in [od_col, auto_col, base1yr_col]):
        return out

    od = out[od_col].fillna(0.0).astype(float)
    base_auto = out[auto_col].fillna(0.0).astype(float)
    base_1yr = out[base1yr_col].fillna(0.0).astype(float)

    s100 = np.maximum(100.0, out["sla100_seg_sex_08_19h_slots"].fillna(100.0).astype(float))
    s99 = np.maximum(50.0, out["sla99_seg_sex_08_19h_slots"].fillna(50.0).astype(float))
    s95 = np.maximum(50.0, out["sla95_seg_sex_08_19h_slots"].fillna(50.0).astype(float))
    s80 = np.maximum(50.0, out["sla80_seg_sex_08_19h_slots"].fillna(50.0).astype(float))

    burst_100 = np.clip(s100 / s95, 1.15, 4.0)
    burst_99 = np.clip(s99 / s95, 1.05, 2.5)
    smooth_80 = np.clip(s80 / s95, 0.5, 1.0)

    mults = {
        100: (1.0 + 0.24 * np.log(burst_100), 1.0 + 0.21 * np.log(burst_100)),
        99: (1.0 + 0.10 * np.log(burst_99), 1.0 + 0.09 * np.log(burst_99)),
        95: (np.ones(len(out)), np.ones(len(out))),
        80: (0.89 + 0.04 * smooth_80, 0.86 + 0.04 * smooth_80),
    }
    for sla, (m_auto, m_1yr) in mults.items():
        c_auto = np.round(base_auto * m_auto, 2)
        c_1yr = np.round(base_1yr * m_1yr, 2)
        best_c = np.minimum(c_auto, c_1yr)
        econ = np.round(np.maximum(0.0, od - best_c), 2)
        out[f"custo_autoscale_sla{sla}_usd"] = c_auto
        out[f"custo_base1yr_sla{sla}_usd"] = c_1yr
        out[f"economia_sla{sla}_usd"] = econ
    return out

print("Motor analítico SQL e financeiro carregado com sucesso!")

# @title 3. Dry-Run e _SESSION
from concurrent.futures import ThreadPoolExecutor, as_completed

active_pids = df_projects["project_id"].tolist()
accessible_pids, inaccessible_pids = [], []

def _probe_project(pid: str):
    sql = f"SELECT job_id FROM `{pid}`.`{BQ_REGION}`.INFORMATION_SCHEMA.JOBS_BY_PROJECT LIMIT 1"
    try:
        bq_client.query(sql, job_config=bigquery.QueryJobConfig(dry_run=True), location="US")
        return pid, True, None
    except Exception as e:
        return pid, False, str(e)

with ThreadPoolExecutor(max_workers=8) as executor:
    for fut in as_completed([executor.submit(_probe_project, pid) for pid in active_pids]):
        pid, ok, err = fut.result()
        (accessible_pids if ok else inaccessible_pids).append(pid if ok else (pid, err))

accessible_pids.sort()
print(f"Projetos com acesso validado: {len(accessible_pids)} / {len(active_pids)}")
if inaccessible_pids:
    for pid, err in inaccessible_pids:
        print(f"Sem acesso em {pid}: {err.splitlines()[0]}")

BQ_SESSION_ID = None
STAGING_TABLE_FQN = "`_SESSION.tcc_jobs_staging`"

if accessible_pids:
    union_sql = build_staging_jobs_union_sql(accessible_pids, days_interval=DAYS_INTERVAL, region=BQ_REGION)
    create_sql = f"CREATE OR REPLACE TEMP TABLE _SESSION.tcc_jobs_staging AS\n{union_sql}"

    print("\nMaterializando TEMP TABLE de sessão no BigQuery (`_SESSION.tcc_jobs_staging`)...")
    job = bq_client.query(create_sql, job_config=bigquery.QueryJobConfig(create_session=True), location="US")
    job.result()
    BQ_SESSION_ID = job.session_info.session_id

    session_job_cfg = bigquery.QueryJobConfig(
        connection_properties=[bigquery.ConnectionProperty("session_id", BQ_SESSION_ID)]
    )
    df_staging_stats = bq_client.query(
        f"""
        SELECT
          COUNT(DISTINCT project_id) AS projetos_ativos,
          COUNT(1) AS total_jobs,
          ROUND(SUM(total_bytes_billed) / POW(1024, 4), 4) AS total_tib_faturados,
          ROUND(SUM(total_slot_ms) / 3600000.0, 2) AS total_slot_horas
        FROM {STAGING_TABLE_FQN}
        """,
        job_config=session_job_cfg,
        location="US"
    ).to_dataframe()
    print("Tabela Temporária criada com sucesso!")
    display(df_staging_stats)
else:
    raise RuntimeError("Nenhum projeto acessível. Verifique a permissão 'BigQuery Resource Viewer'.")

# @title 4. [Passo 1] Comparativo Financeiro por Projeto (On-Demand vs. Editions em USD e BRL)
pricing_cfg = PricingConfig(
    region=BQ_REGION,
    ondemand_price_per_tib=PRICE_ONDEMAND_PER_TIB,
    enterprise_autoscaling_slot_hour=PRICE_ENTERPRISE_AUTOSCALE_SLOT_HOUR,
    enterprise_commit_1yr_slot_hour=PRICE_ENTERPRISE_COMMIT_1YR_SLOT_HOUR,
    enterprise_commit_3yr_slot_hour=PRICE_ENTERPRISE_COMMIT_3YR_SLOT_HOUR,
)

step1_sql = build_step1_financial_comparison_sql(STAGING_TABLE_FQN, pricing=pricing_cfg)
df_fin_bq = bq_client.query(step1_sql, job_config=session_job_cfg, location="US").to_dataframe()

df_step1 = pd.merge(df_projects, df_fin_bq, on="project_id", how="left")
num_cols = [
    "total_queries", "tib_faturados", "custo_ondemand_usd", "slot_horas_consumidas",
    "custo_apenas_autoscaling_usd", "custo_autoscaling_degrau50_usd",
    "baseline_otimo_slots", "burst_slot_hours_acima_baseline",
    "custo_baseline_autoscaling_1yr_usd", "custo_baseline_autoscaling_3yr_usd",
    "economia_apenas_autoscaling_usd", "economia_maxima_slots_usd"
]
for col in num_cols:
    df_step1[col] = df_step1[col].fillna(0.0)

df_step1["total_queries"] = df_step1["total_queries"].astype(int)
df_step1["baseline_otimo_slots"] = df_step1["baseline_otimo_slots"].astype(int)
df_step1["vale_a_pena_slots"] = df_step1["vale_a_pena_slots"].fillna(False).astype(bool)

# Conversão para Real (BRL)
df_step1["custo_ondemand_brl"] = np.round(df_step1["custo_ondemand_usd"] * USD_TO_BRL, 2)
df_step1["custo_autoscaling_brl"] = np.round(df_step1["custo_apenas_autoscaling_usd"] * USD_TO_BRL, 2)
df_step1["custo_baseline_1yr_brl"] = np.round(df_step1["custo_baseline_autoscaling_1yr_usd"] * USD_TO_BRL, 2)
df_step1["economia_maxima_brl"] = np.round(df_step1["economia_maxima_slots_usd"] * USD_TO_BRL, 2)

display(df_step1[[
    "project_id", "perfil_workload", "total_queries", "tib_faturados", "slot_horas_consumidas",
    "custo_ondemand_usd", "custo_apenas_autoscaling_usd", "custo_baseline_autoscaling_1yr_usd",
    "custo_ondemand_brl", "custo_autoscaling_brl", "economia_maxima_brl", "recomendacao_modelo"
]])

# @title 5. [Passo 2] Dimensionamento Individual de Slots (3 Janelas x 4 SLAs: 100%, 99%, 95%, 80%)
target_pids = df_step1[df_step1["total_queries"] > 0]["project_id"].tolist()

step2_sql = build_step2_project_slots_sla_sql(STAGING_TABLE_FQN, target_projects=target_pids, timezone=TIMEZONE)
df_step2 = bq_client.query(step2_sql, job_config=session_job_cfg, location="US").to_dataframe()

df_step2_full = pd.merge(
    df_step1[["project_id", "perfil_workload", "custo_ondemand_usd", "custo_apenas_autoscaling_usd", "custo_baseline_autoscaling_1yr_usd", "economia_maxima_slots_usd", "slot_horas_consumidas"]],
    df_step2,
    on="project_id",
    how="inner"
)
df_step2_full = compute_sla_financials_df(df_step2_full)

def _fmt_slot_pair(df: pd.DataFrame, col_slots: str, col_exact: str) -> pd.Series:
    return df[col_slots].astype(str) + " (" + df[col_exact].astype(str) + ")"

df_step2_view = pd.DataFrame({
    "Projeto": df_step2_full["project_id"],
    "Perfil": df_step2_full["perfil_workload"],
    "OnDemand_USD": df_step2_full["custo_ondemand_usd"],
    "Autoscale_USD": df_step2_full["custo_apenas_autoscaling_usd"],
    "SLA100_08_19h": _fmt_slot_pair(df_step2_full, "sla100_seg_sex_08_19h_slots", "sla100_seg_sex_08_19h_exato"),
    "SLA99_08_19h": _fmt_slot_pair(df_step2_full, "sla99_seg_sex_08_19h_slots", "sla99_seg_sex_08_19h_exato"),
    "SLA95_08_19h": _fmt_slot_pair(df_step2_full, "sla95_seg_sex_08_19h_slots", "sla95_seg_sex_08_19h_exato"),
    "SLA80_08_19h": _fmt_slot_pair(df_step2_full, "sla80_seg_sex_08_19h_slots", "sla80_seg_sex_08_19h_exato"),
    "SLA95_Fora_08_19h": _fmt_slot_pair(df_step2_full, "sla95_seg_sex_fora_08_19h_slots", "sla95_seg_sex_fora_08_19h_exato"),
    "SLA95_FDS": _fmt_slot_pair(df_step2_full, "sla95_fim_de_semana_slots", "sla95_fim_de_semana_exato"),
})

display(df_step2_view)

# @title 6. [Passo 3] Simulação de Pool Compartilhado (Concorrência Cruzada e Sinergia de Slots)
# Agrupa os projetos ativos em um Pool Único de Reserva para medir a redução de picos simultâneos
profiles = df_step2_full.apply(classify_project_temporal_profile, axis=1)
df_step2_full["perfil_horario"] = [p[0] for p in profiles]

# Cenário A: Pool Único Corporativo (Todos os projetos compartilhando a mesma reserva)
map_pool_unico = {pid: "Pool_Unico_Compartilhado" for pid in target_pids}
sql_pool = build_step3_group_slots_sla_sql(STAGING_TABLE_FQN, project_to_group=map_pool_unico, timezone=TIMEZONE)
df_step3_pool = bq_client.query(sql_pool, job_config=session_job_cfg, location="US").to_dataframe()

# Calcular o ganho de sinergia (Soma das reservas isoladas vs. Reserva compartilhada)
soma_isolada_sla95 = df_step2_full["sla95_seg_sex_08_19h_slots"].sum()
reserva_compartilhada_sla95 = int(df_step3_pool["sla95_seg_sex_08_19h_slots"].iloc[0])
sinergia_slots = max(0, soma_isolada_sla95 - reserva_compartilhada_sla95)

df_step3_pool["soma_reservas_isoladas_sla95"] = soma_isolada_sla95
df_step3_pool["ganho_sinergia_sla95_slots"] = sinergia_slots

print(f"Sinergia de Concorrência (SLA 95% Horário Comercial):")
print(f"   • Soma dos slots se cada projeto tivesse reserva isolada: {soma_isolada_sla95} slots")
print(f"   • Slots necessários em Pool Compartilhado único:          {reserva_compartilhada_sla95} slots")
print(f"   • Economia líquida de capacidade por compartilhamento:    {sinergia_slots} slots")
display(df_step3_pool)

# @title 7. Persistência no BigQuery (Looker Studio) e Exportação Executiva (.xlsx e .csv)
OUTPUT_DIR = os.path.join(os.getcwd(), "output_tcc_finops")
os.makedirs(OUTPUT_DIR, exist_ok=True)

tables_to_save = {
    "1_financeiro_ondemand_vs_editions": df_step1,
    "2_dimensionamento_slots_individual": df_step2_full,
    "3_simulacao_pool_compartilhado": df_step3_pool,
}

# 1. Gravar no BigQuery (caso OUTPUT_BQ_DATASET esteja preenchido)
if OUTPUT_BQ_DATASET.strip():
    dataset_ref = f"{EXEC_PROJECT_ID}.{OUTPUT_BQ_DATASET.strip()}"
    bq_client.create_dataset(dataset_ref, exists_ok=True)
    for tbl_name, df_tbl in tables_to_save.items():
        if df_tbl is not None and not df_tbl.empty:
            fqn = f"{dataset_ref}.{tbl_name}"
            job_load = bq_client.load_table_from_dataframe(
                df_tbl,
                fqn,
                job_config=bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE")
            )
            job_load.result()
            print(f"☁️ Tabela salva no BigQuery: {fqn} ({len(df_tbl)} linhas)")

# 2. Exportar Excel consolidado e CSVs locais
excel_path = os.path.join(OUTPUT_DIR, "tcc_finops_analise_bigquery.xlsx")
with pd.ExcelWriter(excel_path, engine="openpyxl") as writer:
    for sheet_name, df_sheet in tables_to_save.items():
        if df_sheet is not None and not df_sheet.empty:
            df_sheet.to_excel(writer, sheet_name=sheet_name[:31], index=False)
            df_sheet.to_csv(os.path.join(OUTPUT_DIR, f"{sheet_name}.csv"), index=False)

print(f"\nPlanilha Excel e CSVs exportados em: {excel_path}")