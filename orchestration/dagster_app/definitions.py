"""Definições Dagster 1.13 para orquestração de produção do lakehouse HidroH3."""

from __future__ import annotations

import dagster as dg
from dagster_dbt import DbtCliResource

from orchestration.dagster_app.assets import (
    DBT_PROJECT_DIR,
    ana_cnarh_bronze,
    ana_hydro_bronze,
    ana_regioes_hidrograficas_bronze,
    gold_geoparquet_exports,
    hidroh3_dbt_assets,
    inmet_yearly_bronze,
    silver_dual_index,
    silver_hydro_climate_idw,
)

# Job de atualização completa do piloto (Silver + dbt + GeoParquet)
gold_refresh_job = dg.define_asset_job(
    name="hidroh3_gold_refresh_job",
    selection=dg.AssetSelection.assets(
        silver_dual_index,
        silver_hydro_climate_idw,
        hidroh3_dbt_assets,
        gold_geoparquet_exports,
    ),
    description="Recalcula Silver Dual-Index, dbt build/test e exporta GeoParquets Hilbert.",
)

# Schedule mensal para reingestão cirúrgica do ano corrente do INMET (dia 5 às 06:00)
monthly_inmet_refresh_schedule = dg.ScheduleDefinition(
    name="hidroh3_monthly_gold_refresh",
    job=gold_refresh_job,
    cron_schedule="0 6 5 * *",
    execution_timezone="America/Sao_Paulo",
)

defs = dg.Definitions(
    assets=[
        inmet_yearly_bronze,
        ana_regioes_hidrograficas_bronze,
        ana_cnarh_bronze,
        ana_hydro_bronze,
        silver_dual_index,
        silver_hydro_climate_idw,
        hidroh3_dbt_assets,
        gold_geoparquet_exports,
    ],
    jobs=[gold_refresh_job],
    schedules=[monthly_inmet_refresh_schedule],
    resources={
        "dbt": DbtCliResource(
            project_dir=str(DBT_PROJECT_DIR),
            profiles_dir=str(DBT_PROJECT_DIR),
        ),
    },
)
