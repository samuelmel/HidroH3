"""Assets particionados do Dagster 1.13 para o lakehouse HidroH3 (dlt + Polars + dbt)."""

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import dagster as dg
from dagster import AssetExecutionContext
from dagster_dbt import DbtCliResource, dbt_assets

from hidroh3.config import PROJECT_ROOT
from hidroh3.ingest.ana_cnarh import ingest_cnarh
from hidroh3.ingest.ana_hydro import (
    ingest_bho_2017_5k,
    ingest_disponibilidade_q95,
    ingest_ish_pnsh,
    ingest_regioes_hidrograficas,
)
from hidroh3.ingest.inmet_parser import ingest_inmet
from hidroh3.spatial.export_gold import export_gold_geoparquet
from hidroh3.spatial.h3_bridges import build_all_silver_phase2
from hidroh3.spatial.hydro_demand import build_all_phase3_silver

DBT_PROJECT_DIR = PROJECT_ROOT / "dbt_hidroh3"
DBT_MANIFEST_PATH = DBT_PROJECT_DIR / "target" / "manifest.json"

# Particionamento anual do INMET (2000–2026) para backfills cirúrgicos
INMET_YEAR_PARTITIONS = dg.StaticPartitionsDefinition([str(y) for y in range(2000, 2027)])


@dg.asset(
    group_name="bronze_inmet",
    partitions_def=INMET_YEAR_PARTITIONS,
    description="Ingestão anual dos ZIPs históricos do INMET em memória com Polars 2.2.",
)
def inmet_yearly_bronze(context: AssetExecutionContext) -> dg.MaterializeResult:
    year = int(context.partition_key)
    summary = ingest_inmet(years=[year], refresh_recent=True)
    y_meta = summary["years"].get(year, {})
    return dg.MaterializeResult(
        metadata={
            "year": year,
            "rows": int(y_meta.get("rows", 0)),
            "zip_mb": float(y_meta.get("zip_mb", 0.0)),
            "parquet": str(y_meta.get("parquet", "")),
        }
    )


@dg.asset(
    group_name="bronze_ana",
    description="Regiões Hidrográficas oficiais (CNRH) em EPSG:4326.",
)
def ana_regioes_hidrograficas_bronze() -> dict[str, Any]:
    rh_pq, envelope = ingest_regioes_hidrograficas()
    return {"parquet": str(rh_pq), "envelope": envelope}


@dg.asset(
    group_name="bronze_ana",
    description="Outorgas CNARH (Federais Sup, Estaduais Sup e Subterrâneas) via dlt.",
)
def ana_cnarh_bronze(ana_regioes_hidrograficas_bronze: dict[str, Any]) -> dg.MaterializeResult:
    envelope = ana_regioes_hidrograficas_bronze["envelope"]
    summary = ingest_cnarh(envelope=envelope)
    total_rows = sum(v["rows"] for v in summary["layers"].values())
    return dg.MaterializeResult(
        metadata={"total_rows": total_rows, "layers": list(summary["layers"].keys())}
    )


@dg.asset(
    group_name="bronze_ana",
    description="BHO 2017 5K (.gpkg), Disponibilidade Q95% e ISH (PNSH — BHO 2013).",
)
def ana_hydro_bronze(ana_regioes_hidrograficas_bronze: dict[str, Any]) -> dg.MaterializeResult:
    rh_pq = Path(ana_regioes_hidrograficas_bronze["parquet"])
    envelope = ana_regioes_hidrograficas_bronze["envelope"]
    q95 = ingest_disponibilidade_q95(envelope=envelope)
    bho = ingest_bho_2017_5k(rh_pq)
    ish = ingest_ish_pnsh(rh_pq, envelope=envelope)
    return dg.MaterializeResult(
        metadata={
            "q95_rows": q95["rows"],
            "bho_areas": bho["bho2017_5k_area_drenagem"]["rows"],
            "bho_trechos": bho["bho2017_5k_trecho_drenagem"]["rows"],
            "ish_rows": ish["rows"],
        }
    )


@dg.asset(
    group_name="silver_dual_index",
    deps=[ana_hydro_bronze],
    description="Topologia Otto O(N), pontes BHO–H3 e ISH–H3 (Res 7) e malha H3.",
)
def silver_dual_index() -> dg.MaterializeResult:
    res = build_all_silver_phase2()
    return dg.MaterializeResult(
        metadata={
            "bho_pairs": res["bridge_bho_h3_r7"]["pairs"],
            "bho_orphans": res["bridge_bho_h3_r7"]["orphan_polygons"],
            "ish_pairs": res["bridge_ish2013_h3_r7"]["pairs"],
            "h3_cells_r7": res["h3_grid_r7"]["rows"],
        }
    )


@dg.asset(
    group_name="silver_dual_index",
    deps=[ana_cnarh_bronze, silver_dual_index],
    description="Propagação mensal CNARH na rede BHO + consolidação/IDW climático INMET.",
)
def silver_hydro_climate_idw() -> dg.MaterializeResult:
    res = build_all_phase3_silver(last_n_months=24)
    return dg.MaterializeResult(
        metadata={
            "bho_demanda_rows": res["bho_demanda_mensal"]["rows"],
            "inmet_station_months": res["inmet_estacao_mensal"]["rows"],
            "inmet_idw_rows": res["inmet_idw_h3_mensal"]["rows"],
        }
    )


if DBT_MANIFEST_PATH.exists():

    @dbt_assets(manifest=DBT_MANIFEST_PATH)
    def hidroh3_dbt_assets(
        context: AssetExecutionContext,
        dbt: DbtCliResource,
    ) -> Iterator[Any]:
        yield from dbt.cli(["build"], context=context).stream()

else:

    @dg.asset(
        group_name="gold_dbt",
        deps=[silver_hydro_climate_idw],
        description="Fallback dbt build quando target/manifest.json ainda não foi compilado.",
    )
    def hidroh3_dbt_assets(
        context: AssetExecutionContext,
        dbt: DbtCliResource,
    ) -> dg.MaterializeResult:
        dbt.cli(["seed"], context=context).wait()
        dbt.cli(["build"], context=context).wait()
        return dg.MaterializeResult(metadata={"dbt_project_dir": str(DBT_PROJECT_DIR)})


@dg.asset(
    group_name="gold_products",
    deps=[hidroh3_dbt_assets],
    description="Exportação dos Gold Marts em GeoParquet Zstd ordenados por curva de Hilbert.",
)
def gold_geoparquet_exports() -> dg.MaterializeResult:
    summary = export_gold_geoparquet()
    return dg.MaterializeResult(
        metadata={k: f"{v['rows']:,} linhas ({v['size_mb']} MB)" for k, v in summary.items()}
    )
