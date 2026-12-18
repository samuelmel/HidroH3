"""Testes da Fase 4 — Orquestração Dagster 1.13, Lotes Nacionais (12 RHs) e Painel Gold."""

from __future__ import annotations

import pytest

from hidroh3.config import PROJECT_ROOT
from hidroh3.spatial.national_batch import list_cnrh_regions
from orchestration.dagster_app.assets import INMET_YEAR_PARTITIONS
from orchestration.dagster_app.definitions import defs

GOLD_DIR = PROJECT_ROOT / "data" / "gold"
BRONZE_DIR = PROJECT_ROOT / "data" / "bronze"


def test_dagster_definitions_load_all_assets_and_partitions() -> None:
    """Valida que as definições Dagster 1.13 carregam todos os assets, jobs, schedules e partições."""
    asset_keys = {k.to_user_string() for k in defs.resolve_all_asset_keys()}
    for expected in (
        "inmet_yearly_bronze",
        "ana_regioes_hidrograficas_bronze",
        "ana_cnarh_bronze",
        "ana_hydro_bronze",
        "silver_dual_index",
        "silver_hydro_climate_idw",
        "gold_geoparquet_exports",
    ):
        assert expected in asset_keys, f"Asset ausente no Dagster: {expected}"

    # Partições INMET devem cobrir 2000..2026 (27 anos)
    keys = list(INMET_YEAR_PARTITIONS.get_partition_keys())
    assert len(keys) == 27
    assert keys[0] == "2000"
    assert keys[-1] == "2026"

    # Job e schedule registrados
    assert defs.resolve_job_def("hidroh3_gold_refresh_job") is not None


@pytest.mark.skipif(
    not (BRONZE_DIR / "ana" / "regioes_hidrograficas.parquet").exists(),
    reason="Bronze Regiões Hidrográficas ainda não ingerido localmente",
)
def test_national_batch_lists_all_12_cnrh_regions() -> None:
    """Valida que o orquestrador nacional descobre dinamicamente as 12 RHs oficiais do CNRH."""
    regions = list_cnrh_regions()
    assert len(regions) == 12
    slugs = {r.slug for r in regions}
    assert "SAO_FRANCISCO" in slugs
    assert "AMAZONICA" in slugs
    assert "PARANA" in slugs


@pytest.mark.skipif(
    not (GOLD_DIR / "gold_estresse_hidrico_h3_r6_12m.parquet").exists(),
    reason="Camada Gold ainda não exportada localmente",
)
def test_interactive_dashboard_builds_valid_html() -> None:
    """Valida geração do painel HTML geoespacial interativo sobre os GeoParquets Gold."""
    from hidroh3.app.build_dashboard import build_dashboard_html

    out = build_dashboard_html()
    assert out.exists()
    content = out.read_text(encoding="utf-8")
    assert "HidroH3" in content
    assert "Oeste Baiano / Aquífero Urucuia" in content
    assert "FeatureCollection" in content
    assert out.stat().st_size > 100_000
