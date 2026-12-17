"""Testes de contrato da Fase 0: ambiente, DuckDB spatial + h3, CRS e configuração."""

from __future__ import annotations

import duckdb
import polars as pl

from hidroh3.config import connect_duckdb, load_config
from hidroh3.verify_env import REF_LAT, REF_LON, run_verification


def test_config_loads_and_weights_sum_to_one() -> None:
    cfg = load_config()
    assert cfg["project"]["name"] == "hidroh3"
    assert cfg["h3"]["primary_resolution"] == 7
    weights = cfg["composite_index"]["weights"]
    assert abs(sum(weights.values()) - 1.0) < 1e-9


def test_stack_versions() -> None:
    assert duckdb.__version__ == "2.0.1"
    major, minor, *_ = (int(x) for x in pl.__version__.split("."))
    assert (major, minor) >= (2, 2)


def test_verify_env_contract() -> None:
    report = run_verification()
    assert report["extensions"]["spatial"]["loaded"] is True
    assert report["extensions"]["h3"]["loaded"] is True
    pt = report["ref_point_brasilia"]
    assert isinstance(pt["h3_r7_ubigint"], int)
    assert pt["h3_r7_ubigint"] > 0
    assert 3.0 <= pt["h3_r7_area_km2"] <= 6.5


def test_h3_latlng_order_and_polygon_overlap_bbox() -> None:
    """Valida ordem (lat, lon) no H3, (lon, lat) no ST_Point e polyfill overlap_bbox."""
    con = connect_duckdb(":memory:", load_extensions=True)
    try:
        # 1. Ponto conhecido em Brasília não pode cair fora da caixa do Brasil ao voltar para lat/lon
        lat_back, lon_back = con.execute(
            """
            WITH c AS (SELECT h3_latlng_to_cell(?, ?, 7) AS cell)
            SELECT h3_cell_to_lat(cell), h3_cell_to_lng(cell) FROM c
            """,
            [REF_LAT, REF_LON],
        ).fetchone()
        assert abs(lat_back - REF_LAT) < 0.05
        assert abs(lon_back - REF_LON) < 0.05

        # 2. Testa h3_polygon_wkb_to_cells_experimental em modo 'overlap_bbox'
        n_cells = con.execute(
            """
            WITH poly AS (
                SELECT ST_GeomFromText(
                    'POLYGON((-47.95 -15.85, -47.80 -15.85, -47.80 -15.70, -47.95 -15.70, -47.95 -15.85))'
                ) AS g
            )
            SELECT len(h3_polygon_wkb_to_cells_experimental(ST_AsWKB(g), 7, 'overlap_bbox'))
            FROM poly
            """
        ).fetchone()[0]
        assert n_cells > 10
    finally:
        con.close()
