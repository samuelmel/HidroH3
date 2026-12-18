"""Construção das tabelas-ponte geoespaciais BHO 2017 5K <-> H3 e ISH (BHO 2013) <-> H3.

Aplica todas as salvaguardas do DuckDB 2.0.1 + spatial + h3:
- Validação geométrica (`ST_MakeValid`) e explosão de MULTIPOLYGON (`ST_Dump`).
- Polyfill com `h3_polygon_wkb_to_cells_experimental(..., 'overlap_bbox')` (imune ao bug
  de furo central uber/h3#1326) + fallback `ST_PointOnSurface` para polígonos estreitos.
- Alinhamento explícito de CRS (`ST_SetCRS(..., 'EPSG:4326')`) exigido pelo DuckDB 2.0.
- Áreas de interseção em Projeção Albers Equal Area Brasil (`always_xy := true`).
- Pesos complementares: `weight_src_to_h3` (variáveis extensivas, soma = 1 por polígono)
  e `weight_h3_to_src` (variáveis intensivas, ponderado pela área real `h3_cell_area`).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from hidroh3.config import connect_duckdb, ensure_lakehouse_dirs, load_config


def _build_polygon_to_h3_bridge(
    *,
    source_parquet: Path,
    target_parquet: Path,
    id_col: str,
    extra_cols: list[str],
    weight_src_to_h3_col: str,
    weight_h3_to_src_col: str,
    resolution: int,
    albers_proj4: str,
    regiao_hidro_filter: str | None = None,
) -> dict[str, Any]:
    """Constrói uma ponte polígono <-> H3 materializando etapas em TEMP TABLE (seguro em RAM)."""
    target_parquet.parent.mkdir(parents=True, exist_ok=True)
    extra_select = ", ".join(extra_cols)
    extra_group = (", " + ", ".join(extra_cols)) if extra_cols else ""
    extra_prefix = (extra_select + ", ") if extra_select else ""
    where_rh = f"WHERE regiao_hidro = '{regiao_hidro_filter}'" if regiao_hidro_filter else ""

    con = connect_duckdb(":memory:", load_extensions=True)
    try:
        # Etapa 1: explode MULTIPOLYGON / GeometryCollection em POLYGONs simples em EPSG:4326
        con.execute(
            f"""
            CREATE TEMP TABLE src_exploded AS
            WITH dumped AS (
                SELECT
                    {id_col},
                    {extra_prefix}
                    UNNEST(ST_Dump(ST_MakeValid(geom))).geom AS poly_geom
                FROM read_parquet('{source_parquet.as_posix()}')
                {where_rh}
            )
            SELECT
                {id_col},
                {extra_prefix}
                ST_SetCRS(poly_geom, 'EPSG:4326') AS poly_geom
            FROM dumped
            WHERE ST_GeometryType(poly_geom) = 'POLYGON'
              AND NOT ST_IsEmpty(poly_geom)
            """
        )

        # Etapa 2: candidatos H3 via overlap_bbox + fallback ST_PointOnSurface
        # (garante 0 microbacias órfãs e imunidade ao bug uber/h3#1326)
        con.execute(
            f"""
            CREATE TEMP TABLE src_h3_candidates AS
            SELECT DISTINCT
                {id_col},
                {extra_prefix}
                poly_geom,
                UNNEST(
                    list_distinct(
                        list_concat(
                            h3_polygon_wkb_to_cells_experimental(
                                ST_AsWKB(poly_geom),
                                {resolution},
                                'overlap_bbox'
                            ),
                            [
                                h3_latlng_to_cell(
                                    ST_Y(ST_PointOnSurface(poly_geom)),
                                    ST_X(ST_PointOnSurface(poly_geom)),
                                    {resolution}
                                )
                            ]
                        )
                    )
                ) AS h3_r{resolution}
            FROM src_exploded
            """
        )

        # Etapa 3: interseção exata e cálculo de áreas em Albers Equal Area Brasil
        con.execute(
            f"""
            CREATE TEMP TABLE src_h3_intersections AS
            WITH hex_geom AS (
                SELECT
                    {id_col},
                    {extra_prefix}
                    h3_r{resolution},
                    poly_geom,
                    ST_SetCRS(
                        ST_GeomFromText(h3_cell_to_boundary_wkt(h3_r{resolution})),
                        'EPSG:4326'
                    ) AS cell_geom
                FROM src_h3_candidates
            )
            SELECT
                {id_col},
                {extra_prefix}
                h3_r{resolution},
                ST_Area(
                    ST_Transform(
                        ST_Intersection(poly_geom, cell_geom),
                        'EPSG:4326',
                        '{albers_proj4}',
                        always_xy := true
                    )
                ) / 1e6 AS area_overlap_km2,
                h3_cell_area(h3_r{resolution}, 'km^2') AS area_h3_km2
            FROM hex_geom
            WHERE ST_Intersects(poly_geom, cell_geom)
            """
        )

        # Etapa 4: agrega por (id_col, h3) e calcula pesos complementares
        con.execute(
            f"""
            COPY (
                WITH agg AS (
                    SELECT
                        {id_col},
                        {extra_prefix}
                        h3_r{resolution},
                        SUM(area_overlap_km2) AS area_overlap_km2,
                        MAX(area_h3_km2) AS area_h3_km2
                    FROM src_h3_intersections
                    WHERE area_overlap_km2 > 0
                    GROUP BY {id_col}{extra_group}, h3_r{resolution}
                )
                SELECT
                    {id_col},
                    {extra_prefix}
                    h3_r{resolution},
                    area_overlap_km2,
                    area_h3_km2,
                    area_overlap_km2 / NULLIF(
                        SUM(area_overlap_km2) OVER (PARTITION BY {id_col}), 0
                    ) AS {weight_src_to_h3_col},
                    area_overlap_km2 / NULLIF(area_h3_km2, 0) AS {weight_h3_to_src_col}
                FROM agg
                ORDER BY h3_r{resolution}, {id_col}
            ) TO '{target_parquet.as_posix()}'
            (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )

        stats = con.execute(
            f"""
            SELECT
                COUNT(*) AS n_pairs,
                COUNT(DISTINCT {id_col}) AS n_polygons,
                COUNT(DISTINCT h3_r{resolution}) AS n_cells
            FROM read_parquet('{target_parquet.as_posix()}')
            """
        ).fetchone()

        src_total = con.execute(
            f"""
            SELECT COUNT(DISTINCT {id_col})
            FROM read_parquet('{source_parquet.as_posix()}')
            {where_rh}
            """
        ).fetchone()[0]

        return {
            "parquet": str(target_parquet),
            "pairs": int(stats[0]),
            "polygons_mapped": int(stats[1]),
            "polygons_source": int(src_total),
            "orphan_polygons": int(src_total) - int(stats[1]),
            "h3_cells": int(stats[2]),
        }
    finally:
        con.close()


def build_silver_bridge_bho_h3(
    *,
    scope: str | None = None,
    resolution: int = 7,
) -> dict[str, Any]:
    """Constrói `silver_bridge_bho_h3_r7.parquet` (BHO 2017 5K -> H3)."""
    cfg = load_config()
    dirs = ensure_lakehouse_dirs()
    active_scope = scope or cfg["project"]["active_scope"]
    rh_code = cfg["scopes"][active_scope]["regiao_hidro_code"]
    albers_proj4 = cfg["crs"]["albers_brazil_proj4"]

    src_pq = dirs["bronze"] / "ana" / "bho2017_5k_area_drenagem.parquet"
    out_pq = dirs["silver"] / f"silver_bridge_bho_h3_r{resolution}.parquet"
    rh_filter = None if active_scope == "nacional" else rh_code

    print(f"[SILVER] Construindo ponte BHO 2017 5K -> H3 Res {resolution} (escopo={active_scope}) ...")
    stats = _build_polygon_to_h3_bridge(
        source_parquet=src_pq,
        target_parquet=out_pq,
        id_col="cotrecho",
        extra_cols=["cobacia", "cocursodag", "regiao_hidro"],
        weight_src_to_h3_col="weight_bho_to_h3",
        weight_h3_to_src_col="weight_h3_to_bho",
        resolution=resolution,
        albers_proj4=albers_proj4,
        regiao_hidro_filter=rh_filter,
    )
    print(
        f"[SILVER] bridge_bho_h3_r{resolution}: {stats['pairs']:,} pares | "
        f"{stats['polygons_mapped']:,}/{stats['polygons_source']:,} microbacias "
        f"(órfãs={stats['orphan_polygons']}) | {stats['h3_cells']:,} hexágonos H3"
    )
    return stats


def build_silver_bridge_ish_h3(
    *,
    scope: str | None = None,
    resolution: int = 7,
) -> dict[str, Any]:
    """Constrói `silver_bridge_ish2013_h3_r7.parquet` (ISH BHO 2013 -> H3, sem perda geométrica)."""
    cfg = load_config()
    dirs = ensure_lakehouse_dirs()
    active_scope = scope or cfg["project"]["active_scope"]
    rh_code = cfg["scopes"][active_scope]["regiao_hidro_code"]
    albers_proj4 = cfg["crs"]["albers_brazil_proj4"]

    src_pq = dirs["bronze"] / "ana" / "ish_pnsh.parquet"
    out_pq = dirs["silver"] / f"silver_bridge_ish2013_h3_r{resolution}.parquet"
    rh_filter = None if active_scope == "nacional" else rh_code

    print(
        f"[SILVER] Construindo ponte independente ISH (BHO 2013) -> H3 Res {resolution} "
        f"(escopo={active_scope}) ..."
    )
    stats = _build_polygon_to_h3_bridge(
        source_parquet=src_pq,
        target_parquet=out_pq,
        id_col="ace_cd",
        extra_cols=["regiao_hidro"],
        weight_src_to_h3_col="weight_ish_to_h3",
        weight_h3_to_src_col="weight_h3_to_ish",
        resolution=resolution,
        albers_proj4=albers_proj4,
        regiao_hidro_filter=rh_filter,
    )
    print(
        f"[SILVER] bridge_ish2013_h3_r{resolution}: {stats['pairs']:,} pares | "
        f"{stats['polygons_mapped']:,}/{stats['polygons_source']:,} ottobacias BHO 2013 "
        f"(órfãs={stats['orphan_polygons']}) | {stats['h3_cells']:,} hexágonos H3"
    )
    return stats


def build_silver_h3_grid(
    *,
    resolution: int = 7,
) -> dict[str, Any]:
    """Materializa malha H3 Res 7 do recorte com área real, centróides, pais R6/R5 e Hilbert."""
    dirs = ensure_lakehouse_dirs()
    bho_bridge = dirs["silver"] / f"silver_bridge_bho_h3_r{resolution}.parquet"
    out_pq = dirs["silver"] / f"silver_h3_grid_r{resolution}.parquet"

    con = connect_duckdb(":memory:", load_extensions=True)
    try:
        con.execute(
            f"""
            COPY (
                WITH cells AS (
                    SELECT
                        h3_r{resolution} AS h3_r7,
                        ANY_VALUE(regiao_hidro) AS regiao_hidro
                    FROM read_parquet('{bho_bridge.as_posix()}')
                    GROUP BY h3_r{resolution}
                ),
                enriched AS (
                    SELECT
                        h3_r7,
                        h3_h3_to_string(h3_r7) AS h3_r7_str,
                        h3_cell_to_parent(h3_r7, 6) AS h3_r6,
                        h3_cell_to_parent(h3_r7, 5) AS h3_r5,
                        h3_cell_area(h3_r7, 'km^2') AS area_km2,
                        h3_cell_to_lat(h3_r7) AS centroid_lat,
                        h3_cell_to_lng(h3_r7) AS centroid_lon,
                        regiao_hidro,
                        ST_SetCRS(
                            ST_GeomFromText(h3_cell_to_boundary_wkt(h3_r7)),
                            'EPSG:4326'
                        ) AS geom
                    FROM cells
                )
                SELECT *
                FROM enriched
                ORDER BY ST_Hilbert(geom)
            ) TO '{out_pq.as_posix()}'
            (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )
        cnt = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{out_pq.as_posix()}')"
        ).fetchone()[0]
    finally:
        con.close()

    print(f"[SILVER] Malha H3 Res {resolution} salva em {out_pq.name}: {cnt:,} hexágonos")
    return {"rows": int(cnt), "parquet": str(out_pq)}


def build_all_silver_phase2(*, scope: str | None = None) -> dict[str, Any]:
    """Executa toda a Fase 2 (Topologia Otto + Ponte BHO–H3 + Ponte ISH–H3 + Malha H3)."""
    from hidroh3.spatial.otto_rollup import build_silver_otto_topology

    return {
        "otto_topology": build_silver_otto_topology(scope=scope),
        "bridge_bho_h3_r7": build_silver_bridge_bho_h3(scope=scope, resolution=7),
        "bridge_ish2013_h3_r7": build_silver_bridge_ish_h3(scope=scope, resolution=7),
        "h3_grid_r7": build_silver_h3_grid(resolution=7),
    }


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Construção Silver Dual-Index (Fase 2).")
    parser.add_argument("--scope", default=None, help="Escopo em config/basins.yml")
    args = parser.parse_args()
    build_all_silver_phase2(scope=args.scope)
