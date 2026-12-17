"""Verificação automatizada de ambiente da Fase 0 (DuckDB, spatial, h3, Polars, CRS)."""

from __future__ import annotations

import sys

import duckdb
import polars as pl

from hidroh3.config import connect_duckdb, load_config

# Ponto de referência conhecido no Brasil: Brasília / cabeceira do São Francisco (DF)
REF_LAT = -15.793889
REF_LON = -47.882778


def run_verification() -> dict[str, object]:
    """Executa os contratos mínimos da Fase 0 e retorna um resumo estruturado."""
    cfg = load_config()
    albers_proj4 = cfg["crs"]["albers_brazil_proj4"]

    con = connect_duckdb(":memory:", load_extensions=True)
    try:
        ext_rows = con.execute(
            """
            SELECT extension_name, installed, loaded, extension_version
            FROM duckdb_extensions()
            WHERE extension_name IN ('spatial', 'h3', 'httpfs', 'parquet')
            ORDER BY extension_name
            """
        ).fetchall()
        extensions = {
            name: {"installed": installed, "loaded": loaded, "version": version}
            for name, installed, loaded, version in ext_rows
        }

        # Valida h3_latlng_to_cell(lat, lon, 7) e h3_cell_area(cell, 'km^2')
        h3_cell, h3_str, h3_area_km2 = con.execute(
            """
            WITH c AS (
                SELECT h3_latlng_to_cell(?, ?, 7) AS cell
            )
            SELECT
                cell,
                h3_h3_to_string(cell),
                h3_cell_area(cell, 'km^2')
            FROM c
            """,
            [REF_LAT, REF_LON],
        ).fetchone()

        # Valida ST_Transform(..., always_xy := true) de EPSG:4326 -> Albers Equal Area Brasil
        x_m, y_m, roundtrip_lon, roundtrip_lat = con.execute(
            """
            WITH pt AS (
                SELECT ST_Point(?, ?) AS geom_4326
            ),
            albers AS (
                SELECT ST_Transform(geom_4326, 'EPSG:4326', ?, always_xy := true) AS geom_aea
                FROM pt
            ),
            back AS (
                SELECT
                    ST_X(geom_aea) AS x_m,
                    ST_Y(geom_aea) AS y_m,
                    ST_Transform(geom_aea, ?, 'EPSG:4326', always_xy := true) AS geom_back
                FROM albers
            )
            SELECT x_m, y_m, ST_X(geom_back), ST_Y(geom_back)
            FROM back
            """,
            [REF_LON, REF_LAT, albers_proj4, albers_proj4],
        ).fetchone()

        assert abs(roundtrip_lon - REF_LON) < 1e-6, "Erro no roundtrip longitude Albers"
        assert abs(roundtrip_lat - REF_LAT) < 1e-6, "Erro no roundtrip latitude Albers"
        assert 3.0 <= h3_area_km2 <= 6.5, f"Área H3 Res 7 inesperada: {h3_area_km2}"

        return {
            "python_version": sys.version.split()[0],
            "duckdb_version": duckdb.__version__,
            "polars_version": pl.__version__,
            "extensions": extensions,
            "ref_point_brasilia": {
                "lat": REF_LAT,
                "lon": REF_LON,
                "h3_r7_ubigint": h3_cell,
                "h3_r7_str": h3_str,
                "h3_r7_area_km2": round(float(h3_area_km2), 4),
                "albers_x_m": round(float(x_m), 2),
                "albers_y_m": round(float(y_m), 2),
            },
        }
    finally:
        con.close()


def main() -> None:
    report = run_verification()
    print("=== HidroH3 Fase 0 — Verificação de Ambiente ===")
    print(f"Python: {report['python_version']}")
    print(f"DuckDB: {report['duckdb_version']}")
    print(f"Polars: {report['polars_version']}")
    for name, meta in report["extensions"].items():
        print(
            f"  extensão {name}: installed={meta['installed']}, "
            f"loaded={meta['loaded']}, version={meta['version']}"
        )
    pt = report["ref_point_brasilia"]
    print(
        f"Teste Brasília ({pt['lat']}, {pt['lon']}): "
        f"H3 R7={pt['h3_r7_str']} (UBIGINT={pt['h3_r7_ubigint']}, "
        f"área={pt['h3_r7_area_km2']} km²), "
        f"Albers=({pt['albers_x_m']} m, {pt['albers_y_m']} m)"
    )
    print("Status: OK")


if __name__ == "__main__":
    main()
