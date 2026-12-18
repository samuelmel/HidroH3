"""Exportação dos Gold Marts em GeoParquet ordenado por curva de Hilbert (Res 7 e Res 6)."""

from __future__ import annotations

from typing import Any

from hidroh3.config import connect_duckdb, ensure_lakehouse_dirs


def export_gold_geoparquet() -> dict[str, Any]:
    """Exporta marts Gold do DuckDB para `data/gold/` em GeoParquet Zstd ordenado por ST_Hilbert."""
    dirs = ensure_lakehouse_dirs()
    gold_dir = dirs["gold"]
    gold_dir.mkdir(parents=True, exist_ok=True)

    con = connect_duckdb(load_extensions=True, read_only=True)
    try:
        # 1. Dimensão H3 Res 7 (já com geometria) ordenada por ST_Hilbert
        p_dim = gold_dir / "dim_h3_malha_r7.parquet"
        con.execute(
            f"""
            COPY (
                SELECT *
                FROM main_gold.dim_h3_malha_r7
                ORDER BY ST_Hilbert(geom)
            ) TO '{p_dim.as_posix()}'
            (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE_BYTES '16MB')
            """
        )

        # 2. Competição Setorial + Pressão Subterrânea em Res 7 (GeoParquet pronto para QGIS)
        p_comp = gold_dir / "gold_competicao_setorial_h3_r7.parquet"
        con.execute(
            f"""
            COPY (
                SELECT
                    c.*,
                    d.h3_r7_str,
                    d.area_km2,
                    d.ish_composto_2035,
                    d.vuln_ish_norm,
                    d.geom
                FROM main_gold.fct_competicao_setorial_h3 c
                JOIN main_gold.dim_h3_malha_r7 d
                  ON c.h3_r7 = d.h3_r7
                ORDER BY ST_Hilbert(d.geom)
            ) TO '{p_comp.as_posix()}'
            (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE_BYTES '16MB')
            """
        )

        # 3. Estresse Hídrico Res 7 (últimos 12 meses consolidados por célula + geometria Hilbert)
        p_r7 = gold_dir / "gold_estresse_hidrico_h3_r7_12m.parquet"
        con.execute(
            f"""
            COPY (
                WITH last_12m AS (
                    SELECT DISTINCT ano_mes
                    FROM main_gold.fct_estresse_hidrico_h3_mensal
                    ORDER BY ano_mes DESC
                    LIMIT 12
                ),
                agg_r7 AS (
                    SELECT
                        f.h3_r7,
                        ANY_VALUE(f.regiao_hidro) AS regiao_hidro,
                        AVG(f.q_demanda_local_m3s) AS q_demanda_local_m3s,
                        AVG(f.q_demanda_montante_pond_m3s) AS q_demanda_montante_pond_m3s,
                        AVG(f.q95_disp_pond_m3s) AS q95_disp_pond_m3s,
                        AVG(f.icq_medio) AS icq_medio,
                        MAX(f.icq_pior_trecho) AS icq_pior_trecho,
                        BOOL_OR(f.flag_rio_intermitente) AS flag_rio_intermitente,
                        AVG(f.z_precip_3m) AS z_precip_3m_medio,
                        AVG(f.dist_estacao_inmet_km) AS dist_estacao_inmet_km,
                        BOOL_OR(f.flag_baixa_confianca_climatica) AS flag_baixa_confianca_climatica,
                        AVG(f.sub_icq) AS sub_icq,
                        AVG(f.sub_competicao) AS sub_competicao,
                        AVG(f.sub_clima) AS sub_clima,
                        AVG(f.sub_ish) AS sub_ish,
                        ROUND(AVG(f.iech_score_0_100), 2) AS iech_score_medio_0_100,
                        ROUND(MAX(f.iech_score_0_100), 2) AS iech_score_pico_0_100
                    FROM main_gold.fct_estresse_hidrico_h3_mensal f
                    JOIN last_12m l ON f.ano_mes = l.ano_mes
                    GROUP BY f.h3_r7
                )
                SELECT
                    a.*,
                    d.h3_r7_str,
                    d.h3_r6,
                    d.area_km2,
                    d.geom
                FROM agg_r7 a
                JOIN main_gold.dim_h3_malha_r7 d
                  ON a.h3_r7 = d.h3_r7
                ORDER BY ST_Hilbert(d.geom)
            ) TO '{p_r7.as_posix()}'
            (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE_BYTES '16MB')
            """
        )

        # 4. Camada Gold Executiva Res 6 (geometria gerada somente após agregação + Hilbert)
        p_r6 = gold_dir / "gold_estresse_hidrico_h3_r6_12m.parquet"
        con.execute(
            f"""
            COPY (
                WITH last_12m AS (
                    SELECT DISTINCT ano_mes
                    FROM main_gold.fct_estresse_hidrico_h3_mensal
                    ORDER BY ano_mes DESC
                    LIMIT 12
                ),
                agg_r6 AS (
                    SELECT
                        d.h3_r6,
                        h3_h3_to_string(d.h3_r6) AS h3_r6_str,
                        ANY_VALUE(f.regiao_hidro) AS regiao_hidro,
                        h3_cell_area(d.h3_r6, 'km^2') AS area_km2,
                        AVG(f.icq_medio) AS icq_medio,
                        MAX(f.icq_pior_trecho) AS icq_pior_trecho,
                        AVG(f.z_precip_3m) AS z_precip_3m_medio,
                        ROUND(AVG(f.iech_score_0_100), 2) AS iech_score_medio_0_100,
                        ROUND(MAX(f.iech_score_0_100), 2) AS iech_score_pico_0_100,
                        COUNT(DISTINCT f.h3_r7) AS n_celulas_r7
                    FROM main_gold.fct_estresse_hidrico_h3_mensal f
                    JOIN last_12m l ON f.ano_mes = l.ano_mes
                    JOIN main_gold.dim_h3_malha_r7 d ON f.h3_r7 = d.h3_r7
                    GROUP BY d.h3_r6
                ),
                with_geom AS (
                    SELECT
                        *,
                        ST_SetCRS(
                            ST_GeomFromText(h3_cell_to_boundary_wkt(h3_r6)),
                            'EPSG:4326'
                        ) AS geom
                    FROM agg_r6
                )
                SELECT *
                FROM with_geom
                ORDER BY ST_Hilbert(geom)
            ) TO '{p_r6.as_posix()}'
            (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE_BYTES '16MB')
            """
        )

        # 5. Fato mensal completo em Parquet (chaves UBIGINT sem geometria para BI ultrarrápido)
        p_fct = gold_dir / "fct_estresse_hidrico_h3_mensal.parquet"
        con.execute(
            f"""
            COPY (
                SELECT *
                FROM main_gold.fct_estresse_hidrico_h3_mensal
                ORDER BY h3_r7, ano_mes
            ) TO '{p_fct.as_posix()}'
            (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )

        summary = {}
        for label, path in [
            ("dim_h3_malha_r7", p_dim),
            ("gold_competicao_setorial_h3_r7", p_comp),
            ("gold_estresse_hidrico_h3_r7_12m", p_r7),
            ("gold_estresse_hidrico_h3_r6_12m", p_r6),
            ("fct_estresse_hidrico_h3_mensal", p_fct),
        ]:
            cnt = con.execute(f"SELECT COUNT(*) FROM read_parquet('{path.as_posix()}')").fetchone()[0]
            mb = round(path.stat().st_size / 1e6, 2)
            summary[label] = {"rows": int(cnt), "size_mb": mb, "path": str(path)}
            print(f"[GOLD] {label}: {cnt:,} linhas ({mb} MB) -> {path.name}")

        return summary
    finally:
        con.close()


if __name__ == "__main__":
    export_gold_geoparquet()
