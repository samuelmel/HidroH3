"""Cálculos algorítmicos Silver da Fase 3:
1. Acumulação mensal de demanda CNARH na rede BHO 2017 5K via DAG O(N) (`otto_rollup`).
2. Consolidação mensal INMET (completude >= 80%, climatologia, SPI-1/3m) e interpolação
   IDW vetorizada (k=5, p=2) para os centróides H3 Res 7 com métricas de distância/confiança.
"""

from __future__ import annotations

import math
from typing import Any

import numpy as np
import polars as pl

from hidroh3.config import connect_duckdb, ensure_lakehouse_dirs, load_config
from hidroh3.spatial.otto_rollup import rollup_upstream_dag

MONTH_NAMES_PT = (
    (1, "jan", 31),
    (2, "fev", 28),
    (3, "mar", 31),
    (4, "abr", 30),
    (5, "mai", 31),
    (6, "jun", 30),
    (7, "jul", 31),
    (8, "ago", 31),
    (9, "set", 30),
    (10, "out", 31),
    (11, "nov", 30),
    (12, "dez", 31),
)

EFFECTIVE_SITUATIONS = (
    "Outorgado",
    "Autorizado",
    "Validade outorga prorrogada",
    "Uso Insignificante",
)

CONSUMPTIVE_TYPES = (
    "Captação",
    "Captação em Barramento de Regularização",
)

NON_CONSUMPTIVE_USES = (
    "Aproveitamento Hidroelétrico",
    "Aquicultura em Tanque Rede",
    "Obras Hidráulicas",
    "Reservatório/Barramento/Regularização de Vazões para Usos Múltiplos",
    "Esgotamento Sanitário",
    "Lançamento de Efluentes",
)


def _month_qeq_sql(m_prefix: str, days_in_month: int) -> str:
    """Cascata auditável de vazão contínua equivalente mensal Q_eq (m³/s)."""
    return f"""
        CASE
            WHEN {m_prefix}_dad_qt_vazaodia IS NOT NULL
             AND {m_prefix}_dad_qt_vazaodia > 0
             AND {m_prefix}_dad_qt_horas IS NOT NULL
             AND {m_prefix}_dad_qt_horas > 0
             AND {m_prefix}_dad_qt_dia IS NOT NULL
             AND {m_prefix}_dad_qt_dia > 0
            THEN (
                CAST({m_prefix}_dad_qt_vazaodia AS DOUBLE)
                * LEAST(CAST({m_prefix}_dad_qt_horas AS DOUBLE), 24.0)
                * LEAST(CAST({m_prefix}_dad_qt_dia AS DOUBLE), {days_in_month}.0)
            ) / ({days_in_month}.0 * 86400.0)
            WHEN int_qt_volumeanual IS NOT NULL AND int_qt_volumeanual > 0
            THEN CAST(int_qt_volumeanual AS DOUBLE) / (365.0 * 86400.0)
            WHEN int_qt_vazaomedia IS NOT NULL AND int_qt_vazaomedia > 0
            THEN CAST(int_qt_vazaomedia AS DOUBLE) / 3600.0
            ELSE 0.0
        END
    """


def build_silver_bho_demanda_mensal() -> dict[str, Any]:
    """Associa outorgas superficiais à BHO via SPATIAL_JOIN e propaga 12 meses no DAG Otto."""
    dirs = ensure_lakehouse_dirs()
    fed_pq = dirs["bronze"] / "cnarh" / "outorgas_federais_superficiais.parquet"
    est_pq = dirs["bronze"] / "cnarh" / "outorgas_estaduais_superficiais.parquet"
    bho_area_pq = dirs["bronze"] / "ana" / "bho2017_5k_area_drenagem.parquet"
    topo_pq = dirs["silver"] / "silver_bho_topology.parquet"
    out_pq = dirs["silver"] / "silver_bho_demanda_mensal.parquet"

    month_exprs = ",\n".join(
        f"{_month_qeq_sql(mp, dm)} AS q_eq_m{m:02d}" for m, mp, dm in MONTH_NAMES_PT
    )
    eff_in = ", ".join(f"'{s}'" for s in EFFECTIVE_SITUATIONS)
    tin_in = ", ".join(f"'{s}'" for s in CONSUMPTIVE_TYPES)
    non_cons_in = ", ".join(f"'{s}'" for s in NON_CONSUMPTIVE_USES)

    con = connect_duckdb(":memory:", load_extensions=True)
    try:
        # 1. Unifica outorgas superficiais com Q_eq mensal real
        con.execute(
            f"""
            CREATE TEMP TABLE cnarh_sup AS
            WITH raw_u AS (
                SELECT * FROM read_parquet('{fed_pq.as_posix()}')
                UNION ALL BY NAME
                SELECT * FROM read_parquet('{est_pq.as_posix()}')
            )
            SELECT
                ST_SetCRS(ST_Point(lon_4326, lat_4326), 'EPSG:4326') AS pt_geom,
                tsp_ds,
                tin_ds,
                tfn_ds,
                CASE
                    WHEN tsp_ds IN ({eff_in})
                     AND tin_ds IN ({tin_in})
                     AND COALESCE(tfn_ds, '') NOT IN ({non_cons_in})
                    THEN TRUE ELSE FALSE
                END AS eh_demanda_efetiva,
                CASE
                    WHEN tsp_ds = 'Em Análise'
                     AND tin_ds IN ({tin_in})
                     AND COALESCE(tfn_ds, '') NOT IN ({non_cons_in})
                    THEN TRUE ELSE FALSE
                END AS eh_em_analise,
                {month_exprs}
            FROM raw_u
            WHERE lat_4326 IS NOT NULL AND lon_4326 IS NOT NULL
            """
        )

        # 2. SPATIAL_JOIN (predicado único no ON!) com áreas de drenagem BHO 2017 5K
        con.execute(
            f"""
            CREATE TEMP TABLE bho_areas AS
            SELECT cotrecho, ST_SetCRS(geom, 'EPSG:4326') AS geom
            FROM read_parquet('{bho_area_pq.as_posix()}')
            """
        )

        sum_cols = ",\n".join(
            f"SUM(CASE WHEN c.eh_demanda_efetiva THEN c.q_eq_m{m:02d} ELSE 0.0 END) "
            f"AS q_local_m{m:02d}"
            for m, _, _ in MONTH_NAMES_PT
        )
        local_by_reach = pl.from_arrow(
            con.sql(
                f"""
                SELECT
                    b.cotrecho,
                    {sum_cols},
                    SUM(
                        CASE WHEN c.eh_em_analise
                        THEN (
                            c.q_eq_m01 + c.q_eq_m02 + c.q_eq_m03 + c.q_eq_m04
                            + c.q_eq_m05 + c.q_eq_m06 + c.q_eq_m07 + c.q_eq_m08
                            + c.q_eq_m09 + c.q_eq_m10 + c.q_eq_m11 + c.q_eq_m12
                        ) / 12.0
                        ELSE 0.0 END
                    ) AS q_em_analise_local_m3s,
                    COUNT(*) FILTER (WHERE c.eh_demanda_efetiva) AS n_outorgas_efetivas_local
                FROM cnarh_sup c
                JOIN bho_areas b
                  ON ST_Intersects(c.pt_geom, b.geom)
                GROUP BY b.cotrecho
                """
            ).to_arrow_table()
        )
    finally:
        con.close()

    # 3. Junta com a topologia BHO e executa propagação O(N) no DAG para todos os 12 meses!
    topo = pl.read_parquet(topo_pq)
    joined = topo.join(local_by_reach, on="cotrecho", how="left")
    value_cols = [f"q_local_m{m:02d}" for m, _, _ in MONTH_NAMES_PT] + ["q_em_analise_local_m3s"]
    joined = joined.with_columns(
        *[pl.col(c).fill_null(0.0) for c in value_cols],
        pl.col("n_outorgas_efetivas_local").fill_null(0),
    )

    rolled = rollup_upstream_dag(
        joined,
        value_cols=value_cols,
        id_col="cotrecho",
        downstream_col="nutrjus",
        cocursodag_col="cocursodag",
    )

    rolled.write_parquet(out_pq, compression="zstd")
    max_q = float(rolled["q_local_m01_montante"].max() or 0.0)
    print(
        f"[SILVER] Demanda mensal acumulada na rede BHO salva em {out_pq.name}: "
        f"{rolled.height:,} trechos | vazão acumulada máx Jan={max_q:.2f} m³/s"
    )
    return {"rows": rolled.height, "max_q_montante_jan_m3s": round(max_q, 4), "parquet": str(out_pq)}


def build_silver_inmet_estacao_mensal() -> dict[str, Any]:
    """Consolida INMET horário em mensal por estação (completude >= 80%, Z-score 1m/3m, PNP)."""
    cfg = load_config()
    dirs = ensure_lakehouse_dirs()
    min_comp = float(cfg["climate"]["min_monthly_completeness_pct"])

    obs_glob = (dirs["bronze"] / "inmet" / "observacoes_horarias" / "ano=*" / "*.parquet").as_posix()
    st_pq = dirs["bronze"] / "inmet" / "estacoes.parquet"
    out_pq = dirs["silver"] / "silver_inmet_estacao_mensal.parquet"

    con = connect_duckdb(":memory:", load_extensions=False)
    try:
        con.execute(
            f"""
            COPY (
                WITH monthly_raw AS (
                    SELECT
                        codigo_wmo,
                        ano_local AS ano,
                        mes_local AS mes,
                        printf('%04d-%02d', ano_local, mes_local) AS ano_mes,
                        COUNT(*) FILTER (WHERE precipitacao_mm IS NOT NULL) AS n_horas_precip,
                        COUNT(*) FILTER (WHERE temp_bulbo_seco_c IS NOT NULL) AS n_horas_temp,
                        -- Total esperado de horas no mês (28..31 * 24)
                        (
                            EXTRACT(
                                DAY FROM (
                                    make_date(ano_local, mes_local, 1)
                                    + INTERVAL 1 MONTH - INTERVAL 1 DAY
                                )
                            ) * 24.0
                        ) AS horas_esperadas,
                        SUM(precipitacao_mm) AS precip_total_mm,
                        AVG(temp_bulbo_seco_c) AS temp_media_c,
                        MAX(temp_max_c) AS temp_max_c,
                        AVG(umid_rel_pct) AS umid_media_pct
                    FROM read_parquet('{obs_glob}', hive_partitioning=true)
                    WHERE ano_local BETWEEN 2017 AND 2026
                    GROUP BY codigo_wmo, ano_local, mes_local
                ),
                monthly_qc AS (
                    SELECT
                        m.codigo_wmo,
                        s.uf,
                        s.regiao,
                        s.estacao,
                        s.latitude AS lat,
                        s.longitude AS lon,
                        m.ano,
                        m.mes,
                        m.ano_mes,
                        m.precip_total_mm,
                        m.temp_media_c,
                        m.temp_max_c,
                        m.umid_media_pct,
                        LEAST(100.0, 100.0 * m.n_horas_precip / NULLIF(m.horas_esperadas, 0))
                            AS pct_completude_horas
                    FROM monthly_raw m
                    JOIN read_parquet('{st_pq.as_posix()}') s
                      ON m.codigo_wmo = s.codigo_wmo
                    WHERE (100.0 * m.n_horas_precip / NULLIF(m.horas_esperadas, 0)) >= {min_comp}
                ),
                with_roll3 AS (
                    SELECT
                        *,
                        SUM(precip_total_mm) OVER (
                            PARTITION BY codigo_wmo
                            ORDER BY ano, mes
                            ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
                        ) AS precip_3m_mm
                    FROM monthly_qc
                ),
                climo AS (
                    SELECT
                        codigo_wmo,
                        mes,
                        AVG(precip_total_mm) AS mu_precip_1m,
                        STDDEV_SAMP(precip_total_mm) AS sd_precip_1m,
                        AVG(precip_3m_mm) AS mu_precip_3m,
                        STDDEV_SAMP(precip_3m_mm) AS sd_precip_3m,
                        AVG(temp_media_c) AS mu_temp,
                        STDDEV_SAMP(temp_media_c) AS sd_temp,
                        COUNT(*) AS n_anos_hist
                    FROM with_roll3
                    GROUP BY codigo_wmo, mes
                )
                SELECT
                    w.codigo_wmo,
                    w.uf,
                    w.regiao,
                    w.estacao,
                    w.lat,
                    w.lon,
                    w.ano,
                    w.mes,
                    w.ano_mes,
                    w.precip_total_mm,
                    w.precip_3m_mm,
                    w.temp_media_c,
                    w.temp_max_c,
                    w.umid_media_pct,
                    w.pct_completude_horas,
                    CASE
                        WHEN c.n_anos_hist >= 3 AND c.sd_precip_1m > 1e-6
                        THEN (w.precip_total_mm - c.mu_precip_1m) / c.sd_precip_1m
                        ELSE NULL
                    END AS z_precip_1m,
                    CASE
                        WHEN c.n_anos_hist >= 3 AND c.sd_precip_3m > 1e-6
                        THEN (w.precip_3m_mm - c.mu_precip_3m) / c.sd_precip_3m
                        ELSE NULL
                    END AS z_precip_3m,
                    CASE
                        WHEN c.n_anos_hist >= 3 AND c.sd_temp > 1e-6
                        THEN (w.temp_media_c - c.mu_temp) / c.sd_temp
                        ELSE NULL
                    END AS z_temp_1m,
                    CASE
                        WHEN c.mu_precip_1m > 1e-6
                        THEN 100.0 * w.precip_total_mm / c.mu_precip_1m
                        ELSE NULL
                    END AS pnp_pct
                FROM with_roll3 w
                JOIN climo c
                  ON w.codigo_wmo = c.codigo_wmo AND w.mes = c.mes
                ORDER BY w.ano, w.mes, w.codigo_wmo
            ) TO '{out_pq.as_posix()}'
            (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )
        cnt = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{out_pq.as_posix()}')"
        ).fetchone()[0]
    finally:
        con.close()

    print(f"[SILVER] Clima mensal INMET por estação salvo em {out_pq.name}: {cnt:,} estação-meses")
    return {"rows": int(cnt), "parquet": str(out_pq)}


def _haversine_matrix_km(
    lat_hex: np.ndarray,
    lon_hex: np.ndarray,
    lat_st: np.ndarray,
    lon_st: np.ndarray,
) -> np.ndarray:
    """Matriz de distâncias Haversine (km) em float32: shape (n_hex, n_st)."""
    r_earth = np.float32(6371.0088)
    lat1 = np.deg2rad(lat_hex[:, None]).astype(np.float32)
    lon1 = np.deg2rad(lon_hex[:, None]).astype(np.float32)
    lat2 = np.deg2rad(lat_st[None, :]).astype(np.float32)
    lon2 = np.deg2rad(lon_st[None, :]).astype(np.float32)

    dlat = lat2 - lat1
    dlon = lon2 - lon1
    a = np.sin(dlat * np.float32(0.5)) ** 2 + (
        np.cos(lat1) * np.cos(lat2) * (np.sin(dlon * np.float32(0.5)) ** 2)
    )
    return np.float32(2.0) * r_earth * np.arcsin(np.sqrt(np.clip(a, 0.0, 1.0)))


def build_silver_inmet_idw_h3_mensal(
    *,
    last_n_months: int = 24,
) -> dict[str, Any]:
    """Interpola séries mensais do INMET para centróides H3 Res 7 via IDW (k=5, p=2).

    Nota: `last_n_months=24` cobre os últimos 24 meses completos no piloto para manter
    tempo de execução em segundos (pode ser expandido para 120 meses passando `last_n_months=0`).
    """
    cfg = load_config()
    dirs = ensure_lakehouse_dirs()
    k_nearest = int(cfg["climate"]["idw_k_nearest"])
    power = float(cfg["climate"]["idw_power"])
    low_conf_km = float(cfg["climate"]["low_confidence_distance_km"])

    grid_pq = dirs["silver"] / "silver_h3_grid_r7.parquet"
    st_monthly_pq = dirs["silver"] / "silver_inmet_estacao_mensal.parquet"
    out_pq = dirs["silver"] / "silver_inmet_idw_h3_mensal.parquet"

    grid = pl.read_parquet(
        grid_pq,
        columns=["h3_r7", "centroid_lat", "centroid_lon", "area_km2", "regiao_hidro"],
    )
    st_monthly = pl.read_parquet(st_monthly_pq)

    # Filtra estações dentro de um buffer de 3.5 graus (~390 km) ao redor da malha H3 do piloto
    lat_min = float(grid["centroid_lat"].min()) - 3.5
    lat_max = float(grid["centroid_lat"].max()) + 3.5
    lon_min = float(grid["centroid_lon"].min()) - 3.5
    lon_max = float(grid["centroid_lon"].max()) + 3.5

    st_near = st_monthly.filter(
        (pl.col("lat").is_between(lat_min, lat_max))
        & (pl.col("lon").is_between(lon_min, lon_max))
    )

    months = sorted(st_near["ano_mes"].unique().to_list())
    if last_n_months > 0 and len(months) > last_n_months:
        months = months[-last_n_months:]

    h3_ids = grid["h3_r7"].to_numpy()
    lat_hex = grid["centroid_lat"].to_numpy().astype(np.float32)
    lon_hex = grid["centroid_lon"].to_numpy().astype(np.float32)
    area_hex = grid["area_km2"].to_numpy().astype(np.float32)

    # Estações únicas na área de influência para matriz de distância fixa (calculada 1 única vez!)
    st_meta = (
        st_near.select(["codigo_wmo", "lat", "lon"])
        .unique(subset=["codigo_wmo"])
        .sort("codigo_wmo")
    )
    st_codes = st_meta["codigo_wmo"].to_list()
    code_to_col = {c: i for i, c in enumerate(st_codes)}
    lat_st = st_meta["lat"].to_numpy().astype(np.float32)
    lon_st = st_meta["lon"].to_numpy().astype(np.float32)

    print(
        f"[SILVER] Calculando IDW (k={k_nearest}, p={power}) para {len(h3_ids):,} hexágonos "
        f"× {len(st_codes)} estações × {len(months)} meses ..."
    )
    dist_mat = _haversine_matrix_km(lat_hex, lon_hex, lat_st, lon_st)
    # Evita divisão por zero quando centróide coincide com estação (piso de 0.1 km)
    dist_safe = np.maximum(dist_mat, np.float32(0.1))

    frames: list[pl.DataFrame] = []
    chunk_size = 20_000  # processa em blocos de 20k hexágonos para pico mínimo de RAM

    for ym in months:
        m_df = st_near.filter(pl.col("ano_mes") == ym)
        if m_df.height < k_nearest:
            continue

        valid_cols = np.array([code_to_col[c] for c in m_df["codigo_wmo"].to_list()], dtype=np.int32)
        v_precip = m_df["precip_total_mm"].to_numpy().astype(np.float32)
        v_z1 = m_df["z_precip_1m"].fill_null(np.nan).to_numpy().astype(np.float32)
        v_z3 = m_df["z_precip_3m"].fill_null(np.nan).to_numpy().astype(np.float32)
        v_temp = m_df["temp_media_c"].fill_null(np.nan).to_numpy().astype(np.float32)
        v_umid = m_df["umid_media_pct"].fill_null(np.nan).to_numpy().astype(np.float32)

        n_hex = len(h3_ids)
        out_precip = np.empty(n_hex, dtype=np.float32)
        out_z1 = np.empty(n_hex, dtype=np.float32)
        out_z3 = np.empty(n_hex, dtype=np.float32)
        out_temp = np.empty(n_hex, dtype=np.float32)
        out_umid = np.empty(n_hex, dtype=np.float32)
        out_dist_min = np.empty(n_hex, dtype=np.float32)
        out_n_100km = np.empty(n_hex, dtype=np.int16)

        k_eff = min(k_nearest, len(valid_cols))
        for start in range(0, n_hex, chunk_size):
            end = min(start + chunk_size, n_hex)
            d_sub = dist_safe[start:end, :][:, valid_cols]  # (chunk, n_valid_st)

            # k estações válidas mais próximas via argpartition O(n)
            idx_k = np.argpartition(d_sub, kth=k_eff - 1, axis=1)[:, :k_eff]
            row_idx = np.arange(end - start)[:, None]
            dk = d_sub[row_idx, idx_k]
            w = 1.0 / (dk ** np.float32(power))

            out_dist_min[start:end] = dk.min(axis=1)
            out_n_100km[start:end] = (d_sub <= np.float32(100.0)).sum(axis=1).astype(np.int16)

            def _idw(arr: np.ndarray) -> np.ndarray:
                vals = arr[idx_k]
                mask = ~np.isnan(vals)
                w_masked = np.where(mask, w, np.float32(0.0))
                w_sum = w_masked.sum(axis=1)
                num = np.where(mask, vals * w_masked, np.float32(0.0)).sum(axis=1)
                return np.where(w_sum > 0, num / w_sum, np.nan).astype(np.float32)

            out_precip[start:end] = _idw(v_precip)
            out_z1[start:end] = _idw(v_z1)
            out_z3[start:end] = _idw(v_z3)
            out_temp[start:end] = _idw(v_temp)
            out_umid[start:end] = _idw(v_umid)

        ano_int, mes_int = (int(x) for x in ym.split("-"))
        aporte_m3 = out_precip * area_hex * np.float32(1000.0)

        frames.append(
            pl.DataFrame(
                {
                    "h3_r7": h3_ids,
                    "ano": np.full(n_hex, ano_int, dtype=np.int16),
                    "mes": np.full(n_hex, mes_int, dtype=np.int8),
                    "ano_mes": [ym] * n_hex,
                    "precip_idw_mm": out_precip,
                    "aporte_chuva_m3": aporte_m3,
                    "z_precip_1m": out_z1,
                    "z_precip_3m": out_z3,
                    "temp_idw_c": out_temp,
                    "umid_idw_pct": out_umid,
                    "dist_estacao_inmet_km": out_dist_min,
                    "n_estacoes_raio_100km": out_n_100km,
                    "flag_baixa_confianca_climatica": out_dist_min > np.float32(low_conf_km),
                }
            )
        )

    combined = pl.concat(frames, how="vertical")
    combined.write_parquet(out_pq, compression="zstd")
    mean_dist = float(combined["dist_estacao_inmet_km"].mean() or 0.0)
    print(
        f"[SILVER] IDW climático H3 salvo em {out_pq.name}: "
        f"{combined.height:,} hex-meses ({len(frames)} meses) | "
        f"distância média à estação={mean_dist:.1f} km"
    )
    return {
        "rows": combined.height,
        "months": len(frames),
        "mean_station_dist_km": round(mean_dist, 2),
        "parquet": str(out_pq),
    }


def build_all_phase3_silver(*, last_n_months: int = 24) -> dict[str, Any]:
    """Executa demanda mensal acumulada na BHO + clima mensal INMET + IDW H3."""
    return {
        "bho_demanda_mensal": build_silver_bho_demanda_mensal(),
        "inmet_estacao_mensal": build_silver_inmet_estacao_mensal(),
        "inmet_idw_h3_mensal": build_silver_inmet_idw_h3_mensal(last_n_months=last_n_months),
    }


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Motor Silver de Demanda BHO + Clima IDW (Fase 3).")
    parser.add_argument(
        "--last-n-months",
        type=int,
        default=24,
        help="Últimos N meses para interpolar em H3 (0 = todos os meses disponíveis)",
    )
    args = parser.parse_args()
    build_all_phase3_silver(last_n_months=args.last_n_months)
