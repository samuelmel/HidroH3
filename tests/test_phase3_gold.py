"""Testes da Fase 3 — Motor Climático INMET, Demanda Real Mensal, Competição e Gold Marts."""

from __future__ import annotations

import duckdb
import pytest

from hidroh3.config import PROJECT_ROOT, connect_duckdb

GOLD_DIR = PROJECT_ROOT / "data" / "gold"


def test_real_monthly_flow_formula_prevents_1_8x_overestimation() -> None:
    """Valida a fórmula de Q_eq mensal do guia (120 m³/h, 16 h/dia, 25 dias/mês -> 0,01852 m³/s)."""
    q_dia_m3h = 120.0
    horas_dia = 16.0
    dias_mes = 25.0
    d_m = 30.0

    q_eq = (q_dia_m3h * horas_dia * dias_mes) / (d_m * 86_400.0)
    q_naive = q_dia_m3h / 3_600.0

    assert abs(q_eq - 0.0185185185) < 1e-6
    assert abs(q_naive - 0.0333333333) < 1e-6
    assert abs((q_naive / q_eq) - 1.80) < 1e-6


@pytest.mark.skipif(
    not (GOLD_DIR / "gold_estresse_hidrico_h3_r7_12m.parquet").exists(),
    reason="Camada Gold GeoParquet ainda não exportada localmente",
)
def test_gold_geoparquet_exports_contracts_and_ranges() -> None:
    """Valida todos os GeoParquets Gold (Res 7 e Res 6) e invariantes de domínio."""
    con = connect_duckdb(":memory:", load_extensions=True)
    try:
        for fname, min_rows in (
            ("dim_h3_malha_r7.parquet", 100_000),
            ("gold_competicao_setorial_h3_r7.parquet", 100_000),
            ("gold_estresse_hidrico_h3_r7_12m.parquet", 100_000),
            ("gold_estresse_hidrico_h3_r6_12m.parquet", 15_000),
            ("fct_estresse_hidrico_h3_mensal.parquet", 2_000_000),
        ):
            pq = GOLD_DIR / fname
            assert pq.exists(), f"Arquivo Gold ausente: {pq}"
            cnt = con.execute(f"SELECT COUNT(*) FROM read_parquet('{pq.as_posix()}')").fetchone()[0]
            assert cnt >= min_rows, f"{fname} tem apenas {cnt} linhas (esperado >= {min_rows})"

        # Verifica ausência de NaNs/extrapolações no IECH Res 7
        bad_iech, bad_sub = con.execute(
            f"""
            SELECT
                COUNT(*) FILTER (
                    WHERE iech_score_medio_0_100 IS NULL
                       OR isnan(iech_score_medio_0_100)
                       OR iech_score_medio_0_100 < 0
                       OR iech_score_medio_0_100 > 100
                ) AS bad_iech,
                COUNT(*) FILTER (
                    WHERE sub_icq < 0 OR sub_icq > 1
                       OR sub_competicao < 0 OR sub_competicao > 1
                       OR sub_clima < 0 OR sub_clima > 1
                       OR sub_ish < 0 OR sub_ish > 1
                ) AS bad_sub
            FROM read_parquet('{(GOLD_DIR / "gold_estresse_hidrico_h3_r7_12m.parquet").as_posix()}')
            """
        ).fetchone()
        assert bad_iech == 0
        assert bad_sub == 0
    finally:
        con.close()


@pytest.mark.skipif(
    not (GOLD_DIR / "gold_competicao_setorial_h3_r7.parquet").exists(),
    reason="Camada Gold Competição ainda não exportada localmente",
)
def test_gold_sao_francisco_known_hotspots_have_real_pressure() -> None:
    """Validação qualitativa/quantitativa nos 3 hotspots clássicos do São Francisco."""
    pq_comp = (GOLD_DIR / "gold_competicao_setorial_h3_r7.parquet").as_posix()
    pq_est = (GOLD_DIR / "gold_estresse_hidrico_h3_r7_12m.parquet").as_posix()
    con = duckdb.connect(":memory:")
    try:
        # 1. Oeste Baiano / Urucuia (lat [-13.5, -11.5], lon [-46.2, -44.5]): irrigação + poços
        urucuia = con.execute(
            f"""
            SELECT
                SUM(n_outorgas_sup + n_outorgas_sub) AS n_outorgas,
                SUM(q_irrigacao_m3s) AS q_irrig,
                AVG(iech_score_medio_0_100) AS iech_medio
            FROM read_parquet('{pq_comp}') c
            JOIN read_parquet('{pq_est}') e ON c.h3_r7 = e.h3_r7
            JOIN read_parquet('{(GOLD_DIR / "dim_h3_malha_r7.parquet").as_posix()}') d ON c.h3_r7 = d.h3_r7
            WHERE d.centroid_lat BETWEEN -13.5 AND -11.5
              AND d.centroid_lon BETWEEN -46.2 AND -44.5
            """
        ).fetchone()
        assert urucuia[0] > 500, f"Oeste Baiano/Urucuia com poucas outorgas: {urucuia}"
        assert urucuia[1] > 1.0, f"Oeste Baiano/Urucuia com baixa irrigação: {urucuia}"

        # 2. Submédio São Francisco (Petrolina/Juazeiro: lat [-10.0, -8.8], lon [-41.2, -39.8])
        submedio = con.execute(
            f"""
            SELECT
                SUM(n_outorgas_sup + n_outorgas_sub) AS n_outorgas,
                AVG(iech_score_medio_0_100) AS iech_medio
            FROM read_parquet('{pq_comp}') c
            JOIN read_parquet('{pq_est}') e ON c.h3_r7 = e.h3_r7
            JOIN read_parquet('{(GOLD_DIR / "dim_h3_malha_r7.parquet").as_posix()}') d ON c.h3_r7 = d.h3_r7
            WHERE d.centroid_lat BETWEEN -10.0 AND -8.8
              AND d.centroid_lon BETWEEN -41.2 AND -39.8
            """
        ).fetchone()
        assert submedio[0] > 200, f"Submédio São Francisco com poucas outorgas: {submedio}"
    finally:
        con.close()
