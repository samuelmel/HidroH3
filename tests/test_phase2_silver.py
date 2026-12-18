"""Testes da Fase 2 — Silver Dual-Index (Otto Pfafstetter O(N log N) + Pontes BHO/ISH <-> H3)."""

from __future__ import annotations

import duckdb
import polars as pl
import pytest

from hidroh3.config import PROJECT_ROOT
from hidroh3.spatial.otto_rollup import reference_ana_sql_upstream, rollup_upstream_dag

SILVER_DIR = PROJECT_ROOT / "data" / "silver"
BRONZE_DIR = PROJECT_ROOT / "data" / "bronze"


def test_otto_rollup_matches_official_ana_sql_with_zero_divergences() -> None:
    """Audita equivalência exata entre DAG O(N) e SQL quadrático oficial da ANA (4 ordens)."""
    reaches = pl.DataFrame(
        [
            # Curso principal '74' (ordem 1): 749 -> 747 -> 745 -> 743 -> 741 (foz)
            {"cotrecho": 1, "cobacia": "741", "cocursodag": "74", "nutrjus": None, "demanda": 10.0},
            {"cotrecho": 2, "cobacia": "743", "cocursodag": "74", "nutrjus": 1, "demanda": 5.0},
            {"cotrecho": 3, "cobacia": "745", "cocursodag": "74", "nutrjus": 2, "demanda": 7.0},
            {"cotrecho": 4, "cobacia": "747", "cocursodag": "74", "nutrjus": 3, "demanda": 3.0},
            {"cotrecho": 5, "cobacia": "749", "cocursodag": "74", "nutrjus": 4, "demanda": 12.0},
            # Tributário par '742' deságua em 741 (ordem 2)
            {"cotrecho": 6, "cobacia": "7421", "cocursodag": "742", "nutrjus": 1, "demanda": 4.0},
            {"cotrecho": 7, "cobacia": "7423", "cocursodag": "742", "nutrjus": 6, "demanda": 6.0},
            # Sub-tributário '7422' deságua em 7421 (ordem 3)
            {"cotrecho": 8, "cobacia": "74221", "cocursodag": "7422", "nutrjus": 6, "demanda": 2.5},
            {"cotrecho": 9, "cobacia": "74222", "cocursodag": "74222", "nutrjus": 8, "demanda": 1.5},
            # Tributário par '744' deságua em 743 (ordem 2)
            {"cotrecho": 10, "cobacia": "7441", "cocursodag": "744", "nutrjus": 2, "demanda": 8.0},
            {"cotrecho": 11, "cobacia": "7443", "cocursodag": "744", "nutrjus": 10, "demanda": 9.0},
        ]
    )

    dag_res = rollup_upstream_dag(reaches, value_cols=["demanda"])
    sql_res = reference_ana_sql_upstream(reaches, value_col="demanda", block_endorheic_zero=True)

    joined = dag_res.join(sql_res, on="cotrecho", how="inner")
    assert joined.height == reaches.height
    diffs = (joined["demanda_montante"] - joined["demanda_montante_sql"]).abs()
    assert float(diffs.max()) < 1e-9


def test_otto_rollup_blocks_nested_endorheic_digit_zero() -> None:
    """Valida bloqueio do bug do dígito 0 (sub-bacia endorreica '7430' não escoa para '741')."""
    reaches = pl.DataFrame(
        [
            {"cotrecho": 1, "cobacia": "741", "cocursodag": "74", "nutrjus": None, "demanda": 10.0},
            {"cotrecho": 2, "cobacia": "743", "cocursodag": "74", "nutrjus": 1, "demanda": 5.0},
            # Sub-bacia endorreica aninhada com dígito 0 apontando erroneamente para 743
            {"cotrecho": 3, "cobacia": "7430", "cocursodag": "7430", "nutrjus": 2, "demanda": 100.0},
        ]
    )

    dag_res = rollup_upstream_dag(reaches, value_cols=["demanda"])
    sql_safe = reference_ana_sql_upstream(reaches, value_col="demanda", block_endorheic_zero=True)
    sql_naive = reference_ana_sql_upstream(reaches, value_col="demanda", block_endorheic_zero=False)

    # DAG e SQL blindado devem ambos resultar em 15.0 na foz (bloqueando os 100.0 de 7430)
    foz_dag = float(dag_res.filter(pl.col("cotrecho") == 1)["demanda_montante"][0])
    foz_safe = float(sql_safe.filter(pl.col("cotrecho") == 1)["demanda_montante_sql"][0])
    foz_naive = float(sql_naive.filter(pl.col("cotrecho") == 1)["demanda_montante_sql"][0])

    assert abs(foz_dag - 15.0) < 1e-9
    assert abs(foz_safe - 15.0) < 1e-9
    assert abs(foz_naive - 115.0) < 1e-9  # prova que o SQL ingênuo produziria falso positivo
    assert bool(dag_res.filter(pl.col("cotrecho") == 3)["endorheic_blocked"][0]) is True


def test_otto_rollup_nt75_regularizing_dam_resets_flow_to_qdeflu() -> None:
    """Valida regra da NT 75/2020: barramento Regulariza ONS reinicia propagação com QDeflu."""
    reaches = pl.DataFrame(
        [
            {
                "cotrecho": 1,
                "cobacia": "741",
                "cocursodag": "74",
                "nutrjus": None,
                "q_nat": 20.0,
                "regime": "FIO_DAGUA",
                "qdeflu": None,
            },
            {
                "cotrecho": 2,
                "cobacia": "743",
                "cocursodag": "74",
                "nutrjus": 1,
                "q_nat": 10.0,
                "regime": "REGULARIZA_ONS",
                "qdeflu": 500.0,  # reservatório regulariza saída para 500 m³/s
            },
            {
                "cotrecho": 3,
                "cobacia": "745",
                "cocursodag": "74",
                "nutrjus": 2,
                "q_nat": 80.0,
                "regime": "FIO_DAGUA",
                "qdeflu": None,
            },
        ]
    )

    res = rollup_upstream_dag(
        reaches,
        value_cols=["q_nat"],
        regime_col="regime",
        qdeflu_map={"q_nat": "qdeflu"},
    )
    # Trecho 2 acumula 80+10=90 internamente, mas propaga QDeflu=500 para o trecho 1 -> 500+20=520
    q_t2 = float(res.filter(pl.col("cotrecho") == 2)["q_nat_montante"][0])
    q_t1 = float(res.filter(pl.col("cotrecho") == 1)["q_nat_montante"][0])
    assert abs(q_t2 - 90.0) < 1e-9
    assert abs(q_t1 - 520.0) < 1e-9


@pytest.mark.skipif(
    not (SILVER_DIR / "silver_bridge_bho_h3_r7.parquet").exists(),
    reason="Silver Fase 2 ainda não materializada localmente",
)
def test_silver_bridge_bho_mass_conservation_and_zero_orphans() -> None:
    """Valida conservação de massa (SUM(weight_bho_to_h3) == 1) e 0 microbacias órfãs no piloto."""
    bridge_pq = SILVER_DIR / "silver_bridge_bho_h3_r7.parquet"
    src_pq = BRONZE_DIR / "ana" / "bho2017_5k_area_drenagem.parquet"
    con = duckdb.connect(":memory:")
    try:
        bad_mass, n_bho_mapped = con.execute(
            f"""
            WITH sums AS (
                SELECT cotrecho, SUM(weight_bho_to_h3) AS w_sum
                FROM read_parquet('{bridge_pq.as_posix()}')
                GROUP BY cotrecho
            )
            SELECT
                COUNT(*) FILTER (WHERE ABS(w_sum - 1.0) >= 0.001) AS bad_mass,
                COUNT(*) AS n_bho_mapped
            FROM sums
            """
        ).fetchone()
        n_bho_src = con.execute(
            f"SELECT COUNT(DISTINCT cotrecho) FROM read_parquet('{src_pq.as_posix()}')"
        ).fetchone()[0]
        assert bad_mass == 0, f"{bad_mass} microbacias violaram conservação de massa"
        assert n_bho_mapped == n_bho_src, (
            f"Microbacias órfãs na ponte BHO-H3: {n_bho_src - n_bho_mapped}"
        )
    finally:
        con.close()


@pytest.mark.skipif(
    not (SILVER_DIR / "silver_bridge_ish2013_h3_r7.parquet").exists(),
    reason="Silver ISH-H3 ainda não materializada localmente",
)
def test_silver_bridge_ish_mass_conservation_and_zero_orphans() -> None:
    """Valida conservação de massa e 0 ottobacias BHO 2013 órfãs na ponte ISH-H3."""
    bridge_pq = SILVER_DIR / "silver_bridge_ish2013_h3_r7.parquet"
    src_pq = BRONZE_DIR / "ana" / "ish_pnsh.parquet"
    con = duckdb.connect(":memory:")
    try:
        bad_mass, n_ish_mapped = con.execute(
            f"""
            WITH sums AS (
                SELECT ace_cd, SUM(weight_ish_to_h3) AS w_sum
                FROM read_parquet('{bridge_pq.as_posix()}')
                GROUP BY ace_cd
            )
            SELECT
                COUNT(*) FILTER (WHERE ABS(w_sum - 1.0) >= 0.001) AS bad_mass,
                COUNT(*) AS n_ish_mapped
            FROM sums
            """
        ).fetchone()
        n_ish_src = con.execute(
            f"SELECT COUNT(DISTINCT ace_cd) FROM read_parquet('{src_pq.as_posix()}')"
        ).fetchone()[0]
        assert bad_mass == 0
        assert n_ish_mapped == n_ish_src, (
            f"Ottobacias ISH órfãs na ponte ISH-H3: {n_ish_src - n_ish_mapped}"
        )
    finally:
        con.close()


@pytest.mark.skipif(
    not (SILVER_DIR / "silver_bho_topology.parquet").exists(),
    reason="Silver Topologia Otto ainda não materializada localmente",
)
def test_silver_otto_topology_monotonicity_in_sao_francisco() -> None:
    """Valida ausência de ciclos e monotonicidade montante -> jusante na rede real do piloto."""
    topo_pq = SILVER_DIR / "silver_bho_topology.parquet"
    con = duckdb.connect(":memory:")
    try:
        n_cycles, n_violations = con.execute(
            f"""
            WITH t AS (
                SELECT cotrecho, nutrjus, nuareamont_dag_km2, dag_cycle_flag, endorheic_blocked
                FROM read_parquet('{topo_pq.as_posix()}')
            )
            SELECT
                (SELECT COUNT(*) FROM t WHERE dag_cycle_flag) AS n_cycles,
                (
                    SELECT COUNT(*)
                    FROM t up
                    JOIN t dn ON up.nutrjus = dn.cotrecho
                    WHERE NOT up.endorheic_blocked
                      AND dn.nuareamont_dag_km2 + 1e-6 < up.nuareamont_dag_km2
                ) AS n_violations
            """
        ).fetchone()
        assert n_cycles == 0
        assert n_violations == 0
    finally:
        con.close()
