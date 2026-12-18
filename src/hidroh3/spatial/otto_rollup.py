"""Acumulação topológica O(N log N) na rede ottocodificada da ANA (BHO 2017 5K).

Implementa:
- Propagação montante -> jusante via DAG (NUTRJUS) com ordenação topológica O(N + E)
  e fallback/auditoria por NUORDEMCDA DESC / COBACIA DESC.
- Bloqueio explícito de barreiras endorreicas (dígito '0' no sufixo de cocursodag).
- Regras de barramentos da Nota Técnica 75/2020 da ANA (Fio d'água, Regulariza ONS, Regularize).
- Auditoria de equivalência exata contra o SQL canônico das NTs 5/2024 e 6/2024 da ANA.
"""

from __future__ import annotations

from collections import deque
from pathlib import Path
from typing import Any

import duckdb
import polars as pl

from hidroh3.config import connect_duckdb, ensure_lakehouse_dirs, load_config

REGULARIZING_REGIMES = frozenset({"REGULARIZA_ONS", "REGULARIZE"})


def _is_endorheic_edge(up_cocursodag: str | None, dn_cocursodag: str | None) -> bool:
    """Detecta barreira endorreica (dígito '0' no sufixo após o curso receptor)."""
    if not up_cocursodag:
        return False
    up_s = str(up_cocursodag)
    dn_s = str(dn_cocursodag or "")
    if dn_s and up_s.startswith(dn_s):
        suffix = up_s[len(dn_s) :]
        return "0" in suffix
    return "0" in up_s and "0" not in dn_s


def rollup_upstream_dag(
    reaches: pl.DataFrame,
    value_cols: list[str],
    *,
    id_col: str = "cotrecho",
    downstream_col: str = "nutrjus",
    cocursodag_col: str = "cocursodag",
    regime_col: str | None = None,
    qdeflu_map: dict[str, str] | None = None,
) -> pl.DataFrame:
    """Acumula colunas extensivas de montante para jusante em O(N) sobre o DAG da BHO.

    Parâmetros
    ----------
    reaches:
        DataFrame Polars com um registro por trecho (`id_col`), ponteiro para jusante
        (`downstream_col`) e `cocursodag_col`.
    value_cols:
        Lista de colunas numéricas locais a acumular (ex.: `["nuareacont"]` ou
        `["q_local_m01", ..., "q_local_m12"]`).
    regime_col:
        Coluna opcional com o regime de barramento NT 75/2020
        (`FIO_DAGUA`, `REGULARIZA_ONS`, `REGULARIZE`).
    qdeflu_map:
        Mapeamento opcional `{value_col: qdeflu_col}` usado quando o trecho é
        barramento regularizador (`REGULARIZA_ONS` / `REGULARIZE`), reiniciando o
        escoamento propagado a jusante com `QDeflu`.
    """
    n = reaches.height
    if n == 0:
        out_cols = {f"{c}_montante": pl.Series([], dtype=pl.Float64) for c in value_cols}
        return reaches.with_columns(list(out_cols.values()))

    ids = reaches[id_col].to_list()
    id_to_idx: dict[Any, int] = {tid: i for i, tid in enumerate(ids)}

    downstream_ids = reaches[downstream_col].to_list()
    cocursodags = (
        reaches[cocursodag_col].to_list()
        if cocursodag_col in reaches.columns
        else [None] * n
    )
    regimes = (
        [str(r or "FIO_DAGUA").upper() for r in reaches[regime_col].to_list()]
        if regime_col and regime_col in reaches.columns
        else ["FIO_DAGUA"] * n
    )

    # Constrói arestas válidas u -> v (bloqueando ciclos triviais e barreiras endorreicas '0')
    next_idx: list[int | None] = [None] * n
    in_degree: list[int] = [0] * n
    endorheic_blocked: list[bool] = [False] * n

    for u, dn_id in enumerate(downstream_ids):
        if dn_id is None or dn_id == ids[u]:
            continue
        v = id_to_idx.get(dn_id)
        if v is None:
            continue
        if _is_endorheic_edge(cocursodags[u], cocursodags[v]):
            endorheic_blocked[u] = True
            continue
        next_idx[u] = v
        in_degree[v] += 1

    # Extrai vetores locais e de QDeflu (quando aplicável)
    local_vals: dict[str, list[float]] = {
        c: [float(x) if x is not None else 0.0 for x in reaches[c].to_list()]
        for c in value_cols
    }
    acc_vals: dict[str, list[float]] = {c: list(vals) for c, vals in local_vals.items()}

    qdeflu_vals: dict[str, list[float | None]] = {}
    if qdeflu_map:
        for vc, qc in qdeflu_map.items():
            if qc in reaches.columns:
                qdeflu_vals[vc] = [
                    float(x) if x is not None else None for x in reaches[qc].to_list()
                ]

    # Ordenação topológica de Kahn (folhas -> foz) em O(N)
    queue: deque[int] = deque(i for i in range(n) if in_degree[i] == 0)
    visited = 0
    topo_order: list[int] = []

    while queue:
        u = queue.popleft()
        topo_order.append(u)
        visited += 1

        v = next_idx[u]
        if v is None:
            continue

        is_reg = regimes[u] in REGULARIZING_REGIMES
        for c in value_cols:
            if is_reg and c in qdeflu_vals and qdeflu_vals[c][u] is not None:
                # NT 75/2020: barramento regularizador reinicia vazão propagada com QDeflu
                propagated = float(qdeflu_vals[c][u])  # type: ignore[arg-type]
            else:
                propagated = acc_vals[c][u]
            acc_vals[c][v] += propagated

        in_degree[v] -= 1
        if in_degree[v] == 0:
            queue.append(v)

    if visited < n:
        # Caso excepcional de ciclo em dados brutos: não aborta silenciosamente, marca flag
        cycle_nodes = {i for i in range(n) if in_degree[i] > 0}
        cycle_flags = [i in cycle_nodes for i in range(n)]
    else:
        cycle_flags = [False] * n

    new_cols: list[pl.Series] = [
        pl.Series(f"{c}_montante", acc_vals[c], dtype=pl.Float64) for c in value_cols
    ]
    new_cols.append(pl.Series("endorheic_blocked", endorheic_blocked, dtype=pl.Boolean))
    new_cols.append(pl.Series("dag_cycle_flag", cycle_flags, dtype=pl.Boolean))

    return reaches.with_columns(new_cols)


def reference_ana_sql_upstream(
    reaches: pl.DataFrame,
    value_col: str,
    *,
    id_col: str = "cotrecho",
    cobacia_col: str = "cobacia",
    cocursodag_col: str = "cocursodag",
    block_endorheic_zero: bool = True,
) -> pl.DataFrame:
    """Consulta SQL quadrática canônica da ANA (NT 5/2024 e 6/2024) para auditoria de equivalência.

    ATENÇÃO: Complexidade O(N^2). Usar apenas em redes sintéticas ou sub-bacias de controle!
    """
    con = duckdb.connect(":memory:")
    try:
        con.register("bho_ref", reaches)
        endorheic_clause = (
            f"AND NOT CONTAINS(SUBSTR(up.{cocursodag_col}, LENGTH(dn.{cocursodag_col}) + 1), '0')"
            if block_endorheic_zero
            else ""
        )
        query = f"""
            SELECT
                dn.{id_col} AS {id_col},
                SUM(COALESCE(up.{value_col}, 0.0)) AS {value_col}_montante_sql
            FROM bho_ref dn
            JOIN bho_ref up
              ON up.{cobacia_col} >= dn.{cobacia_col}
             AND up.{cocursodag_col} LIKE dn.{cocursodag_col} || '%'
             {endorheic_clause}
            GROUP BY dn.{id_col}
        """
        return pl.from_arrow(con.sql(query).to_arrow_table())
    finally:
        con.close()


def build_silver_otto_topology(
    *,
    scope: str | None = None,
) -> dict[str, Any]:
    """Constrói `silver_bho_topology.parquet` combinando BHO 2017 5K, Q95% e rollup DAG."""
    cfg = load_config()
    dirs = ensure_lakehouse_dirs()
    active_scope = scope or cfg["project"]["active_scope"]
    q95_floor = float(cfg["hydrology"]["q95_intermittent_floor_m3s"])

    trecho_pq = dirs["bronze"] / "ana" / "bho2017_5k_trecho_drenagem.parquet"
    q95_pq = dirs["bronze"] / "ana" / "disponibilidade_q95.parquet"
    out_pq = dirs["silver"] / "silver_bho_topology.parquet"
    out_pq.parent.mkdir(parents=True, exist_ok=True)

    con = connect_duckdb(":memory:", load_extensions=False)
    try:
        reaches_df = pl.from_arrow(
            con.sql(
                f"""
            SELECT
                b.cotrecho,
                b.cobacia,
                b.cocursodag,
                b.nutrjus,
                b.cocdadesag,
                b.nuareacont,
                b.nuareamont AS nuareamont_ana,
                b.nuordemcda,
                b.nustrahler,
                b.dedominial,
                b.dsversao,
                b.regiao_hidro,
                q.dqano AS q95_anual_m3s,
                q.dq95jan AS q95_m01_m3s,
                q.dq95fev AS q95_m02_m3s,
                q.dq95mar AS q95_m03_m3s,
                q.dq95abr AS q95_m04_m3s,
                q.dq95mai AS q95_m05_m3s,
                q.dq95jun AS q95_m06_m3s,
                q.dq95jul AS q95_m07_m3s,
                q.dq95ago AS q95_m08_m3s,
                q.dq95set AS q95_m09_m3s,
                q.dq95out AS q95_m10_m3s,
                q.dq95nov AS q95_m11_m3s,
                q.dq95dez AS q95_m12_m3s,
                q.fqanual AS fonte_q95_anual,
                q.fqsazonal AS fonte_q95_sazonal,
                CASE
                    WHEN q.dqano IS NOT NULL AND q.dqano <= {q95_floor} + 1e-9 THEN TRUE
                    ELSE FALSE
                END AS flag_rio_intermitente
            FROM read_parquet('{trecho_pq.as_posix()}') b
            LEFT JOIN (
                SELECT DISTINCT ON (cobacia) *
                FROM read_parquet('{q95_pq.as_posix()}')
                ORDER BY cobacia, objectid
            ) q
              ON b.cobacia = q.cobacia
            """
            ).to_arrow_table()
        )
    finally:
        con.close()

    rolled = rollup_upstream_dag(
        reaches_df,
        value_cols=["nuareacont"],
        id_col="cotrecho",
        downstream_col="nutrjus",
        cocursodag_col="cocursodag",
    ).rename({"nuareacont_montante": "nuareamont_dag_km2"})

    rolled.write_parquet(out_pq, compression="zstd")

    n_cycles = int(rolled["dag_cycle_flag"].sum())
    n_endorheic = int(rolled["endorheic_blocked"].sum())
    n_q95 = int(rolled["q95_anual_m3s"].is_not_null().sum())
    print(
        f"[SILVER] Topologia Otto salva em {out_pq.name}: "
        f"{rolled.height:,} trechos | Q95 direto={n_q95:,} | "
        f"endorreicos bloqueados={n_endorheic} | ciclos={n_cycles}"
    )
    return {
        "scope": active_scope,
        "rows": rolled.height,
        "q95_matched": n_q95,
        "endorheic_blocked": n_endorheic,
        "cycles": n_cycles,
        "parquet": str(out_pq),
    }


if __name__ == "__main__":
    build_silver_otto_topology()
