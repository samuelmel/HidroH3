"""Testes unitários e de contrato da Fase 1 (Ingestão Bronze ANA CNARH e INMET)."""

from __future__ import annotations

import datetime as dt

import duckdb
import pytest

from hidroh3.config import PROJECT_ROOT, connect_duckdb, load_config
from hidroh3.ingest.ana_cnarh import PII_FIELDS, sanitize_cnarh_feature
from hidroh3.ingest.inmet_parser import parse_inmet_csv_bytes

BRONZE_DIR = PROJECT_ROOT / "data" / "bronze"


def test_cnarh_sanitize_removes_pii_and_normalizes_coords() -> None:
    bbox = load_config()["brazil_bbox"]
    feature = {
        "attributes": {
            "objectid": 101,
            "int_cd": 999888,
            "emp_nu_cpfcnpj": "12345678901",
            "emp_nm_responsavel": "Fulano de Tal",
            "int_nu_latitude": -15.79,
            "int_nu_longitude": -47.88,
            "tfn_ds": "Irrigação",
            "tsp_ds": "Outorgado",
            "int_qt_vazaomedia": 120.0,
        },
        "geometry": {"x": -47.8827, "y": -15.7938},
    }
    row = sanitize_cnarh_feature(
        feature,
        layer_name="outorgas_estaduais_superficiais",
        bbox=bbox,
    )
    assert row is not None
    assert "emp_nu_cpfcnpj" not in row
    assert "emp_nm_responsavel" not in row
    assert row["responsavel_hash"] is not None
    assert len(row["responsavel_hash"]) == 16
    assert abs(row["lon_4326"] - (-47.8827)) < 1e-6
    assert abs(row["lat_4326"] - (-15.7938)) < 1e-6


def test_cnarh_sanitize_rejects_inverted_coords_outside_brazil() -> None:
    bbox = load_config()["brazil_bbox"]
    # Coordenadas invertidas (lon/lat trocados -> cai fora da caixa do Brasil)
    feature = {
        "attributes": {"objectid": 1, "int_cd": 1},
        "geometry": {"x": -15.79, "y": -47.88},
    }
    assert sanitize_cnarh_feature(feature, layer_name="test", bbox=bbox) is None


def test_inmet_parser_2018_latin1_schema_drift_sentinels_and_timezone() -> None:
    """Valida as 5 defesas obrigatórias do INMET no layout antigo (2018, Latin-1, -9999)."""
    bbox = load_config()["brazil_bbox"]
    csv_text = "\n".join(
        [
            "REGIÃO:;SE",
            "UF:;MG",
            "ESTAÇÃO:;PIRAPORA",
            "CODIGO (WMO):;A545",
            "LATITUDE:;-17,35166666",
            "LONGITUDE:;-44,92027777",
            "ALTITUDE:;505,12",
            "DATA DE FUNDAÇÃO (YYYY-MM-DD):;2007-11-28",
            (
                "DATA (YYYY-MM-DD);HORA (UTC);PRECIPITAÇÃO TOTAL, HORÁRIO (mm);"
                "PRESSAO ATMOSFERICA AO NIVEL DA ESTACAO, HORARIA (mB);"
                "RADIACAO GLOBAL (KJ/m²);TEMPERATURA DO AR - BULBO SECO, HORARIA (°C);"
                "UMIDADE RELATIVA DO AR, HORARIA (%);"
            ),
            # 01:00 UTC em 2018-01-02 -> 22:00 hora local (-3h) em 2018-01-01!
            "2018-01-02;01:00;12,4;955,2;-9999;24,5;78;",
            # Sentinela -9999, precipitação negativa e umidade > 100 devem virar NULL
            "2018-01-02;02:00;-5,0;-9999,0;150,0;-9999;105;",
        ]
    )
    meta, df = parse_inmet_csv_bytes(csv_text.encode("latin-1"), bbox=bbox)
    assert meta.codigo_wmo == "A545"
    assert meta.uf == "MG"
    assert meta.utc_offset_hours == -3
    assert df is not None
    assert df.height == 2

    r0 = df.row(0, named=True)
    assert r0["data_utc"] == dt.date(2018, 1, 2)
    assert r0["hora_utc"] == 1
    assert r0["data_local"] == dt.date(2018, 1, 1)
    assert abs(r0["precipitacao_mm"] - 12.4) < 1e-6
    assert r0["radiacao_kj_m2"] is None  # -9999 virou NULL

    r1 = df.row(1, named=True)
    assert r1["precipitacao_mm"] is None  # negativo virou NULL
    assert r1["pressao_estacao_mb"] is None  # -9999,0 virou NULL
    assert r1["temp_bulbo_seco_c"] is None  # -9999 virou NULL
    assert r1["umid_rel_pct"] is None  # > 100 virou NULL


def test_inmet_parser_2020_utf8_format_and_hour_utc_suffix() -> None:
    """Valida layout 2020+ (UTF-8, YYYY/MM/DD, '2300 UTC', coluna vazia final)."""
    bbox = load_config()["brazil_bbox"]
    csv_text = "\n".join(
        [
            "REGIAO:;NE",
            "UF:;BA",
            "ESTACAO:;BARREIRAS",
            "CODIGO (WMO):;A402",
            "LATITUDE:;-12,15",
            "LONGITUDE:;-45,00",
            "ALTITUDE:;439,0",
            "DATA DE FUNDACAO:;2001-12-01",
            "Data;Hora UTC;PRECIPITAÇÃO TOTAL, HORÁRIO (mm);TEMPERATURA DO AR - BULBO SECO, HORARIA (°C);UMIDADE RELATIVA DO AR, HORARIA (%);",
            "2024/03/15;2300 UTC;0,0;28,4;62;",
        ]
    )
    meta, df = parse_inmet_csv_bytes(csv_text.encode("utf-8"), bbox=bbox)
    assert meta.codigo_wmo == "A402"
    assert df is not None
    assert df.height == 1
    r0 = df.row(0, named=True)
    assert r0["data_utc"] == dt.date(2024, 3, 15)
    assert r0["hora_utc"] == 23
    assert r0["data_local"] == dt.date(2024, 3, 15)
    assert abs(r0["temp_bulbo_seco_c"] - 28.4) < 1e-6


@pytest.mark.skipif(
    not (BRONZE_DIR / "cnarh" / "outorgas_federais_superficiais.parquet").exists(),
    reason="Bronze CNARH ainda não ingerido localmente",
)
def test_bronze_cnarh_contracts_no_pii_and_valid_bbox() -> None:
    """Valida todas as 3 camadas CNARH Bronze: 0 PII, 100% dentro do bbox Brasil, >0 linhas."""
    bbox = load_config()["brazil_bbox"]
    con = duckdb.connect(":memory:")
    try:
        for fname in (
            "outorgas_federais_superficiais.parquet",
            "outorgas_estaduais_superficiais.parquet",
            "outorgas_estaduais_subterraneas.parquet",
        ):
            pq = BRONZE_DIR / "cnarh" / fname
            assert pq.exists(), f"Faltando {pq}"
            cols = {
                r[0].lower()
                for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{pq.as_posix()}')").fetchall()
            }
            assert not (cols & PII_FIELDS), f"PII vazou em {fname}: {cols & PII_FIELDS}"

            total, out_of_bbox = con.execute(
                f"""
                SELECT
                    COUNT(*) AS total,
                    COUNT(*) FILTER (
                        WHERE lat_4326 IS NULL OR lon_4326 IS NULL
                           OR lat_4326 < ? OR lat_4326 > ?
                           OR lon_4326 < ? OR lon_4326 > ?
                    ) AS out_of_bbox
                FROM read_parquet('{pq.as_posix()}')
                """,
                [bbox["lat_min"], bbox["lat_max"], bbox["lon_min"], bbox["lon_max"]],
            ).fetchone()
            assert total > 0, f"{fname} vazio"
            assert out_of_bbox == 0, f"{fname} tem {out_of_bbox} pontos fora do bbox Brasil"
    finally:
        con.close()


@pytest.mark.skipif(
    not (BRONZE_DIR / "inmet" / "estacoes.parquet").exists(),
    reason="Bronze INMET ainda não ingerido localmente",
)
def test_bronze_inmet_contracts_zero_sentinels_and_valid_bbox() -> None:
    """Valida 10 anos INMET Bronze: 0 sentinelas <= -999, 0 precip negativa, 100% no bbox Brasil."""
    bbox = load_config()["brazil_bbox"]
    con = duckdb.connect(":memory:")
    try:
        st_pq = BRONZE_DIR / "inmet" / "estacoes.parquet"
        n_st, bad_st = con.execute(
            f"""
            SELECT
                COUNT(*),
                COUNT(*) FILTER (
                    WHERE latitude < ? OR latitude > ? OR longitude < ? OR longitude > ?
                )
            FROM read_parquet('{st_pq.as_posix()}')
            """,
            [bbox["lat_min"], bbox["lat_max"], bbox["lon_min"], bbox["lon_max"]],
        ).fetchone()
        assert n_st > 400
        assert bad_st == 0

        obs_glob = (BRONZE_DIR / "inmet" / "observacoes_horarias" / "ano=*" / "*.parquet").as_posix()
        total, bad_sentinel, bad_precip, bad_umid = con.execute(
            f"""
            SELECT
                COUNT(*) AS total,
                COUNT(*) FILTER (
                    WHERE precipitacao_mm <= -999
                       OR temp_bulbo_seco_c <= -999
                       OR umid_rel_pct <= -999
                       OR radiacao_kj_m2 <= -999
                ) AS bad_sentinel,
                COUNT(*) FILTER (WHERE precipitacao_mm < 0) AS bad_precip,
                COUNT(*) FILTER (WHERE umid_rel_pct < 0 OR umid_rel_pct > 100) AS bad_umid
            FROM read_parquet('{obs_glob}', hive_partitioning=true)
            """
        ).fetchone()
        assert total > 40_000_000
        assert bad_sentinel == 0
        assert bad_precip == 0
        assert bad_umid == 0
    finally:
        con.close()


@pytest.mark.skipif(
    not (BRONZE_DIR / "ana" / "ish_pnsh.parquet").exists(),
    reason="Bronze ANA hidrográfico ainda não ingerido localmente",
)
def test_bronze_ana_hydro_contracts_crs_bbox_and_ish_range() -> None:
    """Valida BHO 2017 5K, Q95%, Regiões Hidrográficas e ISH (PNSH) na camada Bronze."""
    bbox = load_config()["brazil_bbox"]
    con = connect_duckdb(":memory:", load_extensions=True)
    try:
        for fname, min_rows in (
            ("regioes_hidrograficas.parquet", 12),
            ("bho2017_5k_area_drenagem.parquet", 40_000),
            ("bho2017_5k_trecho_drenagem.parquet", 40_000),
            ("disponibilidade_q95.parquet", 10_000),
            ("ish_pnsh.parquet", 10_000),
        ):
            pq = BRONZE_DIR / "ana" / fname
            assert pq.exists(), f"Faltando {pq}"
            cnt = con.execute(f"SELECT COUNT(*) FROM read_parquet('{pq.as_posix()}')").fetchone()[0]
            assert cnt >= min_rows, f"{fname} tem apenas {cnt} linhas (esperado >= {min_rows})"

        # Verifica bounding box das geometrias da BHO e do ISH no Brasil
        for fname in ("bho2017_5k_area_drenagem.parquet", "ish_pnsh.parquet"):
            pq = BRONZE_DIR / "ana" / fname
            xmin, ymin, xmax, ymax = con.execute(
                f"""
                SELECT
                    MIN(ST_XMin(geom)), MIN(ST_YMin(geom)),
                    MAX(ST_XMax(geom)), MAX(ST_YMax(geom))
                FROM read_parquet('{pq.as_posix()}')
                """
            ).fetchone()
            assert xmin >= bbox["lon_min"] and xmax <= bbox["lon_max"]
            assert ymin >= bbox["lat_min"] and ymax <= bbox["lat_max"]

        # Verifica faixa numérica do ISH (1 a 5)
        bad_ish = con.execute(
            f"""
            SELECT COUNT(*)
            FROM read_parquet('{(BRONZE_DIR / "ana" / "ish_pnsh.parquet").as_posix()}')
            WHERE ire_cs_ish IS NOT NULL AND (ire_cs_ish < 1.0 OR ire_cs_ish > 5.0)
            """
        ).fetchone()[0]
        assert bad_ish == 0
    finally:
        con.close()
