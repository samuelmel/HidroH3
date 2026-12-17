"""Ingestão vetorial e tabular da ANA: Regiões Hidrográficas, BHO 2017 5K, Q95% e ISH (PNSH)."""

from __future__ import annotations

import json
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx

from hidroh3.config import connect_duckdb, ensure_lakehouse_dirs, load_config

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    )
}

ANA_URLS = {
    "regioes_hidrograficas": (
        f"https://www.snirh.gov.br/arcgis/rest/services/DADOSABERTOS/"
        f"{quote('Regiões_Hidrográficas')}/MapServer/0"
    ),
    "bho2017_5k_area_gpkg": (
        "https://metadados.snirh.gov.br/files/f7b1fc91-f5bc-4d0d-9f4f-f4e5061e5d8f/"
        "geoft_bho_2017_5k_area_drenagem.gpkg"
    ),
    "bho2017_5k_trecho_gpkg": (
        "https://metadados.snirh.gov.br/files/f7b1fc91-f5bc-4d0d-9f4f-f4e5061e5d8f/"
        "geoft_bho_2017_5k_trecho_drenagem.gpkg"
    ),
    "disponibilidade_q95": (
        "https://www.snirh.gov.br/arcgis/rest/services/SPR/"
        "Disponibilidade_hidrica_2020/MapServer/0"
    ),
    "ish_pnsh": (
        f"https://www.snirh.gov.br/arcgis/rest/services/SPR/"
        f"{quote('ISH_Dimensão_Humana_PNSH')}/FeatureServer/0"
    ),
}


def download_resumable_file(
    url: str,
    target: Path,
    *,
    force_refresh: bool = False,
    timeout: float = 300.0,
) -> Path:
    """Download resumível (.part) com verificação de tamanho para artefatos grandes (.gpkg)."""
    target.parent.mkdir(parents=True, exist_ok=True)
    part = target.with_suffix(target.suffix + ".part")

    if target.exists() and not force_refresh and target.stat().st_size > 1_000_000:
        return target

    if force_refresh and part.exists():
        part.unlink()

    existing_size = part.stat().st_size if part.exists() else 0
    headers = dict(DEFAULT_HEADERS)
    if existing_size > 0:
        headers["Range"] = f"bytes={existing_size}-"

    with httpx.Client(timeout=timeout, follow_redirects=True) as client:
        with client.stream("GET", url, headers=headers) as resp:
            if resp.status_code == 416 and part.exists():
                part.replace(target)
                return target
            resp.raise_for_status()

            mode = "ab" if resp.status_code == 206 and existing_size > 0 else "wb"
            expected_total: int | None = None
            content_range = resp.headers.get("content-range")
            if content_range and "/" in content_range:
                total_str = content_range.rsplit("/", 1)[-1]
                if total_str.isdigit():
                    expected_total = int(total_str)
            elif resp.headers.get("content-length", "").isdigit():
                expected_total = int(resp.headers["content-length"]) + (
                    existing_size if mode == "ab" else 0
                )

            downloaded = existing_size if mode == "ab" else 0
            last_report = downloaded
            with part.open(mode) as fh:
                for chunk in resp.iter_bytes(chunk_size=1024 * 1024):
                    if chunk:
                        fh.write(chunk)
                        downloaded += len(chunk)
                        if downloaded - last_report >= 50 * 1024 * 1024:
                            if expected_total:
                                pct = 100.0 * downloaded / expected_total
                                print(
                                    f"  [DL] {target.name}: {downloaded / 1e6:.1f} / "
                                    f"{expected_total / 1e6:.1f} MB ({pct:.1f}%)"
                                )
                            last_report = downloaded

    final_size = part.stat().st_size
    if expected_total is not None and final_size < expected_total:
        raise IOError(f"Download incompleto de {target.name}: {final_size}/{expected_total} bytes")
    part.replace(target)
    return target


def ingest_regioes_hidrograficas(
    *,
    scope: str | None = None,
) -> tuple[Path, dict[str, float]]:
    """Baixa Regiões Hidrográficas (CNRH) em EPSG:4326 e retorna caminho Bronze + bbox do escopo."""
    cfg = load_config()
    dirs = ensure_lakehouse_dirs()
    active_scope = scope or cfg["project"]["active_scope"]
    rh_nome = cfg["scopes"][active_scope]["regiao_hidro_nome"]

    raw_geojson = dirs["raw"] / "ana" / "regioes_hidrograficas.geojson"
    raw_geojson.parent.mkdir(parents=True, exist_ok=True)
    bronze_pq = dirs["bronze"] / "ana" / "regioes_hidrograficas.parquet"
    bronze_pq.parent.mkdir(parents=True, exist_ok=True)

    if not raw_geojson.exists() or raw_geojson.stat().st_size < 1000:
        print("[ANA] Baixando Regiões Hidrográficas (CNRH) em GeoJSON EPSG:4326 ...")
        with httpx.Client(timeout=60.0, follow_redirects=True, headers=DEFAULT_HEADERS) as client:
            resp = client.get(
                f"{ANA_URLS['regioes_hidrograficas']}/query",
                params={
                    "where": "1=1",
                    "outFields": "*",
                    "outSR": "4326",
                    "f": "geojson",
                },
            )
            resp.raise_for_status()
            raw_geojson.write_bytes(resp.content)

    con = connect_duckdb(":memory:", load_extensions=True)
    try:
        con.execute(
            f"""
            COPY (
                SELECT
                    OBJECTID AS objectid,
                    RHI_CD AS rhi_cd,
                    RHI_NM AS rhi_nm,
                    ST_SetCRS(ST_MakeValid(geom), 'EPSG:4326') AS geom
                FROM ST_Read('{raw_geojson.as_posix()}')
            ) TO '{bronze_pq.as_posix()}'
            (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )

        if active_scope == "nacional":
            bbox = cfg["brazil_bbox"]
            envelope = {
                "xmin": float(bbox["lon_min"]),
                "ymin": float(bbox["lat_min"]),
                "xmax": float(bbox["lon_max"]),
                "ymax": float(bbox["lat_max"]),
            }
        else:
            row = con.execute(
                f"""
                SELECT
                    MIN(ST_XMin(geom)) AS xmin,
                    MIN(ST_YMin(geom)) AS ymin,
                    MAX(ST_XMax(geom)) AS xmax,
                    MAX(ST_YMax(geom)) AS ymax
                FROM read_parquet('{bronze_pq.as_posix()}')
                WHERE UPPER(rhi_nm) LIKE '%' || UPPER(?) || '%'
                """,
                [rh_nome],
            ).fetchone()
            if row is None or row[0] is None:
                raise RuntimeError(
                    f"Região Hidrográfica '{rh_nome}' não encontrada em {bronze_pq}"
                )
            envelope = {
                "xmin": float(row[0]),
                "ymin": float(row[1]),
                "xmax": float(row[2]),
                "ymax": float(row[3]),
            }
    finally:
        con.close()

    print(f"[ANA] Regiões Hidrográficas salvas em {bronze_pq.name}; envelope {active_scope}={envelope}")
    return bronze_pq, envelope


def ingest_bho_2017_5k(
    rh_bronze_parquet: Path,
    *,
    scope: str | None = None,
    force_refresh: bool = False,
) -> dict[str, Any]:
    """Baixa .gpkg oficiais da BHO 2017 5K e gera Bronze GeoParquet em EPSG:4326 com recorte RH."""
    cfg = load_config()
    dirs = ensure_lakehouse_dirs()
    active_scope = scope or cfg["project"]["active_scope"]
    scope_cfg = cfg["scopes"][active_scope]
    rh_code = scope_cfg["regiao_hidro_code"]
    rh_nome = scope_cfg["regiao_hidro_nome"]

    raw_ana = dirs["raw"] / "ana"
    bronze_ana = dirs["bronze"] / "ana"
    bronze_ana.mkdir(parents=True, exist_ok=True)

    targets = [
        (
            "bho2017_5k_area_drenagem",
            ANA_URLS["bho2017_5k_area_gpkg"],
            raw_ana / "geoft_bho_2017_5k_area_drenagem.gpkg",
            bronze_ana / "bho2017_5k_area_drenagem.parquet",
        ),
        (
            "bho2017_5k_trecho_drenagem",
            ANA_URLS["bho2017_5k_trecho_gpkg"],
            raw_ana / "geoft_bho_2017_5k_trecho_drenagem.gpkg",
            bronze_ana / "bho2017_5k_trecho_drenagem.parquet",
        ),
    ]

    summary: dict[str, Any] = {}
    for name, url, gpkg_path, out_pq in targets:
        print(f"[ANA] Baixando/verificando {gpkg_path.name} ...")
        download_resumable_file(url, gpkg_path, force_refresh=force_refresh)

        print(f"[ANA] Convertendo {gpkg_path.name} -> {out_pq.name} (escopo={active_scope}) ...")
        con = connect_duckdb(":memory:", load_extensions=True)
        try:
            # Inspeciona colunas do gpkg
            desc = con.execute(
                f"DESCRIBE SELECT * FROM ST_Read('{gpkg_path.as_posix()}')"
            ).fetchall()
            geom_col = next(
                (r[0] for r in desc if "GEOMETRY" in str(r[1]).upper()),
                "geom",
            )
            attr_cols = [r[0] for r in desc if r[0] != geom_col]
            attr_select = ", ".join(f'b."{c}" AS "{c.lower()}"' for c in attr_cols)

            if active_scope == "nacional":
                # Recorte nacional com tag de RH via SPATIAL_JOIN (predicado único no ON)
                con.execute(
                    f"""
                    CREATE TEMP TABLE bho_src AS
                    SELECT
                        {", ".join(f'"{c}" AS "{c.lower()}"' for c in attr_cols)},
                        ST_SetCRS(
                            ST_Transform(
                                ST_MakeValid("{geom_col}"),
                                'EPSG:4674',
                                'EPSG:4326',
                                always_xy := true
                            ),
                            'EPSG:4326'
                        ) AS geom
                    FROM ST_Read('{gpkg_path.as_posix()}')
                    """
                )
                con.execute(
                    f"""
                    COPY (
                        SELECT
                            b.*,
                            'NACIONAL' AS regiao_hidro
                        FROM bho_src b
                        ORDER BY ST_Hilbert(b.geom)
                    ) TO '{out_pq.as_posix()}'
                    (FORMAT PARQUET, COMPRESSION ZSTD)
                    """
                )
            else:
                # Carrega polígono oficial da RH alvo e aplica SPATIAL_JOIN com predicado único
                con.execute(
                    f"""
                    CREATE TEMP TABLE target_rh AS
                    SELECT rhi_nm, ST_SetCRS(geom, 'EPSG:4326') AS geom
                    FROM read_parquet('{rh_bronze_parquet.as_posix()}')
                    WHERE UPPER(rhi_nm) LIKE '%' || UPPER(?) || '%'
                    """,
                    [rh_nome],
                )
                con.execute(
                    f"""
                    CREATE TEMP TABLE bho_raw AS
                    SELECT
                        {", ".join(f'"{c}"' for c in attr_cols)},
                        ST_SetCRS(
                            ST_Transform(
                                ST_MakeValid("{geom_col}"),
                                'EPSG:4674',
                                'EPSG:4326',
                                always_xy := true
                            ),
                            'EPSG:4326'
                        ) AS geom
                    FROM ST_Read('{gpkg_path.as_posix()}')
                    """
                )
                con.execute(
                    f"""
                    COPY (
                        SELECT
                            {attr_select},
                            '{rh_code}' AS regiao_hidro,
                            b.geom
                        FROM bho_raw b
                        JOIN target_rh r
                          ON ST_Intersects(b.geom, r.geom)
                        ORDER BY ST_Hilbert(b.geom)
                    ) TO '{out_pq.as_posix()}'
                    (FORMAT PARQUET, COMPRESSION ZSTD)
                    """
                )

            cnt = con.execute(
                f"SELECT COUNT(*) FROM read_parquet('{out_pq.as_posix()}')"
            ).fetchone()[0]
            summary[name] = {"rows": int(cnt), "parquet": str(out_pq)}
            print(f"[ANA] {name}: {cnt:,} feições salvas em {out_pq.name}")
        finally:
            con.close()

    return summary


def _fetch_arcgis_geojson_pages(
    service_url: str,
    *,
    oid_field: str,
    page_size: int,
    envelope: dict[str, float] | None,
    return_geometry: bool,
    out_ndjson: Path,
    max_workers: int = 6,
    polygon_rings: list[Any] | None = None,
) -> int:
    """Pagina um MapServer/FeatureServer ArcGIS (resultOffset ou fallback returnIdsOnly/POST)."""
    base_params: dict[str, Any] = {
        "where": "1=1",
        "f": "json",
    }
    if polygon_rings is not None:
        base_params.update(
            {
                "geometry": json.dumps(
                    {"rings": polygon_rings, "spatialReference": {"wkid": 4326}}
                ),
                "geometryType": "esriGeometryPolygon",
                "inSR": "4326",
                "spatialRel": "esriSpatialRelIntersects",
            }
        )
    elif envelope is not None:
        base_params.update(
            {
                "geometry": (
                    f"{envelope['xmin']},{envelope['ymin']},{envelope['xmax']},{envelope['ymax']}"
                ),
                "geometryType": "esriGeometryEnvelope",
                "inSR": "4326",
                "spatialRel": "esriSpatialRelIntersects",
            }
        )

    with httpx.Client(timeout=60.0, follow_redirects=True, headers=DEFAULT_HEADERS) as client:
        meta = client.get(f"{service_url}?f=pjson").json()
        supports_pagination = bool(
            (meta.get("advancedQueryCapabilities") or {}).get("supportsPagination", False)
        )

        if supports_pagination:
            r_cnt = client.post(
                f"{service_url}/query",
                data={**base_params, "returnCountOnly": "true"},
            )
            r_cnt.raise_for_status()
            total = int(r_cnt.json().get("count", 0))
            if total == 0:
                out_ndjson.write_text("", encoding="utf-8")
                return 0
            tasks: list[Any] = list(range(0, total, page_size))
        else:
            r_ids = client.post(
                f"{service_url}/query",
                data={**base_params, "returnIdsOnly": "true"},
            )
            r_ids.raise_for_status()
            obj_ids = sorted(r_ids.json().get("objectIds") or [])
            if not obj_ids:
                out_ndjson.write_text("", encoding="utf-8")
                return 0
            chunk_sz = min(page_size, 500)
            tasks = [obj_ids[i : i + chunk_sz] for i in range(0, len(obj_ids), chunk_sz)]
            print(
                f"  [REST] {out_ndjson.stem}: supportsPagination=False -> "
                f"{len(obj_ids):,} IDs em {len(tasks)} lotes de {chunk_sz}"
            )

    def _fetch_one(task_item: Any) -> list[dict[str, Any]]:
        if supports_pagination:
            params: dict[str, Any] = {
                **base_params,
                "outFields": "*",
                "returnGeometry": "true" if return_geometry else "false",
                "outSR": "4326",
                "orderByFields": f"{oid_field} ASC",
                "resultOffset": task_item,
                "resultRecordCount": page_size,
                "f": "geojson" if return_geometry else "json",
            }
        else:
            params = {
                "objectIds": ",".join(str(i) for i in task_item),
                "outFields": "*",
                "returnGeometry": "true" if return_geometry else "false",
                "outSR": "4326",
                "f": "geojson" if return_geometry else "json",
            }
        if return_geometry:
            params["geometryPrecision"] = 5

        last_exc: Exception | None = None
        for attempt in range(1, 5):
            try:
                with httpx.Client(
                    timeout=90.0, follow_redirects=True, headers=DEFAULT_HEADERS
                ) as c:
                    resp = c.post(f"{service_url}/query", data=params)
                    resp.raise_for_status()
                    data = resp.json()
                    if "error" in data:
                        raise RuntimeError(str(data["error"]))
                    return data.get("features") or []
            except (httpx.HTTPError, RuntimeError, ValueError) as exc:
                last_exc = exc
                if attempt < 4:
                    time.sleep(min(2**attempt, 10))
        raise RuntimeError(f"Falha no lote {str(task_item)[:40]}: {last_exc}")

    out_ndjson.parent.mkdir(parents=True, exist_ok=True)
    written = 0
    with (
        out_ndjson.open("w", encoding="utf-8") as fh,
        ThreadPoolExecutor(max_workers=max_workers) as pool,
    ):
        futures = {pool.submit(_fetch_one, item): idx for idx, item in enumerate(tasks)}
        for done_pages, fut in enumerate(as_completed(futures), start=1):
            feats = fut.result()
            for feat in feats:
                if return_geometry:
                    fh.write(json.dumps(feat, ensure_ascii=False) + "\n")
                else:
                    fh.write(json.dumps(feat.get("attributes") or {}, ensure_ascii=False) + "\n")
                written += 1
            if done_pages % 25 == 0 or done_pages == len(tasks):
                print(
                    f"  [REST] {out_ndjson.stem}: {done_pages}/{len(tasks)} lotes "
                    f"({written:,} registros)"
                )

    return written


def ingest_disponibilidade_q95(
    *,
    envelope: dict[str, float] | None = None,
) -> dict[str, Any]:
    """Ingere Disponibilidade Hídrica Superficial Q95% (NT 75/2020) para Bronze Parquet."""
    dirs = ensure_lakehouse_dirs()
    raw_ndjson = dirs["raw"] / "ana" / "disponibilidade_q95.ndjson"
    bronze_pq = dirs["bronze"] / "ana" / "disponibilidade_q95.parquet"
    bronze_pq.parent.mkdir(parents=True, exist_ok=True)

    print("[ANA] Ingerindo Disponibilidade Hídrica Superficial (Q95%) ...")
    n_raw = _fetch_arcgis_geojson_pages(
        ANA_URLS["disponibilidade_q95"],
        oid_field="OBJECTID",
        page_size=1000,
        envelope=envelope,
        return_geometry=False,
        out_ndjson=raw_ndjson,
        max_workers=6,
    )

    con = connect_duckdb(":memory:", load_extensions=False)
    try:
        desc = con.execute(
            f"DESCRIBE SELECT * FROM read_json_auto('{raw_ndjson.as_posix()}')"
        ).fetchall()
        select_expr = ", ".join(f'"{r[0]}" AS "{r[0].lower()}"' for r in desc)
        con.execute(
            f"""
            COPY (
                SELECT {select_expr}
                FROM read_json_auto('{raw_ndjson.as_posix()}')
            ) TO '{bronze_pq.as_posix()}'
            (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )
        cnt = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{bronze_pq.as_posix()}')"
        ).fetchone()[0]
    finally:
        con.close()

    print(f"[ANA] Disponibilidade Q95%: {cnt:,} registros salvos em {bronze_pq.name}")
    return {"rows": int(cnt), "raw_rows": n_raw, "parquet": str(bronze_pq)}


def ingest_ish_pnsh(
    rh_bronze_parquet: Path,
    *,
    scope: str | None = None,
    envelope: dict[str, float] | None = None,
) -> dict[str, Any]:
    """Ingere ISH (PNSH, baseado na BHO 2013) em EPSG:4326 e recorta pela RH alvo."""
    cfg = load_config()
    dirs = ensure_lakehouse_dirs()
    active_scope = scope or cfg["project"]["active_scope"]
    scope_cfg = cfg["scopes"][active_scope]
    rh_code = scope_cfg["regiao_hidro_code"]
    rh_nome = scope_cfg["regiao_hidro_nome"]

    raw_ndjson = dirs["raw"] / "ana" / "ish_pnsh.geojsonseq"
    bronze_pq = dirs["bronze"] / "ana" / "ish_pnsh.parquet"
    bronze_pq.parent.mkdir(parents=True, exist_ok=True)

    polygon_rings: list[Any] | None = None
    if active_scope != "nacional":
        con_poly = connect_duckdb(":memory:", load_extensions=True)
        try:
            gj_str = con_poly.execute(
                f"""
                SELECT ST_AsGeoJSON(ST_SimplifyPreserveTopology(geom, 0.05))
                FROM read_parquet('{rh_bronze_parquet.as_posix()}')
                WHERE UPPER(rhi_nm) LIKE '%' || UPPER(?) || '%'
                LIMIT 1
                """,
                [rh_nome],
            ).fetchone()[0]
            gj = json.loads(gj_str)
            if gj["type"] == "Polygon":
                polygon_rings = gj["coordinates"]
            elif gj["type"] == "MultiPolygon":
                polygon_rings = [ring for poly in gj["coordinates"] for ring in poly]
        finally:
            con_poly.close()

    print("[ANA] Ingerindo ISH (PNSH — todas as 4 dimensões + composto 2035) ...")
    n_raw = _fetch_arcgis_geojson_pages(
        ANA_URLS["ish_pnsh"],
        oid_field="FID",
        page_size=1000,
        envelope=envelope,
        return_geometry=True,
        out_ndjson=raw_ndjson,
        max_workers=6,
        polygon_rings=polygon_rings,
    )

    con = connect_duckdb(":memory:", load_extensions=True)
    try:
        # Lê GeoJSON newline-delimited (GeoJSONSeq suportado nativamente pelo GDAL/ST_Read)
        con.execute(
            f"""
            CREATE TEMP TABLE ish_raw AS
            SELECT
                FID AS fid,
                ace_cd,
                CAST(ire_cs_ish AS DOUBLE) AS ire_cs_ish,
                CAST(ire_cs_hum AS DOUBLE) AS ire_cs_hum,
                CAST(ire_cs_eco AS DOUBLE) AS ire_cs_eco,
                CAST(ire_cs_amb AS DOUBLE) AS ire_cs_amb,
                CAST(ire_cs_res AS DOUBLE) AS ire_cs_res,
                ish_bra_gr,
                gr_ish_hum,
                gr_ish_eco,
                gr_ish_amb,
                gr_ish_res,
                ST_SetCRS(ST_MakeValid(geom), 'EPSG:4326') AS geom
            FROM ST_Read('{raw_ndjson.as_posix()}')
            """
        )

        if active_scope == "nacional":
            con.execute(
                f"""
                COPY (
                    SELECT *, 'NACIONAL' AS regiao_hidro
                    FROM ish_raw
                    ORDER BY ST_Hilbert(geom)
                ) TO '{bronze_pq.as_posix()}'
                (FORMAT PARQUET, COMPRESSION ZSTD)
                """
            )
        else:
            con.execute(
                f"""
                CREATE TEMP TABLE target_rh AS
                SELECT ST_SetCRS(geom, 'EPSG:4326') AS geom
                FROM read_parquet('{rh_bronze_parquet.as_posix()}')
                WHERE UPPER(rhi_nm) LIKE '%' || UPPER(?) || '%'
                """,
                [rh_nome],
            )
            con.execute(
                f"""
                COPY (
                    SELECT
                        i.*,
                        '{rh_code}' AS regiao_hidro
                    FROM ish_raw i
                    JOIN target_rh r
                      ON ST_Intersects(i.geom, r.geom)
                    ORDER BY ST_Hilbert(i.geom)
                ) TO '{bronze_pq.as_posix()}'
                (FORMAT PARQUET, COMPRESSION ZSTD)
                """
            )

        cnt = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{bronze_pq.as_posix()}')"
        ).fetchone()[0]
    finally:
        con.close()

    print(f"[ANA] ISH (PNSH): {cnt:,} ottobacias (BHO 2013) salvas em {bronze_pq.name}")
    return {"rows": int(cnt), "raw_rows": n_raw, "parquet": str(bronze_pq)}


def ingest_ana_all(
    *,
    scope: str | None = None,
    include_cnarh: bool = True,
    include_bho: bool = True,
    include_q95: bool = True,
    include_ish: bool = True,
) -> dict[str, Any]:
    """Orquestra toda a ingestão Bronze da ANA para o escopo ativo (piloto ou nacional)."""
    from hidroh3.ingest.ana_cnarh import ingest_cnarh

    rh_pq, envelope = ingest_regioes_hidrograficas(scope=scope)
    summary: dict[str, Any] = {"regioes_hidrograficas": str(rh_pq), "envelope": envelope}

    if include_cnarh:
        summary["cnarh"] = ingest_cnarh(envelope=envelope)
    if include_q95:
        summary["disponibilidade_q95"] = ingest_disponibilidade_q95(envelope=envelope)
    if include_bho:
        summary["bho2017_5k"] = ingest_bho_2017_5k(rh_pq, scope=scope)
    if include_ish:
        summary["ish_pnsh"] = ingest_ish_pnsh(rh_pq, scope=scope, envelope=envelope)

    return summary


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Ingestão Bronze vetorial e tabular da ANA.")
    parser.add_argument("--scope", default=None, help="Escopo em config/basins.yml")
    parser.add_argument("--skip-cnarh", action="store_true")
    parser.add_argument("--skip-bho", action="store_true")
    parser.add_argument("--skip-q95", action="store_true")
    parser.add_argument("--skip-ish", action="store_true")
    args = parser.parse_args()

    ingest_ana_all(
        scope=args.scope,
        include_cnarh=not args.skip_cnarh,
        include_bho=not args.skip_bho,
        include_q95=not args.skip_q95,
        include_ish=not args.skip_ish,
    )
