"""Ingestão paginada via dlt das camadas CNARH da ANA (ArcGIS REST -> Bronze Parquet)."""

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import dlt
import duckdb
import httpx

from hidroh3.config import connect_duckdb, ensure_lakehouse_dirs, load_config

PII_FIELDS = frozenset({"emp_nu_cpfcnpj", "emp_nm_responsavel"})

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    )
}


@dataclass(frozen=True, slots=True)
class CnarhLayerSpec:
    name: str
    url: str
    page_size: int
    oid_field: str = "objectid"


CNARH_LAYERS: tuple[CnarhLayerSpec, ...] = (
    CnarhLayerSpec(
        name="outorgas_federais_superficiais",
        url="https://www.snirh.gov.br/arcgis/rest/services/DADOSABERTOS/outorgas_federais_superficial/FeatureServer/4",
        page_size=2000,
    ),
    CnarhLayerSpec(
        name="outorgas_estaduais_superficiais",
        url="https://www.snirh.gov.br/arcgis/rest/services/DADOSABERTOS/outorgas_estaduais_superficial/FeatureServer/0",
        page_size=10000,
    ),
    CnarhLayerSpec(
        name="outorgas_estaduais_subterraneas",
        url="https://www.snirh.gov.br/arcgis/rest/services/DADOSABERTOS/outorgas_estaduais_subterraneas/FeatureServer/5",
        page_size=10000,
    ),
)


def _hash_pii(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def sanitize_cnarh_feature(
    feature: dict[str, Any],
    *,
    layer_name: str,
    bbox: dict[str, float] | None = None,
) -> dict[str, Any] | None:
    """Normaliza um feature ArcGIS do CNARH: remove PII, extrai lon/lat 4326 e valida bbox."""
    attrs = dict(feature.get("attributes") or {})
    geom = feature.get("geometry") or {}

    # Anonimiza / remove campos PII na entrada Bronze
    cpfcnpj_raw = attrs.pop("emp_nu_cpfcnpj", None)
    attrs.pop("emp_nm_responsavel", None)
    # Também remove variações de maiúsculas/minúsculas por segurança
    for k in list(attrs.keys()):
        if k.lower() in PII_FIELDS:
            attrs.pop(k, None)

    lon = geom.get("x")
    lat = geom.get("y")
    if lon is None or lat is None:
        lon = attrs.get("int_nu_longitude")
        lat = attrs.get("int_nu_latitude")

    try:
        lon_f = float(lon) if lon is not None else None
        lat_f = float(lat) if lat is not None else None
    except (TypeError, ValueError):
        lon_f, lat_f = None, None

    if lon_f is None or lat_f is None:
        return None

    if bbox is not None:
        if not (
            bbox["lat_min"] <= lat_f <= bbox["lat_max"]
            and bbox["lon_min"] <= lon_f <= bbox["lon_max"]
        ):
            return None

    # Normaliza nomes de colunas para snake_case minúsculo
    cleaned: dict[str, Any] = {k.lower(): v for k, v in attrs.items()}
    cleaned["lon_4326"] = lon_f
    cleaned["lat_4326"] = lat_f
    cleaned["responsavel_hash"] = _hash_pii(cpfcnpj_raw)
    cleaned["cnarh_camada"] = layer_name
    return cleaned


def _fetch_arcgis_page(
    client: httpx.Client,
    layer: CnarhLayerSpec,
    *,
    offset: int,
    envelope: dict[str, float] | None = None,
    max_retries: int = 4,
) -> dict[str, Any]:
    params: dict[str, Any] = {
        "where": "1=1",
        "outFields": "*",
        "returnGeometry": "true",
        "outSR": "4326",
        "orderByFields": f"{layer.oid_field} ASC",
        "resultOffset": offset,
        "resultRecordCount": layer.page_size,
        "f": "json",
    }
    if envelope is not None:
        params["geometry"] = (
            f"{envelope['xmin']},{envelope['ymin']},{envelope['xmax']},{envelope['ymax']}"
        )
        params["geometryType"] = "esriGeometryEnvelope"
        params["inSR"] = "4326"
        params["spatialRel"] = "esriSpatialRelIntersects"

    last_exc: Exception | None = None
    for attempt in range(1, max_retries + 1):
        try:
            resp = client.get(f"{layer.url}/query", params=params)
            resp.raise_for_status()
            payload = resp.json()
            if "error" in payload:
                raise RuntimeError(f"Erro ArcGIS em {layer.name}: {payload['error']}")
            return payload
        except Exception as exc:
            last_exc = exc
            if attempt < max_retries:
                time.sleep(min(2**attempt, 10))
    raise RuntimeError(f"Falha ao paginar {layer.name} no offset={offset}: {last_exc}")


def iter_cnarh_layer(
    layer: CnarhLayerSpec,
    *,
    envelope: dict[str, float] | None = None,
    bbox: dict[str, float] | None = None,
    max_records: int | None = None,
) -> Iterator[list[dict[str, Any]]]:
    """Itera páginas do FeatureServer da ANA em EPSG:4326 com resultOffset."""
    offset = 0
    yielded = 0
    with httpx.Client(timeout=90.0, follow_redirects=True, headers=DEFAULT_HEADERS) as client:
        while True:
            payload = _fetch_arcgis_page(client, layer, offset=offset, envelope=envelope)
            features = payload.get("features") or []
            if not features:
                break

            batch: list[dict[str, Any]] = []
            for feat in features:
                row = sanitize_cnarh_feature(feat, layer_name=layer.name, bbox=bbox)
                if row is not None:
                    batch.append(row)
                    yielded += 1
                    if max_records is not None and yielded >= max_records:
                        break

            if batch:
                yield batch

            if max_records is not None and yielded >= max_records:
                break

            received = len(features)
            offset += received
            exceeded = bool(payload.get("exceededTransferLimit", False))
            if received < layer.page_size and not exceeded:
                break


def _consolidate_dlt_parquet(
    dlt_dataset_dir: Path,
    layer_name: str,
    target_parquet: Path,
) -> int:
    """Consolida os arquivos Parquet produzidos pelo dlt em um único Parquet Zstd Bronze."""
    table_dir = dlt_dataset_dir / layer_name
    parquet_files = sorted(table_dir.glob("*.parquet"))
    if not parquet_files:
        return 0

    target_parquet.parent.mkdir(parents=True, exist_ok=True)
    glob_expr = (table_dir / "*.parquet").as_posix()
    con = connect_duckdb(":memory:", load_extensions=False)
    try:
        # Remove colunas internas do dlt (_dlt_load_id, _dlt_id) na camada Bronze canônica
        cols = [
            r[0]
            for r in con.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{glob_expr}', union_by_name=true)"
            ).fetchall()
            if not r[0].startswith("_dlt_")
        ]
        col_sql = ", ".join(f'"{c}"' for c in cols)
        con.execute(
            f"""
            COPY (
                SELECT {col_sql}
                FROM read_parquet('{glob_expr}', union_by_name=true)
            ) TO '{target_parquet.as_posix()}'
            (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )
        row_count = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{target_parquet.as_posix()}')"
        ).fetchone()[0]
        return int(row_count)
    finally:
        con.close()


def inspect_cnarh_domains(bronze_cnarh_dir: Path) -> dict[str, Any]:
    """Inspeciona valores distintos de tin_ds, tfn_ds, tpo_ds, tsp_ds nos Parquets Bronze."""
    domain_cols = ["tin_ds", "tfn_ds", "tpo_ds", "tsp_ds"]
    report: dict[str, Any] = {}
    con = duckdb.connect(":memory:")
    try:
        for pq in sorted(bronze_cnarh_dir.glob("outorgas_*.parquet")):
            layer_rep: dict[str, list[dict[str, Any]]] = {}
            existing = {
                r[0].lower()
                for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{pq.as_posix()}')").fetchall()
            }
            for col in domain_cols:
                if col in existing:
                    rows = con.execute(
                        f"""
                        SELECT "{col}" AS valor, COUNT(*) AS n
                        FROM read_parquet('{pq.as_posix()}')
                        GROUP BY 1
                        ORDER BY 2 DESC
                        """
                    ).fetchall()
                    layer_rep[col] = [{"valor": r[0], "n": int(r[1])} for r in rows]
            report[pq.stem] = layer_rep
    finally:
        con.close()

    out_json = bronze_cnarh_dir / "domain_inspection.json"
    out_json.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    return report


def ingest_cnarh(
    *,
    envelope: dict[str, float] | None = None,
    layers: list[str] | None = None,
    max_records_per_layer: int | None = None,
) -> dict[str, Any]:
    """Executa a ingestão dlt de todas as camadas CNARH configuradas para Bronze Parquet."""
    cfg = load_config()
    dirs = ensure_lakehouse_dirs()
    bbox = cfg["brazil_bbox"]

    raw_dlt_root = dirs["raw"] / "cnarh_dlt"
    raw_dlt_root.mkdir(parents=True, exist_ok=True)
    bronze_cnarh = dirs["bronze"] / "cnarh"
    bronze_cnarh.mkdir(parents=True, exist_ok=True)

    selected = [
        spec for spec in CNARH_LAYERS if layers is None or spec.name in layers
    ]

    pipeline = dlt.pipeline(
        pipeline_name="hidroh3_cnarh",
        destination=dlt.destinations.filesystem(bucket_url=raw_dlt_root.as_posix()),
        dataset_name="cnarh_raw",
    )

    summary: dict[str, Any] = {"layers": {}}
    for spec in selected:
        print(f"[CNARH] Ingerindo {spec.name} (page_size={spec.page_size}) via dlt ...")
        resource = dlt.resource(
            iter_cnarh_layer(
                spec,
                envelope=envelope,
                bbox=bbox,
                max_records=max_records_per_layer,
            ),
            name=spec.name,
            write_disposition="replace",
        )
        load_info = pipeline.run(resource, loader_file_format="parquet")
        load_info.raise_on_failed_jobs()

        target_pq = bronze_cnarh / f"{spec.name}.parquet"
        row_count = _consolidate_dlt_parquet(raw_dlt_root / "cnarh_raw", spec.name, target_pq)
        summary["layers"][spec.name] = {
            "rows": row_count,
            "parquet": str(target_pq),
        }
        print(f"[CNARH] {spec.name}: {row_count:,} registros válidos salvos em {target_pq.name}")

    summary["domains"] = inspect_cnarh_domains(bronze_cnarh)
    return summary


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Ingestão Bronze das camadas CNARH via dlt.")
    parser.add_argument(
        "--bbox",
        nargs=4,
        type=float,
        metavar=("XMIN", "YMIN", "XMAX", "YMAX"),
        default=None,
        help="Envelope espacial EPSG:4326 opcional para filtro no servidor ArcGIS",
    )
    parser.add_argument("--layers", nargs="*", default=None, help="Subconjunto de camadas CNARH")
    parser.add_argument("--max-records", type=int, default=None, help="Limite de registros por camada")
    args = parser.parse_args()

    env = None
    if args.bbox:
        env = {
            "xmin": args.bbox[0],
            "ymin": args.bbox[1],
            "xmax": args.bbox[2],
            "ymax": args.bbox[3],
        }
    ingest_cnarh(envelope=env, layers=args.layers, max_records_per_layer=args.max_records)
