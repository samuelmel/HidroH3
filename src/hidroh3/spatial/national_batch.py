"""Orquestrador em lotes pelas 12 Regiões Hidrográficas (CNRH) com monitoramento de RAM.

Evita picos de memória do R-Tree / GEOS no DuckDB ao escalar do piloto do São Francisco
(~124 mil células Res 7) para o recorte nacional (~1,65 milhão de células Res 7).
"""

from __future__ import annotations

import gc
import time
import unicodedata
from dataclasses import dataclass
from typing import Any

import psutil

from hidroh3.config import connect_duckdb, ensure_lakehouse_dirs, load_config
from hidroh3.spatial.h3_bridges import _build_polygon_to_h3_bridge


@dataclass(frozen=True, slots=True)
class HydrographicRegionBatch:
    rhi_cd: int
    rhi_nm: str
    slug: str


def _slugify_region(name: str) -> str:
    nfkd = unicodedata.normalize("NFKD", name)
    ascii_only = "".join(ch for ch in nfkd if not unicodedata.combining(ch))
    return ascii_only.upper().replace(" ", "_").replace("-", "_")


def list_cnrh_regions() -> list[HydrographicRegionBatch]:
    """Lê as 12 Regiões Hidrográficas oficiais do CNRH diretamente da camada Bronze."""
    dirs = ensure_lakehouse_dirs()
    rh_pq = dirs["bronze"] / "ana" / "regioes_hidrograficas.parquet"
    if not rh_pq.exists():
        raise FileNotFoundError(
            f"Arquivo {rh_pq} não encontrado. Execute `make ingest-ana` antes do lote nacional."
        )

    con = connect_duckdb(":memory:", load_extensions=False)
    try:
        rows = con.execute(
            f"""
            SELECT CAST(rhi_cd AS INTEGER) AS rhi_cd, rhi_nm
            FROM read_parquet('{rh_pq.as_posix()}')
            ORDER BY rhi_cd
            """
        ).fetchall()
    finally:
        con.close()

    return [
        HydrographicRegionBatch(
            rhi_cd=int(cd),
            rhi_nm=str(nm),
            slug=_slugify_region(str(nm)),
        )
        for cd, nm in rows
    ]


def _process_rss_mb() -> float:
    return round(psutil.Process().memory_info().rss / (1024 * 1024), 1)


def run_national_bho_bridge_batches(
    *,
    region_slugs: list[str] | None = None,
    resolution: int = 7,
) -> list[dict[str, Any]]:
    """Executa a ponte BHO 2017 5K -> H3 em lotes isolados por Região Hidrográfica (CNRH)."""
    cfg = load_config()
    dirs = ensure_lakehouse_dirs()
    albers_proj4 = cfg["crs"]["albers_brazil_proj4"]

    regions = list_cnrh_regions()
    if region_slugs:
        wanted = {s.upper() for s in region_slugs}
        regions = [r for r in regions if r.slug in wanted]

    bho_bronze = dirs["bronze"] / "ana" / "bho2017_5k_area_drenagem.parquet"
    batch_dir = dirs["silver"] / "national_batches" / f"bridge_bho_h3_r{resolution}"
    batch_dir.mkdir(parents=True, exist_ok=True)

    reports: list[dict[str, Any]] = []
    for reg in regions:
        t0 = time.perf_counter()
        rss_before = _process_rss_mb()
        out_pq = batch_dir / f"regiao_hidro={reg.slug}" / "part-0.parquet"
        print(
            f"[BATCH {reg.rhi_cd:02d}/12] {reg.rhi_nm} ({reg.slug}) | "
            f"RAM inicial={rss_before:.1f} MB ..."
        )

        stats = _build_polygon_to_h3_bridge(
            source_parquet=bho_bronze,
            target_parquet=out_pq,
            id_col="cotrecho",
            extra_cols=["cobacia", "cocursodag", "regiao_hidro"],
            weight_src_to_h3_col="weight_bho_to_h3",
            weight_h3_to_src_col="weight_h3_to_bho",
            resolution=resolution,
            albers_proj4=albers_proj4,
            regiao_hidro_filter=reg.slug,
        )

        gc.collect()
        rss_after = _process_rss_mb()
        elapsed = round(time.perf_counter() - t0, 2)
        report = {
            "rhi_cd": reg.rhi_cd,
            "rhi_nm": reg.rhi_nm,
            "slug": reg.slug,
            "elapsed_s": elapsed,
            "rss_before_mb": rss_before,
            "rss_after_mb": rss_after,
            **stats,
        }
        reports.append(report)
        print(
            f"[BATCH {reg.rhi_cd:02d}/12] {reg.slug}: {stats['pairs']:,} pares, "
            f"{stats['h3_cells']:,} hexágonos em {elapsed}s | RAM={rss_after:.1f} MB"
        )

    return reports


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(
        description="Execução em lotes por Região Hidrográfica (CNRH) com monitoramento de RAM."
    )
    parser.add_argument(
        "--regions",
        nargs="*",
        default=None,
        help="Slugs de regiões (ex.: SAO_FRANCISCO). Omitir para listar ou rodar todas.",
    )
    parser.add_argument("--list", action="store_true", help="Lista as 12 Regiões Hidrográficas.")
    parser.add_argument("--resolution", type=int, default=7)
    args = parser.parse_args()

    if args.list:
        for r in list_cnrh_regions():
            print(f"{r.rhi_cd:02d} | {r.slug:<30} | {r.rhi_nm}")
    else:
        run_national_bho_bridge_batches(region_slugs=args.regions, resolution=args.resolution)
