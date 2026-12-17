"""Ingestão e parsing out-of-core dos arquivos históricos do INMET (ZIP/CSV) com Polars 2.2."""

from __future__ import annotations

import io
import re
import time
import unicodedata
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import polars as pl

from hidroh3.config import ensure_lakehouse_dirs, load_config

INMET_BASE_URL = "https://portal.inmet.gov.br/uploads/dadoshistoricos"
DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    )
}

# Fuso horário padrão (UTC offset em horas) por UF brasileira
UF_UTC_OFFSET: dict[str, int] = {
    "AC": -5,
    "AM": -4,
    "RR": -4,
    "RO": -4,
    "MT": -4,
    "MS": -4,
}

# Mapeamento canônico de cabeçalhos (normalizados sem acento, maiúsculos) -> nome Bronze
CANONICAL_COLUMNS: dict[str, str] = {
    "DATA (YYYY-MM-DD)": "data_utc_raw",
    "DATA": "data_utc_raw",
    "HORA (UTC)": "hora_utc_raw",
    "HORA UTC": "hora_utc_raw",
    "PRECIPITACAO TOTAL, HORARIO (MM)": "precipitacao_mm",
    "PRESSAO ATMOSFERICA AO NIVEL DA ESTACAO, HORARIA (MB)": "pressao_estacao_mb",
    "PRESSAO ATMOSFERICA MAX.NA HORA ANT. (AUT) (MB)": "pressao_max_mb",
    "PRESSAO ATMOSFERICA MAX. NA HORA ANT. (AUT) (MB)": "pressao_max_mb",
    "PRESSAO ATMOSFERICA MIN. NA HORA ANT. (AUT) (MB)": "pressao_min_mb",
    "RADIACAO GLOBAL (KJ/M2)": "radiacao_kj_m2",
    "RADIACAO GLOBAL (KJ/M²)": "radiacao_kj_m2",
    "RADIACAO GLOBAL (W/M2)": "radiacao_wm2_legacy",
    "TEMPERATURA DO AR - BULBO SECO, HORARIA (°C)": "temp_bulbo_seco_c",
    "TEMPERATURA DO AR - BULBO SECO, HORARIA (C)": "temp_bulbo_seco_c",
    "TEMPERATURA DO PONTO DE ORVALHO (°C)": "temp_ponto_orvalho_c",
    "TEMPERATURA DO PONTO DE ORVALHO (C)": "temp_ponto_orvalho_c",
    "TEMPERATURA MAXIMA NA HORA ANT. (AUT) (°C)": "temp_max_c",
    "TEMPERATURA MAXIMA NA HORA ANT. (AUT) (C)": "temp_max_c",
    "TEMPERATURA MINIMA NA HORA ANT. (AUT) (°C)": "temp_min_c",
    "TEMPERATURA MINIMA NA HORA ANT. (AUT) (C)": "temp_min_c",
    "TEMPERATURA ORVALHO MAX. NA HORA ANT. (AUT) (°C)": "temp_orvalho_max_c",
    "TEMPERATURA ORVALHO MAX. NA HORA ANT. (AUT) (C)": "temp_orvalho_max_c",
    "TEMPERATURA ORVALHO MIN. NA HORA ANT. (AUT) (°C)": "temp_orvalho_min_c",
    "TEMPERATURA ORVALHO MIN. NA HORA ANT. (AUT) (C)": "temp_orvalho_min_c",
    "UMIDADE REL. MAX. NA HORA ANT. (AUT) (%)": "umid_max_pct",
    "UMIDADE REL. MIN. NA HORA ANT. (AUT) (%)": "umid_min_pct",
    "UMIDADE RELATIVA DO AR, HORARIA (%)": "umid_rel_pct",
    "VENTO, DIRECAO HORARIA (GR) (° (GR))": "vento_dir_gr",
    "VENTO, DIRECAO HORARIA (GR) ( (GR))": "vento_dir_gr",
    "VENTO, RAJADA MAXIMA (M/S)": "vento_rajada_ms",
    "VENTO, VELOCIDADE HORARIA (M/S)": "vento_vel_ms",
}

NUMERIC_COLS = [
    "precipitacao_mm",
    "pressao_estacao_mb",
    "pressao_max_mb",
    "pressao_min_mb",
    "radiacao_kj_m2",
    "temp_bulbo_seco_c",
    "temp_ponto_orvalho_c",
    "temp_max_c",
    "temp_min_c",
    "temp_orvalho_max_c",
    "temp_orvalho_min_c",
    "umid_max_pct",
    "umid_min_pct",
    "umid_rel_pct",
    "vento_dir_gr",
    "vento_rajada_ms",
    "vento_vel_ms",
]


@dataclass(slots=True)
class StationMetadata:
    regiao: str
    uf: str
    estacao: str
    codigo_wmo: str
    latitude: float | None
    longitude: float | None
    altitude_m: float | None
    data_fundacao: str | None
    utc_offset_hours: int


def _normalize_header_key(raw: str) -> str:
    """Remove acentos, caracteres de substituição e espaços duplicados."""
    cleaned = raw.replace("\ufeff", "").replace("\ufffd", "").strip()
    nfkd = unicodedata.normalize("NFKD", cleaned)
    ascii_ish = "".join(ch for ch in nfkd if not unicodedata.combining(ch))
    ascii_ish = re.sub(r"\s+", " ", ascii_ish).upper()
    return ascii_ish


def _parse_br_float(value: str | None) -> float | None:
    if value is None:
        return None
    txt = value.strip().replace(",", ".")
    if not txt or txt.upper() in {"NA", "NAN", "NULL", "F", "-"}:
        return None
    try:
        val = float(txt)
    except ValueError:
        return None
    if val <= -999.0:
        return None
    return val


def _decode_bytes(raw_bytes: bytes) -> str:
    """Defesa 2: decodifica UTF-8 com fallback automático para Latin-1."""
    try:
        return raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError:
        return raw_bytes.decode("latin-1")


def _utc_offset_for_station(uf: str, lon: float | None) -> int:
    """Retorna deslocamento UTC padrão da estação (Fernando de Noronha = -2)."""
    if lon is not None and lon > -33.0:
        return -2
    return UF_UTC_OFFSET.get(uf.upper().strip(), -3)


def parse_station_metadata(header_lines: list[str]) -> StationMetadata:
    """Defesa 1: extrai metadados das 8 linhas iniciais do CSV do INMET."""
    meta: dict[str, str] = {}
    for line in header_lines[:8]:
        parts = line.strip().split(";", 1)
        if len(parts) == 2:
            key = _normalize_header_key(parts[0]).rstrip(":")
            meta[key] = parts[1].strip()

    regiao = meta.get("REGIAO", "")
    uf = meta.get("UF", "").upper()
    estacao = meta.get("ESTACAO", "")
    codigo_wmo = meta.get("CODIGO (WMO)", "") or meta.get("CODIGO WMO", "")
    lat = _parse_br_float(meta.get("LATITUDE"))
    lon = _parse_br_float(meta.get("LONGITUDE"))
    alt = _parse_br_float(meta.get("ALTITUDE"))
    data_fund = meta.get("DATA DE FUNDACAO") or meta.get("DATA DE FUNDACAO (YYYY-MM-DD)") or None
    offset = _utc_offset_for_station(uf, lon)

    return StationMetadata(
        regiao=regiao,
        uf=uf,
        estacao=estacao,
        codigo_wmo=codigo_wmo,
        latitude=lat,
        longitude=lon,
        altitude_m=alt,
        data_fundacao=data_fund,
        utc_offset_hours=offset,
    )


def _match_canonical_column(raw_col: str) -> str | None:
    """Mapeia cabeçalho bruto do INMET (com possíveis variações/corrupções) para nome canônico."""
    key = _normalize_header_key(raw_col)
    if not key or key.startswith("UNNAMED") or key.startswith("COLUMN_"):
        return None
    if key in CANONICAL_COLUMNS:
        return CANONICAL_COLUMNS[key]

    # Fallbacks resilientes para cabeçalhos com caracteres corrompidos
    if key.startswith("DATA"):
        return "data_utc_raw"
    if key.startswith("HORA"):
        return "hora_utc_raw"
    if "PRECIPITACAO" in key:
        return "precipitacao_mm"
    if "PRESSAO ATMOSFERICA AO NIVEL" in key:
        return "pressao_estacao_mb"
    if "PRESSAO ATMOSFERICA MAX" in key:
        return "pressao_max_mb"
    if "PRESSAO ATMOSFERICA MIN" in key:
        return "pressao_min_mb"
    if "RADIACAO GLOBAL" in key:
        return "radiacao_wm2_legacy" if "W/M" in key and "KJ" not in key else "radiacao_kj_m2"
    if "BULBO SECO" in key:
        return "temp_bulbo_seco_c"
    if "PONTO DE ORVALHO" in key:
        return "temp_ponto_orvalho_c"
    if "TEMPERATURA MAXIMA" in key:
        return "temp_max_c"
    if "TEMPERATURA MINIMA" in key:
        return "temp_min_c"
    if "ORVALHO MAX" in key:
        return "temp_orvalho_max_c"
    if "ORVALHO MIN" in key:
        return "temp_orvalho_min_c"
    if "UMIDADE REL. MAX" in key:
        return "umid_max_pct"
    if "UMIDADE REL. MIN" in key:
        return "umid_min_pct"
    if "UMIDADE RELATIVA" in key:
        return "umid_rel_pct"
    if "DIRECAO HORARIA" in key:
        return "vento_dir_gr"
    if "RAJADA MAXIMA" in key:
        return "vento_rajada_ms"
    if "VELOCIDADE HORARIA" in key:
        return "vento_vel_ms"
    return None


def parse_inmet_csv_bytes(
    raw_bytes: bytes,
    *,
    bbox: dict[str, float] | None = None,
) -> tuple[StationMetadata, pl.DataFrame | None]:
    """Faz o parsing completo de um único CSV horário do INMET em memória."""
    text = _decode_bytes(raw_bytes)
    lines = text.splitlines()
    if len(lines) < 10:
        return parse_station_metadata(lines), None

    meta = parse_station_metadata(lines[:8])
    if not meta.codigo_wmo:
        return meta, None

    # Validação de coordenadas no bounding box do Brasil
    if bbox is not None and (meta.latitude is None or meta.longitude is None):
        return meta, None
    if bbox is not None and meta.latitude is not None and meta.longitude is not None:
        if not (
            bbox["lat_min"] <= meta.latitude <= bbox["lat_max"]
            and bbox["lon_min"] <= meta.longitude <= bbox["lon_max"]
        ):
            return meta, None

    # Corpo tabular inicia na linha 9 (índice 8)
    body_text = "\n".join(lines[8:])
    df = pl.read_csv(
        io.BytesIO(body_text.encode("utf-8")),
        separator=";",
        infer_schema_length=0,  # lê tudo como string primeiro para tratar vírgula decimal e -9999
        truncate_ragged_lines=True,
        ignore_errors=True,
    )
    if df.is_empty():
        return meta, None

    # Defesa 3: renomeação canônica e descarte da coluna vazia residual
    rename_map: dict[str, str] = {}
    keep_cols: list[str] = []
    seen_targets: set[str] = set()
    for col in df.columns:
        target = _match_canonical_column(col)
        if target and target not in seen_targets:
            rename_map[col] = target
            keep_cols.append(col)
            seen_targets.add(target)

    if "data_utc_raw" not in seen_targets or "hora_utc_raw" not in seen_targets:
        return meta, None

    df = df.select(keep_cols).rename(rename_map)

    # Se vier radiação legada em W/m², converte para kJ/m² em 1h (* 3.6)
    has_legacy_rad = "radiacao_wm2_legacy" in df.columns
    if has_legacy_rad and "radiacao_kj_m2" not in df.columns:
        df = df.with_columns(
            (
                pl.col("radiacao_wm2_legacy")
                .str.strip_chars()
                .str.replace(",", ".", literal=True)
                .cast(pl.Float64, strict=False)
                * 3.6
            ).alias("radiacao_kj_m2")
        ).drop("radiacao_wm2_legacy")
    elif has_legacy_rad:
        df = df.drop("radiacao_wm2_legacy")

    # Garante todas as colunas numéricas canônicas
    missing_exprs = [
        pl.lit(None, dtype=pl.Utf8).alias(c) for c in NUMERIC_COLS if c not in df.columns
    ]
    if missing_exprs:
        df = df.with_columns(missing_exprs)

    # Normalização de datas heterogêneas (YYYY-MM-DD, YYYY/MM/DD, DD/MM/YYYY) e hora UTC
    date_clean = pl.col("data_utc_raw").str.strip_chars()
    parsed_date = pl.coalesce(
        date_clean.str.to_date("%Y-%m-%d", strict=False),
        date_clean.str.to_date("%Y/%m/%d", strict=False),
        date_clean.str.to_date("%d/%m/%Y", strict=False),
    )
    parsed_hour = (
        pl.col("hora_utc_raw")
        .str.strip_chars()
        .str.extract(r"^(\d{2})", 1)
        .cast(pl.Int8, strict=False)
    )

    # Defesa 4: conversão numérica + remoção rigorosa de sentinelas (<= -999, NaN)
    num_exprs = []
    for c in NUMERIC_COLS:
        raw_float = (
            pl.col(c)
            .cast(pl.Utf8)
            .str.strip_chars()
            .str.replace(",", ".", literal=True)
            .cast(pl.Float64, strict=False)
        )
        cleaned = (
            pl.when(raw_float.is_nan() | raw_float.is_infinite() | (raw_float <= -999.0))
            .then(None)
            .otherwise(raw_float)
        )
        # Filtros de controle de qualidade (QC) de erros grosseiros
        if c == "precipitacao_mm":
            cleaned = pl.when(cleaned < 0.0).then(None).otherwise(cleaned)
        elif c in {"umid_rel_pct", "umid_max_pct", "umid_min_pct"}:
            cleaned = pl.when((cleaned < 0.0) | (cleaned > 100.0)).then(None).otherwise(cleaned)
        elif c == "radiacao_kj_m2":
            cleaned = pl.when(cleaned < 0.0).then(None).otherwise(cleaned)
        elif c in {"temp_bulbo_seco_c", "temp_max_c", "temp_min_c"}:
            cleaned = pl.when((cleaned < -20.0) | (cleaned > 55.0)).then(None).otherwise(cleaned)
        num_exprs.append(cleaned.alias(c))

    df = df.with_columns(
        parsed_date.alias("data_utc"),
        parsed_hour.alias("hora_utc"),
        *num_exprs,
    ).filter(
        pl.col("data_utc").is_not_null()
        & pl.col("hora_utc").is_not_null()
        & pl.col("hora_utc").is_between(0, 23)
    )

    if df.is_empty():
        return meta, None

    # Defesa 5: alinhamento temporal UTC -> hora local da estação
    offset_h = meta.utc_offset_hours
    ts_utc = (
        pl.col("data_utc").cast(pl.Datetime("us"))
        + pl.duration(hours=pl.col("hora_utc").cast(pl.Int64))
    )
    ts_local = ts_utc + pl.duration(hours=offset_h)

    df = df.select(
        pl.lit(meta.codigo_wmo).alias("codigo_wmo"),
        pl.lit(meta.uf).alias("uf"),
        pl.lit(meta.regiao).alias("regiao"),
        pl.lit(meta.latitude, dtype=pl.Float64).alias("latitude"),
        pl.lit(meta.longitude, dtype=pl.Float64).alias("longitude"),
        ts_utc.alias("ts_utc"),
        ts_local.alias("ts_local"),
        pl.col("data_utc"),
        pl.col("hora_utc"),
        ts_local.dt.date().alias("data_local"),
        ts_local.dt.year().cast(pl.Int16).alias("ano_local"),
        ts_local.dt.month().cast(pl.Int8).alias("mes_local"),
        *NUMERIC_COLS,
    )
    return meta, df


def download_inmet_year_zip(
    year: int,
    raw_dir: Path,
    *,
    force_refresh: bool = False,
    timeout: float = 120.0,
    max_retries: int = 6,
) -> Path:
    """Download resumível (.part) do ZIP anual do INMET com retomada automática em quedas."""
    raw_dir.mkdir(parents=True, exist_ok=True)
    target = raw_dir / f"{year}.zip"
    part = raw_dir / f"{year}.zip.part"
    url = f"{INMET_BASE_URL}/{year}.zip"

    if target.exists() and not force_refresh and target.stat().st_size > 1_000_000:
        return target

    if force_refresh and part.exists():
        part.unlink()

    last_exc: Exception | None = None
    for attempt in range(1, max_retries + 1):
        existing_size = part.stat().st_size if part.exists() else 0
        headers = dict(DEFAULT_HEADERS)
        if existing_size > 0:
            headers["Range"] = f"bytes={existing_size}-"

        try:
            with (
                httpx.Client(timeout=timeout, follow_redirects=True) as client,
                client.stream("GET", url, headers=headers) as resp,
            ):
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

                with part.open(mode) as fh:
                    for chunk in resp.iter_bytes(chunk_size=1024 * 512):
                        if chunk:
                            fh.write(chunk)

            final_size = part.stat().st_size
            if expected_total is not None and final_size < expected_total:
                raise OSError(
                    f"Download incompleto de {year}.zip: {final_size}/{expected_total} bytes"
                )
            part.replace(target)
            return target
        except (httpx.HTTPError, OSError) as exc:
            last_exc = exc
            if attempt < max_retries:
                cur_mb = (part.stat().st_size / 1e6) if part.exists() else 0.0
                print(
                    f"  [INMET] Queda na conexão em {year}.zip ({cur_mb:.1f} MB salvos), "
                    f"retomando tentativa {attempt + 1}/{max_retries}..."
                )
                time.sleep(min(2 * attempt, 10))

    raise OSError(f"Falha ao baixar {year}.zip após {max_retries} tentativas: {last_exc}")


def parse_inmet_year_zip(
    zip_path: Path,
    year: int,
    bronze_dir: Path,
    *,
    bbox: dict[str, float] | None = None,
) -> tuple[list[StationMetadata], Path, int]:
    """Lê todos os CSVs de um ZIP anual do INMET em memória e escreve Parquet particionado."""
    stations: list[StationMetadata] = []
    frames: list[pl.DataFrame] = []

    with zipfile.ZipFile(zip_path, "r") as zf:
        csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        for name in csv_names:
            raw_bytes = zf.read(name)
            meta, df = parse_inmet_csv_bytes(raw_bytes, bbox=bbox)
            if meta.codigo_wmo:
                stations.append(meta)
            if df is not None and not df.is_empty():
                frames.append(df)

    out_dir = bronze_dir / "inmet" / "observacoes_horarias" / f"ano={year}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"inmet_{year}.parquet"

    if frames:
        combined = pl.concat(frames, how="vertical_relaxed")
        combined.write_parquet(out_path, compression="zstd")
        row_count = combined.height
    else:
        row_count = 0

    return stations, out_path, row_count


def ingest_inmet(
    years: list[int] | None = None,
    *,
    scope: str | None = None,
    refresh_recent: bool = False,
) -> dict[str, Any]:
    """Orquestra download e parsing Bronze dos anos do INMET configurados no escopo."""
    cfg = load_config()
    dirs = ensure_lakehouse_dirs()
    active_scope = scope or cfg["project"]["active_scope"]
    target_years = years or list(cfg["scopes"][active_scope]["inmet_years"])
    bbox = cfg["brazil_bbox"]

    raw_inmet = dirs["raw"] / "inmet"
    bronze_dir = dirs["bronze"]

    all_stations: dict[str, StationMetadata] = {}
    summary: dict[str, Any] = {"scope": active_scope, "years": {}}

    max_year = max(target_years) if target_years else 2026
    for y in target_years:
        force = refresh_recent and y >= max_year - 1
        print(f"[INMET] Baixando/verificando {y}.zip ...")
        zip_path = download_inmet_year_zip(y, raw_inmet, force_refresh=force)
        print(f"[INMET] Fazendo parsing em memória de {zip_path.name} ...")
        stations, out_path, row_count = parse_inmet_year_zip(
            zip_path, y, bronze_dir, bbox=bbox
        )
        for st in stations:
            # Mantém o metadado mais recente para cada código WMO
            if st.latitude is not None and st.longitude is not None:
                if (
                    bbox["lat_min"] <= st.latitude <= bbox["lat_max"]
                    and bbox["lon_min"] <= st.longitude <= bbox["lon_max"]
                ):
                    all_stations[st.codigo_wmo] = st
        summary["years"][y] = {
            "zip_mb": round(zip_path.stat().st_size / 1e6, 2),
            "rows": row_count,
            "parquet": str(out_path),
        }
        print(f"[INMET] Ano {y}: {row_count:,} observações horárias gravadas em {out_path.name}")

    # Consolida dimensão de estações Bronze
    if all_stations:
        stations_df = pl.DataFrame(
            [
                {
                    "codigo_wmo": s.codigo_wmo,
                    "regiao": s.regiao,
                    "uf": s.uf,
                    "estacao": s.estacao,
                    "latitude": s.latitude,
                    "longitude": s.longitude,
                    "altitude_m": s.altitude_m,
                    "data_fundacao": s.data_fundacao,
                    "utc_offset_hours": s.utc_offset_hours,
                }
                for s in all_stations.values()
            ]
        ).sort("codigo_wmo")
        st_path = bronze_dir / "inmet" / "estacoes.parquet"
        st_path.parent.mkdir(parents=True, exist_ok=True)
        stations_df.write_parquet(st_path, compression="zstd")
        summary["stations_count"] = stations_df.height
        summary["stations_parquet"] = str(st_path)
        print(f"[INMET] Dimensão de estações salva: {stations_df.height} estações válidas.")

    return summary


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Ingestão Bronze de dados históricos do INMET.")
    parser.add_argument("--scope", default=None, help="Escopo em config/basins.yml")
    parser.add_argument("--years", nargs="*", type=int, default=None, help="Lista explícita de anos")
    parser.add_argument("--refresh-recent", action="store_true", help="Rebaixa últimos 2 anos")
    args = parser.parse_args()
    ingest_inmet(years=args.years, scope=args.scope, refresh_recent=args.refresh_recent)
